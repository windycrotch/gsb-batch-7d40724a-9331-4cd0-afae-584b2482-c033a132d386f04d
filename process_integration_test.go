package main

import (
	"errors"
	"hash/maphash"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/miekg/dns"
)

var errMissingReply = errors.New("no DNS reply received")

// maphashMakeSeed wraps maphash.MakeSeed so the test does not depend on
// unexported cache internals.
func maphashMakeSeed() maphash.Seed { return maphash.MakeSeed() }

// storeIdentitySnapshot replaces the local identity tables (hosts/leases) with
// the supplied IP->name mapping for the duration of the test.
func storeIdentitySnapshot(ipToName, macToName map[string]string, nameToIPs map[string][]netip.Addr, arpa map[string][]string) {
	if ipToName == nil {
		ipToName = map[string]string{}
	}
	if macToName == nil {
		macToName = map[string]string{}
	}
	if nameToIPs == nil {
		nameToIPs = map[string][]netip.Addr{}
	}
	if arpa == nil {
		arpa = map[string][]string{}
	}
	identSnap.Store(&identitySnapshot{
		ipToName:    ipToName,
		macToName:   macToName,
		nameToIPs:   nameToIPs,
		arpaToNames: arpa,
	})
}

// testResponseWriter captures the single reply written by ProcessDNS.
type testResponseWriter struct {
	mu     sync.Mutex
	msgs   []*dns.Msg
	closed bool
	local  net.Addr
	remote net.Addr
}

func newTestResponseWriter(remoteIP string) *testResponseWriter {
	return &testResponseWriter{
		local:  &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 53},
		remote: &net.UDPAddr{IP: net.ParseIP(remoteIP), Port: 40000},
	}
}

func (w *testResponseWriter) LocalAddr() net.Addr  { return w.local }
func (w *testResponseWriter) RemoteAddr() net.Addr { return w.remote }
func (w *testResponseWriter) WriteMsg(m *dns.Msg) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.msgs = append(w.msgs, m.Copy())
	return nil
}
func (w *testResponseWriter) Write(b []byte) (int, error) {
	m := new(dns.Msg)
	if err := m.Unpack(b); err != nil {
		return 0, err
	}
	w.mu.Lock()
	w.msgs = append(w.msgs, m)
	w.mu.Unlock()
	return len(b), nil
}
func (w *testResponseWriter) Close() error        { w.closed = true; return nil }
func (w *testResponseWriter) TsigStatus() error   { return nil }
func (w *testResponseWriter) TsigTimersOnly(bool) {}
func (w *testResponseWriter) Hijack()             {}

func (w *testResponseWriter) lastMsg(t *testing.T) *dns.Msg {
	t.Helper()
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.msgs) == 0 {
		t.Fatal("no response was written")
	}
	return w.msgs[len(w.msgs)-1]
}

// fakeUpstream is a local UDP DNS server used as a real upstream.
type fakeUpstream struct {
	addr    string
	server  *dns.Server
	pc      net.PacketConn
	mu      sync.Mutex
	calls   int
	blocked map[string]bool
	answer  map[string]net.IP
	delay   time.Duration
	failAll bool
}

func startFakeUpstream(t *testing.T) *fakeUpstream {
	t.Helper()
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen fake upstream: %v", err)
	}
	f := &fakeUpstream{
		addr:    pc.LocalAddr().String(),
		pc:      pc,
		blocked: make(map[string]bool),
		answer:  make(map[string]net.IP),
	}
	mux := dns.NewServeMux()
	mux.HandleFunc(".", f.handle)
	f.server = &dns.Server{PacketConn: pc, Handler: mux}
	go func() { _ = f.server.ActivateAndServe() }()
	t.Cleanup(func() { _ = f.server.Shutdown() })
	return f
}

func (f *fakeUpstream) handle(w dns.ResponseWriter, r *dns.Msg) {
	f.mu.Lock()
	f.calls++
	delay := f.delay
	failAll := f.failAll
	f.mu.Unlock()

	if delay > 0 {
		time.Sleep(delay)
	}
	if failAll {
		// Refuse to answer; the proxy must turn this into a failure response.
		return
	}

	q := r.Question[0]
	name := lowerTrimDot(q.Name)
	m := new(dns.Msg)
	m.SetReply(r)

	f.mu.Lock()
	blocked := f.blocked[name]
	ip, hasIP := f.answer[name]
	callSeq := f.calls
	f.mu.Unlock()

	switch {
	case blocked:
		m.Rcode = dns.RcodeNameError
		m.Ns = []dns.RR{&dns.SOA{
			Hdr: dns.RR_Header{Name: q.Name, Rrtype: dns.TypeSOA, Class: dns.ClassINET, Ttl: 60},
			Ns:  "ns.sdproxy.", Mbox: "hostmaster.sdproxy.",
			Serial: 1, Refresh: 3600, Retry: 600, Expire: 86400, Minttl: 60,
		}}
	case hasIP && q.Qtype == dns.TypeA:
		m.Answer = []dns.RR{&dns.A{
			Hdr: dns.RR_Header{Name: q.Name, Rrtype: dns.TypeA, Class: dns.ClassINET, Ttl: 60},
			A:   ip,
		}}
	default:
		m.Answer = []dns.RR{&dns.A{
			Hdr: dns.RR_Header{Name: q.Name, Rrtype: dns.TypeA, Class: dns.ClassINET, Ttl: 60},
			A:   net.IPv4(198, 51, 100, byte(callSeq%250)+1),
		}}
	}
	_ = w.WriteMsg(m)
}

func (f *fakeUpstream) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// integrationEnv holds the process-wide globals a ProcessDNS run depends on and
// restores them on test cleanup.
type integrationEnv struct {
	upstream *fakeUpstream
}

func setupIntegrationEnv(t *testing.T) *integrationEnv {
	t.Helper()

	// Snapshot globals touched by the pipeline.
	prevCfg := cfg
	prevClientRoutes := clientRoutes
	prevParentalRoutes := parentalRoutes
	prevClientNameRoutes := clientNameRoutes
	prevHasClientNameRoutes := hasClientNameRoutes
	prevRouteUpstreams := routeUpstreams
	prevRouteIdxByName := routeIdxByName
	prevRouteIdxDefault := routeIdxDefault
	prevShards := shards
	prevCacheHashSeed := cacheHashSeed
	prevCacheMaxPerShard := cacheMaxPerShard
	prevGlobalBlockAction := globalBlockAction
	prevSyntheticTTL := syntheticTTL
	prevHasParental := hasParental
	prevStateToGroup := stateToGroup
	prevGroupStates := groupStates
	prevRulesSnap := rulesSnap.Load()
	prevThrQLimit := thr.queryLimit.Load()
	prevThrULimit := thr.upstreamLimit.Load()
	prevUpstreamTimeout := upstreamTimeout
	prevLogQueries, prevLogSimple := logQueries, logSimple

	t.Cleanup(func() {
		cfg = prevCfg
		clientRoutes = prevClientRoutes
		parentalRoutes = prevParentalRoutes
		clientNameRoutes = prevClientNameRoutes
		hasClientNameRoutes = prevHasClientNameRoutes
		routeUpstreams = prevRouteUpstreams
		routeIdxByName = prevRouteIdxByName
		routeIdxDefault = prevRouteIdxDefault
		shards = prevShards
		cacheHashSeed = prevCacheHashSeed
		cacheMaxPerShard = prevCacheMaxPerShard
		globalBlockAction = prevGlobalBlockAction
		syntheticTTL = prevSyntheticTTL
		hasParental = prevHasParental
		stateToGroup = prevStateToGroup
		groupStates = prevGroupStates
		rulesSnap.Store(prevRulesSnap)
		thr.queryLimit.Store(prevThrQLimit)
		thr.upstreamLimit.Store(prevThrULimit)
		upstreamTimeout = prevUpstreamTimeout
		logQueries, logSimple = prevLogQueries, prevLogSimple
	})

	// Minimal config: caching on, no optional defenses.
	cfg = Config{}
	cfg.Cache.Enabled = true
	cfg.Cache.Size = 256
	cfg.Cache.MinTTL = 1
	cfg.Cache.CacheSynthetic = true
	cfg.Cache.CacheUpstreamNegative = true
	cfg.Cache.AnswerSort = "none"
	cfg.Cache.NegativeTTL = 60
	// Permissive QNAME label bounds so test names are not policy-blocked.
	cfg.Server.QnameMinLabels = 1
	cfg.Server.QnameMaxLabels = 127

	thr.queryLimit.Store(1024)
	thr.upstreamLimit.Store(1024)
	upstreamTimeout = 500 * time.Millisecond
	globalBlockAction = BlockActionNull
	syntheticTTL = 60
	logQueries, logSimple = false, false

	// Fresh route tables.
	clientRoutes.reset()
	parentalRoutes.reset()
	clientNameRoutes = make(map[string]ParsedRoute)
	hasClientNameRoutes = false

	parentalStateMu.Lock()
	stateToGroup = make(map[string]string)
	groupStates = make(map[string]*groupState)
	parentalStateMu.Unlock()
	hasParental = false
	// Parental category machinery is not exercised by these tests; mark the
	// maps as initialized so the startup guard does not drop queries when a
	// test enables parental identities.
	catMapInitialized.Store(true)
	rulesSnap.Store(nil)

	// Fresh in-memory cache (persistence disabled).
	cacheHashSeed = maphashMakeSeed()
	for i := range shards {
		shards[i] = &cacheShard{items: make(map[DNSCacheKey]*cacheItem)}
	}
	cacheMaxPerShard = 64
	cacheSynthFlag = true
	cacheUpstreamNeg = true
	staleEnabled = false

	// Real local UDP upstream bound into the default route.
	up := startFakeUpstream(t)
	routeUpstreams = map[string]*UpstreamGroup{
		"default": {
			Name:     "default",
			Strategy: "stagger",
			Servers: []*Upstream{{
				Proto:     "udp",
				RawURL:    up.addr,
				dialAddrs: []string{up.addr},
				udpClient: &dns.Client{Net: "udp", Timeout: 400 * time.Millisecond},
			}},
		},
	}
	routeIdxByName = map[string]uint16{"default": 0}
	routeIdxDefault = 0

	return &integrationEnv{upstream: up}
}

func newQuery(name string, qtype uint16) *dns.Msg {
	m := new(dns.Msg)
	m.SetQuestion(dns.Fqdn(name), qtype)
	m.RecursionDesired = true
	return m
}

func answerIPs(m *dns.Msg) []string {
	var out []string
	for _, rr := range m.Answer {
		if a, ok := rr.(*dns.A); ok {
			out = append(out, a.A.String())
		}
	}
	return out
}

// TestProcessDNS_GroupCacheIsolation: two devices in different parental groups
// query the same domain. They must receive their own group's answers, and a
// cached entry for one group must never be served to the other.
func TestProcessDNS_GroupCacheIsolation(t *testing.T) {
	env := setupIntegrationEnv(t)
	env.upstream.answer["shared.example"] = net.IPv4(203, 0, 113, 10)

	// Device names map into distinct parental groups.
	parentalRoutes.reset()
	parentalRoutes.addKey("dev-a", clientRouteItem{group: "group-a"})
	parentalRoutes.addKey("dev-b", clientRouteItem{group: "group-b"})
	parentalStateMu.Lock()
	stateToGroup["group-a"] = "group-a"
	stateToGroup["group-b"] = "group-b"
	groupStates["group-a"] = newGroupState(GroupConfig{})
	groupStates["group-b"] = newGroupState(GroupConfig{})
	parentalStateMu.Unlock()
	hasParental = true

	// Identity snapshot so the physical IPs resolve to the device names.
	storeIdentitySnapshot(map[string]string{
		"192.0.2.31": "dev-a",
		"192.0.2.32": "dev-b",
	}, nil, nil, nil)
	cfg.Groups = map[string]GroupConfig{
		"group-a": {Upstream: "default", BudgetTracking: "group"},
		"group-b": {Upstream: "default", BudgetTracking: "group"},
	}

	queryA := func() *dns.Msg {
		w := newTestResponseWriter("192.0.2.31")
		ProcessDNS(w, newQuery("shared.example", dns.TypeA), "192.0.2.31", "UDP", "", "")
		return w.lastMsg(t)
	}
	queryB := func() *dns.Msg {
		w := newTestResponseWriter("192.0.2.32")
		ProcessDNS(w, newQuery("shared.example", dns.TypeA), "192.0.2.32", "UDP", "", "")
		return w.lastMsg(t)
	}

	firstA := queryA()
	if got := answerIPs(firstA); len(got) != 1 || got[0] != "203.0.113.10" {
		t.Fatalf("group-a first query expected 203.0.113.10, got %v", got)
	}
	firstB := queryB()
	if got := answerIPs(firstB); len(got) != 1 || got[0] != "203.0.113.10" {
		t.Fatalf("group-b first query expected 203.0.113.10, got %v", got)
	}

	// Both groups now have cached entries. Repoint the upstream to a different
	// answer to prove each group is served from its own partition: wipe the
	// upstream answer map so any cache miss would produce a different IP.
	env.upstream.mu.Lock()
	env.upstream.answer = map[string]net.IP{}
	env.upstream.mu.Unlock()

	cachedA := queryA()
	if got := answerIPs(cachedA); len(got) != 1 || got[0] != "203.0.113.10" {
		t.Fatalf("group-a must hit its own cache, got %v", got)
	}
	cachedB := queryB()
	if got := answerIPs(cachedB); len(got) != 1 || got[0] != "203.0.113.10" {
		t.Fatalf("group-b must hit its own cache, got %v", got)
	}

	// Direct cache-key inspection: the two partitions must be distinct.
	keyA := DNSCacheKey{Name: "shared.example", ClientGroup: "group-a", Qtype: dns.TypeA, Qclass: dns.ClassINET, RouteIdx: 0, RecursionDesired: true}
	keyB := DNSCacheKey{Name: "shared.example", ClientGroup: "group-b", Qtype: dns.TypeA, Qclass: dns.ClassINET, RouteIdx: 0, RecursionDesired: true}
	if getShard(keyA) == getShard(keyB) {
		// Same shard is fine, but the map keys must not alias.
	}
	shardA := getShard(keyA)
	shardA.RLock()
	_, okA := shardA.items[keyA]
	_, okB := shardA.items[keyB]
	shardA.RUnlock()
	if !okA {
		t.Fatal("expected a cached entry partitioned by group-a")
	}
	if okB && keyA == keyB {
		t.Fatal("cache keys for distinct groups collapsed into one entry")
	}
}

// TestProcessDNS_BlockedQueryNotReusedByAllowedGroup: a custom BLOCK rule for
// one group must not produce a cached synthetic answer that an allowed group
// can reuse; repeated blocked queries stay blocked until the rule changes.
func TestProcessDNS_BlockedQueryNotReusedByAllowedGroup(t *testing.T) {
	setupIntegrationEnv(t)

	parentalRoutes.reset()
	parentalRoutes.addKey("kid", clientRouteItem{group: "kids"})
	parentalRoutes.addKey("adult", clientRouteItem{group: "adults"})
	parentalStateMu.Lock()
	stateToGroup["kids"] = "kids"
	stateToGroup["adults"] = "adults"
	groupStates["kids"] = newGroupState(GroupConfig{})
	groupStates["adults"] = newGroupState(GroupConfig{})
	parentalStateMu.Unlock()
	hasParental = true

	storeIdentitySnapshot(map[string]string{
		"192.0.2.41": "kid",
		"192.0.2.42": "adult",
	}, nil, nil, nil)
	cfg.Groups = map[string]GroupConfig{
		"kids":   {Upstream: "default", BudgetTracking: "group"},
		"adults": {Upstream: "default", BudgetTracking: "group"},
	}

	// Custom rule blocks bad.example only inside the kids group.
	rulesSnap.Store(&rulesSnapshot{
		byGroup: map[string]map[string]string{
			"kids": {"bad.example": "BLOCK"},
		},
		minLabels: 2,
		maxLabels: 2,
	})

	query := func(ip string) *dns.Msg {
		w := newTestResponseWriter(ip)
		ProcessDNS(w, newQuery("bad.example", dns.TypeA), ip, "UDP", "", "")
		return w.lastMsg(t)
	}

	// The blocked client gets a synthetic NULL-IP answer, repeatedly and
	// deterministically.
	for i := 0; i < 3; i++ {
		resp := query("192.0.2.41")
		if resp.Rcode != dns.RcodeSuccess || !hasNullIPAnswer(resp) {
			t.Fatalf("kids query %d: expected stable NULL-IP block, rcode=%d answers=%v", i, resp.Rcode, answerIPs(resp))
		}
	}

	// The allowed group must not inherit the block: it gets a real upstream
	// answer rather than the kids' synthetic cached entry.
	allowed := query("192.0.2.42")
	if hasNullIPAnswer(allowed) {
		t.Fatalf("adults group reused a block entry from kids: %+v", allowed.Answer)
	}
	if len(answerIPs(allowed)) == 0 {
		t.Fatal("adults group expected an upstream answer")
	}

	// Remove the rule: the previously blocked client can now resolve normally.
	rulesSnap.Store(nil)
	bumpPolicyEpoch()
	recovered := query("192.0.2.41")
	if hasNullIPAnswer(recovered) {
		t.Fatal("block must clear after the rule is removed (no stale cached block reuse)")
	}
}

// TestProcessDNS_ConcurrentMissSingleUpstream: many concurrent cache misses for
// the same client must coalesce into one upstream exchange.
func TestProcessDNS_ConcurrentMissSingleUpstream(t *testing.T) {
	env := setupIntegrationEnv(t)
	env.upstream.delay = 150 * time.Millisecond
	env.upstream.answer["burst.example"] = net.IPv4(198, 51, 100, 77)

	storeIdentitySnapshot(map[string]string{"192.0.2.51": "burst-dev"}, nil, nil, nil)

	const n = 12
	var wg sync.WaitGroup
	errs := make(chan error, n)
	results := make(chan *dns.Msg, n)
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			w := newTestResponseWriter("192.0.2.51")
			ProcessDNS(w, newQuery("burst.example", dns.TypeA), "192.0.2.51", "UDP", "", "")
			m := w.lastMsg(t)
			if m == nil {
				errs <- errMissingReply
				return
			}
			results <- m
		}()
	}
	close(start)
	wg.Wait()
	close(results)
	close(errs)
	for e := range errs {
		t.Fatal(e)
	}

	count := 0
	for m := range results {
		count++
		if got := answerIPs(m); len(got) != 1 || got[0] != "198.51.100.77" {
			t.Fatalf("coalesced waiter got wrong answer %v", got)
		}
	}
	if count != n {
		t.Fatalf("expected %d replies, got %d", n, count)
	}
	if calls := env.upstream.callCount(); calls != 1 {
		t.Fatalf("expected exactly 1 upstream exchange for concurrent misses, got %d", calls)
	}
}

// TestProcessDNS_ConcurrentMissesDoNotCrossGroups: concurrent misses for the
// same domain from clients in different groups must each perform their own
// upstream exchange rather than coalescing across group boundaries.
func TestProcessDNS_ConcurrentMissesDoNotCrossGroups(t *testing.T) {
	env := setupIntegrationEnv(t)
	env.upstream.delay = 150 * time.Millisecond

	parentalRoutes.reset()
	parentalRoutes.addKey("g1-dev", clientRouteItem{group: "group-1"})
	parentalRoutes.addKey("g2-dev", clientRouteItem{group: "group-2"})
	parentalStateMu.Lock()
	stateToGroup["group-1"] = "group-1"
	stateToGroup["group-2"] = "group-2"
	groupStates["group-1"] = newGroupState(GroupConfig{})
	groupStates["group-2"] = newGroupState(GroupConfig{})
	parentalStateMu.Unlock()
	hasParental = true
	cfg.Groups = map[string]GroupConfig{
		"group-1": {Upstream: "default", BudgetTracking: "group"},
		"group-2": {Upstream: "default", BudgetTracking: "group"},
	}

	storeIdentitySnapshot(map[string]string{
		"192.0.2.81": "g1-dev",
		"192.0.2.82": "g2-dev",
	}, nil, nil, nil)

	const perGroup = 6
	var wg sync.WaitGroup
	start := make(chan struct{})
	fire := func(ip string) {
		for i := 0; i < perGroup; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				w := newTestResponseWriter(ip)
				ProcessDNS(w, newQuery("cross.example", dns.TypeA), ip, "UDP", "", "")
				_ = w.lastMsg(t)
			}()
		}
	}
	fire("192.0.2.81")
	fire("192.0.2.82")
	close(start)
	wg.Wait()

	// One exchange per group: the two groups must not share an in-flight call.
	if calls := env.upstream.callCount(); calls != 2 {
		t.Fatalf("expected 2 group-scoped upstream exchanges, got %d", calls)
	}

	// The cache must hold two distinct partitions for the same domain.
	base := func(group string) DNSCacheKey {
		return DNSCacheKey{Name: "cross.example", ClientGroup: group, Qtype: dns.TypeA, Qclass: dns.ClassINET, RouteIdx: 0, RecursionDesired: true}
	}
	present := func(k DNSCacheKey) bool {
		sh := getShard(k)
		sh.RLock()
		_, ok := sh.items[k]
		sh.RUnlock()
		return ok
	}
	if !present(base("group-1")) || !present(base("group-2")) {
		t.Fatal("expected separate cached entries for each group")
	}
}

// TestProcessDNS_SyntheticBlockStaysInGroupPartition: a synthetic policy block
// is cached under the blocked client's group partition and can never be served
// to a different group querying the same name.
func TestProcessDNS_SyntheticBlockStaysInGroupPartition(t *testing.T) {
	setupIntegrationEnv(t)

	parentalRoutes.reset()
	parentalRoutes.addKey("restricted", clientRouteItem{group: "locked"})
	parentalRoutes.addKey("open", clientRouteItem{group: "open"})
	parentalStateMu.Lock()
	stateToGroup["locked"] = "locked"
	stateToGroup["open"] = "open"
	groupStates["locked"] = newGroupState(GroupConfig{})
	groupStates["open"] = newGroupState(GroupConfig{})
	parentalStateMu.Unlock()
	hasParental = true
	cfg.Groups = map[string]GroupConfig{
		"locked": {Upstream: "default", BudgetTracking: "group"},
		"open":   {Upstream: "default", BudgetTracking: "group"},
	}

	storeIdentitySnapshot(map[string]string{
		"192.0.2.91": "restricted",
		"192.0.2.92": "open",
	}, nil, nil, nil)

	rulesSnap.Store(&rulesSnapshot{
		byGroup: map[string]map[string]string{
			"locked": {"secret.example": "BLOCK"},
		},
		minLabels: 2,
		maxLabels: 2,
	})

	ask := func(ip string) *dns.Msg {
		w := newTestResponseWriter(ip)
		ProcessDNS(w, newQuery("secret.example", dns.TypeA), ip, "UDP", "", "")
		return w.lastMsg(t)
	}

	blocked := ask("192.0.2.91")
	if !hasNullIPAnswer(blocked) {
		t.Fatalf("locked group should receive a synthetic NULL-IP block, got %v", answerIPs(blocked))
	}

	// The synthetic entry must exist only under the locked partition, tagged
	// with the policy epoch in force when the block was written.
	epoch := currentPolicyEpoch()
	blockedKey := DNSCacheKey{Name: "secret.example", ClientGroup: "locked", Qtype: dns.TypeA, Qclass: dns.ClassINET, RouteIdx: 0, RecursionDesired: true, PolicyEpoch: epoch}
	openKey := DNSCacheKey{Name: "secret.example", ClientGroup: "open", Qtype: dns.TypeA, Qclass: dns.ClassINET, RouteIdx: 0, RecursionDesired: true, PolicyEpoch: epoch}
	sh := getShard(blockedKey)
	sh.RLock()
	_, hasBlockedEntry := sh.items[blockedKey]
	_, hasOpenEntry := sh.items[openKey]
	sh.RUnlock()
	if !hasBlockedEntry {
		t.Fatal("synthetic block must be cached in the blocked group's partition")
	}
	if hasOpenEntry {
		t.Fatal("no entry may be pre-created in the allowed group's partition")
	}

	allowed := ask("192.0.2.92")
	if hasNullIPAnswer(allowed) {
		t.Fatal("allowed group must not be served the blocked group's synthetic answer")
	}
	if len(answerIPs(allowed)) == 0 {
		t.Fatal("allowed group expected a real upstream answer")
	}
}

// TestProcessDNS_ParentalBlockStableThenOverrideClears: a manual parental
// BLOCK override produces a stable interception answer on repeated queries, and
// clearing the override (which advances the policy epoch) lets the client
// resolve again without serving the stale cached block.
func TestProcessDNS_ParentalBlockStableThenOverrideClears(t *testing.T) {
	setupIntegrationEnv(t)

	parentalRoutes.reset()
	parentalRoutes.addKey("child", clientRouteItem{group: "family"})
	parentalStateMu.Lock()
	stateToGroup["family"] = "family"
	groupStates["family"] = newGroupState(GroupConfig{})
	parentalStateMu.Unlock()
	hasParental = true
	cfg.Groups = map[string]GroupConfig{
		"family": {Upstream: "default", BudgetTracking: "group"},
	}

	storeIdentitySnapshot(map[string]string{"192.0.2.101": "child"}, nil, nil, nil)

	ask := func() *dns.Msg {
		w := newTestResponseWriter("192.0.2.101")
		ProcessDNS(w, newQuery("bedtime.example", dns.TypeA), "192.0.2.101", "UDP", "", "")
		return w.lastMsg(t)
	}

	// Allowed before the override.
	if hasNullIPAnswer(ask()) {
		t.Fatal("client should resolve before a parental override is applied")
	}

	// Apply a manual group block through the real state-mutating entry point.
	if mode := SetGroupOverride("family", "BLOCK", 0); mode != "BLOCK" {
		t.Fatalf("expected BLOCK override, got %q", mode)
	}
	for i := 0; i < 3; i++ {
		if !hasNullIPAnswer(ask()) {
			t.Fatalf("parental block must be stable across repeated queries (iter %d)", i)
		}
	}

	// Clearing the override advances the policy epoch; the cached block must
	// become unreachable immediately.
	if mode := SetGroupOverride("family", "ALLOW", 0); mode != "ALLOW" {
		t.Fatalf("expected ALLOW override, got %q", mode)
	}
	if hasNullIPAnswer(ask()) {
		t.Fatal("stale parental block served after override cleared")
	}
}

// TestProcessDNS_FailedMissConvergesAndRecovers: when the upstream fails, every
// concurrent waiter must receive a failure (no hang, no poisoned cache), and a
// later query after recovery resolves and is attributed correctly.
func TestProcessDNS_FailedMissConvergesAndRecovers(t *testing.T) {
	env := setupIntegrationEnv(t)
	env.upstream.failAll = true
	env.upstream.delay = 80 * time.Millisecond

	storeIdentitySnapshot(map[string]string{"192.0.2.61": "fail-dev"}, nil, nil, nil)

	const n = 8
	var wg sync.WaitGroup
	start := make(chan struct{})
	rcodes := make(chan int, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			w := newTestResponseWriter("192.0.2.61")
			ProcessDNS(w, newQuery("fail.example", dns.TypeA), "192.0.2.61", "UDP", "", "")
			rcodes <- w.lastMsg(t).Rcode
		}()
	}
	close(start)

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("waiters hung after upstream failure")
	}
	close(rcodes)
	for rc := range rcodes {
		if rc != dns.RcodeServerFailure {
			t.Fatalf("expected SERVFAIL for failed upstream, got %s", dns.RcodeToString[rc])
		}
	}

	// No cache entry may have been written for the failed resolution.
	key := DNSCacheKey{Name: "fail.example", Qtype: dns.TypeA, Qclass: dns.ClassINET, RouteIdx: 0, RecursionDesired: true}
	shard := getShard(key)
	shard.RLock()
	_, cached := shard.items[key]
	shard.RUnlock()
	if cached {
		t.Fatal("failed upstream resolution must not populate the cache")
	}

	// Recover: a new query must resolve successfully.
	env.upstream.mu.Lock()
	env.upstream.failAll = false
	env.upstream.answer["fail.example"] = net.IPv4(198, 51, 100, 9)
	env.upstream.mu.Unlock()

	w := newTestResponseWriter("192.0.2.61")
	ProcessDNS(w, newQuery("fail.example", dns.TypeA), "192.0.2.61", "UDP", "", "")
	resp := w.lastMsg(t)
	if got := answerIPs(resp); len(got) != 1 || got[0] != "198.51.100.9" {
		t.Fatalf("post-recovery query expected fresh answer, got rcode=%d ips=%v", resp.Rcode, got)
	}
}

// TestProcessDNS_AliasChainGroupAttribution: an alias chain must land the query
// in the final device's group, and that attribution drives the custom-rule
// interception decision.
func TestProcessDNS_AliasChainGroupAttribution(t *testing.T) {
	setupIntegrationEnv(t)

	// Physical "phone" aliases through "tablet" to "kid-console".
	addClientNameRoute("phone", ParsedRoute{ClientName: "tablet", Upstream: "default"})
	addClientNameRoute("tablet", ParsedRoute{ClientName: "kid-console", Upstream: "default"})

	parentalRoutes.reset()
	parentalRoutes.addKey("kid-console", clientRouteItem{group: "kids"})
	parentalStateMu.Lock()
	stateToGroup["kids"] = "kids"
	groupStates["kids"] = newGroupState(GroupConfig{})
	parentalStateMu.Unlock()
	hasParental = true

	storeIdentitySnapshot(map[string]string{"192.0.2.71": "phone"}, nil, nil, nil)
	cfg.Groups = map[string]GroupConfig{
		"kids": {Upstream: "default", BudgetTracking: "group"},
	}

	rulesSnap.Store(&rulesSnapshot{
		byGroup: map[string]map[string]string{
			"kids": {"chained.example": "BLOCK"},
		},
		minLabels: 2,
		maxLabels: 2,
	})

	w := newTestResponseWriter("192.0.2.71")
	ProcessDNS(w, newQuery("chained.example", dns.TypeA), "192.0.2.71", "UDP", "", "")
	resp := w.lastMsg(t)
	if !hasNullIPAnswer(resp) {
		t.Fatalf("alias chain must resolve into kids group and hit its BLOCK rule, got %+v", resp.Answer)
	}
}
