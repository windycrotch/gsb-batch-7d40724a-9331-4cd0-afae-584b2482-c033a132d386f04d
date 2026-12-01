// Package tier2_v3 — scan_isolation_test.go
//
// Hermetic acceptance tests for the per-scan isolation rework. Every test
// drives the scan state machine and WorkerPool.Process through fakes
// (fakeScanDriver / fakeTabBroker); none of them launch Chrome or touch the
// network. They encode the observable guarantees from the task:
//
//   - concurrent scans keep their candidate buffers, early-exit signals and
//     interception switches independent, so results are attributed to the
//     correct domain;
//   - requests emitted before this navigation starts are ignored;
//   - early-exit returns the highest-confidence candidate in THIS scan's
//     buffer and never an empty result;
//   - cancelling while waiting for a tab returns a recognisable cancellation
//     result, consumes no tab and does not affect other scans;
//   - a reused tab/driver is cleaned between scans and repeated scans of the
//     same domain yield identical conclusions;
//   - real failures still return Success=false (so callers escalate), while
//     caller cancellation is distinguishable from timeout.
package tier2_v3

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-rod/rod"
	"go.uber.org/zap"
)

// ── Fixtures ────────────────────────────────────────────────────────────────

// richJobBody is a structurally strong job-list response that scores ~1.0 on
// the body path and (with a job-API URL) drives the fused confidence past the
// 0.85 early-exit threshold through the REAL classifier.
func richJobBody(company string) []byte {
	body := fmt.Sprintf(`{"jobs":[
  {"title":"Senior %s Engineer","location":{"city":"San Francisco","country":"USA"},"department":"Platform","description":"Build reliable systems","apply_url":"https://%s.example/apply/1","employment_type":"full-time","posted_at":"2026-01-01"},
  {"title":"Staff %s Engineer","location":{"city":"New York","country":"USA"},"department":"Core","description":"Build the platform","apply_url":"https://%s.example/apply/2","employment_type":"full-time","posted_at":"2026-01-02"},
  {"title":"Engineering Manager","location":{"city":"Remote","country":"USA"},"department":"Leadership","description":"Lead the team","apply_url":"https://%s.example/apply/3","employment_type":"full-time","posted_at":"2026-01-03"}
]}`, company, company, company, company, company)
	// Trailing whitespace is valid JSON and pushes the body past the size
	// bonuses (500B body / 1KB URL-response size windows).
	for len(body) < 2048 {
		body += " "
	}
	return []byte(body)
}

func strongEvent(apiURL, method string, body []byte) ScanEvent {
	ct := "application/json"
	if body == nil {
		body = richJobBody("fixture")
	}
	return ScanEvent{
		URL:          apiURL,
		Method:       method,
		ResourceType: "XHR",
		ContentType:  ct,
		StatusCode:   200,
		ResponseBody: body,
		RequestHeaders: map[string]string{
			"Accept": "application/json",
		},
		ResponseHeaders: map[string]string{
			"Content-Type": ct,
		},
	}
}

func newTestSession(t *testing.T, domain string) *scanSession {
	t.Helper()
	return newScanSession(domain, scanDeps{
		Classifier:    NewClassifier(),
		Logger:        zap.NewNop(),
		MinConfidence: scanMinConfidenceDefault,
	})
}

// withShortHitWindow shrinks the 4s wait window for timeout-focused tests.
func withShortHitWindow(t *testing.T, d time.Duration) {
	t.Helper()
	old := hitWaitTimeout
	hitWaitTimeout = d
	t.Cleanup(func() { hitWaitTimeout = old })
}

// ── Fake driver ───────────────────────────────────────────────────────────

// fakeScanDriver implements scanDriver without any browser. Its script runs
// inside StartNavigation and emits synthetic intercepted events.
type fakeScanDriver struct {
	mu sync.Mutex

	prepareCount     int
	armCount         int
	stopCount        int
	resetCount       int
	stopLoadingCount int
	navURLs          []string
	navErr           error
	emitDelay        time.Duration
	script           func(d *fakeScanDriver, sess *scanSession)

	armed     bool
	armedSess *scanSession
}

func newFakeDriver(script func(d *fakeScanDriver, sess *scanSession)) *fakeScanDriver {
	return &fakeScanDriver{script: script}
}

func (d *fakeScanDriver) Prepare(_ context.Context) error {
	d.mu.Lock()
	d.prepareCount++
	d.mu.Unlock()
	return nil
}

func (d *fakeScanDriver) ArmInterception(_ context.Context, sess *scanSession) (func(), error) {
	d.mu.Lock()
	d.armCount++
	d.armed = true
	d.armedSess = sess
	d.mu.Unlock()

	var once sync.Once
	stop := func() {
		once.Do(func() {
			d.mu.Lock()
			d.armed = false
			d.armedSess = nil
			d.stopCount++
			d.mu.Unlock()
		})
	}
	return stop, nil
}

func (d *fakeScanDriver) StartNavigation(ctx context.Context, rawURL string, sess *scanSession) <-chan error {
	ch := make(chan error, 1)
	sess.MarkNavigationStart()

	d.mu.Lock()
	d.navURLs = append(d.navURLs, rawURL)
	navErr := d.navErr
	delay := d.emitDelay
	script := d.script
	d.mu.Unlock()

	go func() {
		if delay > 0 {
			select {
			case <-time.After(delay):
			case <-ctx.Done():
				ch <- ctx.Err()
				return
			}
		}
		if script != nil {
			script(d, sess)
		}
		ch <- navErr
	}()
	return ch
}

func (d *fakeScanDriver) StopLoading(_ context.Context) error {
	d.mu.Lock()
	d.stopLoadingCount++
	d.mu.Unlock()
	return nil
}

func (d *fakeScanDriver) ResetPage() {
	d.mu.Lock()
	d.resetCount++
	d.mu.Unlock()
}

// Emit mimics an intercepted request arriving at the armed router. After the
// scan's stop ran, the driver is disarmed and events are dropped — exactly
// like a removed Rod route set.
func (d *fakeScanDriver) Emit(ev ScanEvent) EventOutcome {
	d.mu.Lock()
	sess := d.armedSess
	armed := d.armed
	d.mu.Unlock()
	if !armed || sess == nil {
		return EventOutcome{Action: EventContinue}
	}
	return sess.HandleEvent(ev)
}

func (d *fakeScanDriver) snapshot() (prepare, arm, stop, reset, stopLoading int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.prepareCount, d.armCount, d.stopCount, d.resetCount, d.stopLoadingCount
}

// ── Fake tab broker ─────────────────────────────────────────────────────────

type fakeTabBroker struct {
	tokens   chan struct{}
	acquired atomic.Int64
	released atomic.Int64
}

func newFakeTabBroker(tabs int) *fakeTabBroker {
	b := &fakeTabBroker{tokens: make(chan struct{}, tabs)}
	for i := 0; i < tabs; i++ {
		b.tokens <- struct{}{}
	}
	return b
}

func (b *fakeTabBroker) Acquire(ctx context.Context) (tabLease, error) {
	select {
	case <-ctx.Done():
		return nil, ErrScanCancelled
	case <-b.tokens:
		b.acquired.Add(1)
		return &fakeTabLease{broker: b}, nil
	}
}

type fakeTabLease struct {
	broker *fakeTabBroker
}

func (l *fakeTabLease) Page() *rod.Page { return nil }

func (l *fakeTabLease) Release() {
	l.broker.released.Add(1)
	l.broker.tokens <- struct{}{}
}

// ── Session-level isolation invariants ──────────────────────────────────────

func TestScanSession_NavigationGate_CountsOnlyAfterStart(t *testing.T) {
	sess := newTestSession(t, "gate.com")
	ev := strongEvent("https://boards-api.greenhouse.io/v1/boards/gate/jobs?page=1", "GET", richJobBody("gate"))

	// Event arriving before MarkNavigationStart (residue from a previous
	// scan on a recycled tab) must be ignored entirely.
	if out := sess.HandleEvent(ev); out.Action != EventContinue {
		t.Fatalf("pre-navigation event action = %v, want EventContinue", out.Action)
	}
	if sess.BestCandidate() != nil {
		t.Fatal("pre-navigation event must not be buffered")
	}
	if sess.EarlyExitFired() {
		t.Fatal("early-exit must not fire from a pre-navigation event")
	}
	if !sess.InterceptionActive() {
		t.Fatal("interception switch should still be on before navigation")
	}

	// Once this navigation starts, the same request is scored and triggers.
	sess.MarkNavigationStart()
	out := sess.HandleEvent(ev)
	if out.Candidate == nil {
		t.Fatal("post-navigation event should produce a candidate")
	}
	if !sess.EarlyExitFired() {
		t.Fatal("strong job API event should fire the early-exit signal")
	}
	best := sess.BestCandidate()
	if best == nil || best.URL != ev.URL {
		t.Fatalf("best candidate = %+v, want %s", best, ev.URL)
	}
	if best.Confidence < earlyExitConfidence {
		t.Fatalf("confidence %.3f below early-exit threshold", best.Confidence)
	}
}

func TestCandidateBuffer_BestIsHighestConfidenceWithStableTieBreak(t *testing.T) {
	b := newCandidateBuffer()
	b.add(&NetworkHit{URL: "https://a.example.com/jobs", Confidence: 0.70})
	b.add(&NetworkHit{URL: "https://b.example.com/jobs", Confidence: 0.90})
	b.add(&NetworkHit{URL: "https://c.example.com/jobs", Confidence: 0.90})
	b.add(&NetworkHit{URL: "https://d.example.com/jobs", Confidence: 0.62})

	best := b.best()
	if best == nil {
		t.Fatal("best() returned nil for non-empty buffer")
	}
	// Tie at 0.90 between b and c -> lexicographically smaller URL wins,
	// giving repeated scans a deterministic choice.
	if best.URL != "https://b.example.com/jobs" {
		t.Fatalf("best URL = %q, want https://b.example.com/jobs", best.URL)
	}

	empty := newCandidateBuffer()
	if h := empty.best(); h != nil {
		t.Fatalf("best() on empty buffer = %+v, want nil", h)
	}
}

func TestScanSession_EarlyExitSignalOnceAndSwitchIsIndependent(t *testing.T) {
	sess := newTestSession(t, "signal.com")
	sess.MarkNavigationStart()
	// Deterministic fused confidences via the test seam.
	confByURL := map[string]float64{
		"https://x.com/weak":    0.62, // candidate above min 0.60, below early 0.85
		"https://x.com/trigger": 0.85, // exactly the early-exit threshold
		"https://x.com/late":    0.99, // would be best but arrives after switch off
	}
	sess.deps.ScoreEvent = func(ev ScanEvent) (float64, float64, float64) {
		c := confByURL[ev.URL]
		return c * 0.4, c * 0.6, c
	}

	emit := func(u string) EventOutcome {
		return sess.HandleEvent(ScanEvent{URL: u, Method: "GET", ResourceType: "XHR", ContentType: "application/json"})
	}

	if out := emit("https://x.com/weak"); out.Candidate == nil {
		t.Fatal("0.62 event should be buffered")
	}
	if sess.EarlyExitFired() {
		t.Fatal("0.62 must not fire early exit")
	}

	out := emit("https://x.com/trigger")
	if !out.EarlyExit {
		t.Fatal("0.85 event should report EarlyExit")
	}
	select {
	case <-sess.EarlySignal():
	case <-time.After(time.Second):
		t.Fatal("early-exit channel was not closed")
	}
	if sess.InterceptionActive() {
		t.Fatal("interception switch must flip off when early exit fires")
	}
	if sess.Buffer().size() != 2 {
		t.Fatalf("buffer size = %d, want 2 (late event must be gated)", sess.Buffer().size())
	}
	if best := sess.BestCandidate(); best.URL != "https://x.com/trigger" {
		t.Fatalf("best = %q, want trigger URL", best.URL)
	}

	// Any further event is switched away and must not touch the buffer/signal.
	if out := emit("https://x.com/late"); out.Action != EventContinue {
		t.Fatalf("post-exit event action = %v, want EventContinue", out.Action)
	}
	if sess.Buffer().size() != 2 {
		t.Fatalf("buffer size after late event = %d, want 2", sess.Buffer().size())
	}
}

func TestScanSession_ConcurrentEvents_NoRaceAndSingleSignal(t *testing.T) {
	sess := newTestSession(t, "race.com")
	sess.MarkNavigationStart()
	sess.deps.ScoreEvent = func(ScanEvent) (float64, float64, float64) {
		return 0.4, 0.6, 0.90 // every event is an early-exit candidate
	}

	const goroutines = 64
	var wg sync.WaitGroup
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_ = sess.HandleEvent(ScanEvent{
				URL:          fmt.Sprintf("https://race.com/api/jobs/%d", i),
				Method:       "GET",
				ResourceType: "XHR",
				ContentType:  "application/json",
			})
		}(i)
	}
	wg.Wait()

	select {
	case <-sess.EarlySignal():
	default:
		t.Fatal("early signal should be closed by concurrent triggers")
	}
	if best := sess.BestCandidate(); best == nil {
		t.Fatal("buffer must contain at least one candidate")
	}
	// The buffer is internally consistent and the signal closed exactly once
	// (sync.Once); running under -race verifies no data race.
}

// ── runScan orchestration ───────────────────────────────────────────────────

func TestRunScan_EarlyExitReturnsBestBufferedCandidateAndNeverEmpty(t *testing.T) {
	sess := newTestSession(t, "best.com")
	// Pre-seed the buffer the way concurrent handlers could have: the
	// triggering candidate plus a higher-confidence one already buffered.
	sess.Buffer().add(&NetworkHit{URL: "https://best.com/trigger", Confidence: 0.86})
	sess.Buffer().add(&NetworkHit{URL: "https://best.com/top", Confidence: 0.97})
	// Close the signal exactly as HandleEvent's once-block would.
	close(sess.earlyCh)

	fd := newFakeDriver(nil) // no scripted events; signal is pre-closed
	res := runScan(context.Background(), context.Background(),
		scanRequest{RawURL: "https://best.com/careers", Domain: "best.com", CompanyID: "c1"},
		sess, fd, zap.NewNop())

	if !res.Success {
		t.Fatalf("expected success, got error %q", res.Error)
	}
	if res.APIURL != "https://best.com/top" {
		t.Fatalf("early-exit result URL = %q, want highest-confidence buffered candidate", res.APIURL)
	}
	if res.Confidence != 0.97 {
		t.Fatalf("confidence = %v, want 0.97", res.Confidence)
	}
	if res.Domain != "best.com" || res.CompanyID != "c1" {
		t.Fatalf("result identity wrong: %+v", res)
	}
	_, arm, stop, _, _ := fd.snapshot()
	if arm != 1 || stop != 1 {
		t.Fatalf("router lifecycle arm=%d stop=%d, want 1/1 (routes cleaned up)", arm, stop)
	}
}

func TestRunScan_EarlyExitSignalWithoutCandidate_IsFailure(t *testing.T) {
	sess := newTestSession(t, "empty-early.com")
	close(sess.earlyCh) // signal fired but buffer empty (impossible via HandleEvent)

	fd := newFakeDriver(nil)
	res := runScan(context.Background(), context.Background(),
		scanRequest{RawURL: "https://empty-early.com/careers", Domain: "empty-early.com"},
		sess, fd, zap.NewNop())

	if res.Success {
		t.Fatal("early-exit with empty buffer must not report success")
	}
	if !strings.Contains(res.Error, "no candidate in buffer") {
		t.Fatalf("error = %q, want recognisable empty-buffer error", res.Error)
	}
	if res.Cancelled {
		t.Fatal("this is a scan failure, not a cancellation")
	}
}

func TestRunScan_NoHitWithinWindow_ReturnsFailure(t *testing.T) {
	withShortHitWindow(t, 30*time.Millisecond)
	sess := newTestSession(t, "nohit.com")
	fd := newFakeDriver(nil)

	start := time.Now()
	res := runScan(context.Background(), context.Background(),
		scanRequest{RawURL: "https://nohit.com/careers", Domain: "nohit.com"},
		sess, fd, zap.NewNop())
	elapsed := time.Since(start)

	if res.Success {
		t.Fatalf("expected failure for traffic-free scan, got %+v", res)
	}
	if res.Cancelled {
		t.Fatal("timeout must be a failure, not a cancellation")
	}
	if !strings.Contains(res.Error, "no job API") {
		t.Fatalf("error = %q, want no-job-API failure", res.Error)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("scan took %v; short window did not apply", elapsed)
	}
	if _, _, stop, _, _ := fd.snapshot(); stop != 1 {
		t.Fatalf("router stop count = %d, want 1", stop)
	}
}

func TestRunScan_NavigationErrorWithBufferedHit_StillSucceeds(t *testing.T) {
	sess := newTestSession(t, "naverr-hit.com")
	fd := newFakeDriver(func(d *fakeScanDriver, s *scanSession) {
		d.Emit(strongEvent("https://boards-api.greenhouse.io/v1/boards/naverrhit/jobs", "GET", richJobBody("naverrhit")))
	})
	fd.navErr = errors.New("net::ERR_CONNECTION_RESET")

	res := runScan(context.Background(), context.Background(),
		scanRequest{RawURL: "https://naverr-hit.com/careers", Domain: "naverr-hit.com"},
		sess, fd, zap.NewNop())

	if !res.Success {
		t.Fatalf("a captured candidate must survive a navigation error, got %q", res.Error)
	}
	if !strings.Contains(res.APIURL, "naverrhit") {
		t.Fatalf("unexpected API URL %q", res.APIURL)
	}
}

func TestRunScan_NavigationErrorWithoutHit_ReturnsNavFailure(t *testing.T) {
	withShortHitWindow(t, 30*time.Millisecond)
	sess := newTestSession(t, "naverr.com")
	fd := newFakeDriver(nil)
	fd.navErr = errors.New("net::ERR_NAME_NOT_RESOLVED")

	res := runScan(context.Background(), context.Background(),
		scanRequest{RawURL: "https://naverr.com/careers", Domain: "naverr.com"},
		sess, fd, zap.NewNop())

	if res.Success {
		t.Fatal("navigation error with no candidate must fail")
	}
	if res.Cancelled {
		t.Fatal("navigation failure is not cancellation")
	}
	if !strings.Contains(res.Error, "nav error") || !strings.Contains(res.Error, "ERR_NAME_NOT_RESOLVED") {
		t.Fatalf("error = %q, want wrapped navigation error", res.Error)
	}
}

func TestRunScan_CallerCancelMidScan_ReturnsRecognizableCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	sess := newTestSession(t, "cancel-mid.com")
	fd := newFakeDriver(nil)
	fd.emitDelay = 5 * time.Second // navigation traffic never finishes on its own

	go func() {
		time.Sleep(60 * time.Millisecond)
		cancel()
	}()

	start := time.Now()
	res := runScan(ctx, ctx,
		scanRequest{RawURL: "https://cancel-mid.com/careers", Domain: "cancel-mid.com"},
		sess, fd, zap.NewNop())
	elapsed := time.Since(start)

	if !res.Cancelled {
		t.Fatalf("expected recognisable cancellation result, got %+v", res)
	}
	if res.Success {
		t.Fatal("cancelled scan must not report success")
	}
	if !strings.Contains(res.Error, "scan cancelled") {
		t.Fatalf("error = %q, want identifiable cancellation message", res.Error)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("cancellation not immediate: took %v", elapsed)
	}
	if _, _, stop, _, _ := fd.snapshot(); stop != 1 {
		t.Fatalf("interception routes must still be stopped on cancel (stop=%d)", stop)
	}
}

// ── WorkerPool.Process end-to-end through fakes ─────────────────────────────

func newHermeticPool(t *testing.T, broker tabBroker, factory func(page *rod.Page, req scanRequest) scanDriver) *WorkerPool {
	t.Helper()
	t.Setenv("MIN_CONFIDENCE", "0.60")
	wp := &WorkerPool{
		classifier:    NewClassifier(),
		log:           zap.NewNop(),
		tabs:          broker,
		driverFactory: factory,
	}
	return wp
}

// TestProcess_ConcurrentDomains_ResultsStayByDomain is the headline
// concurrency acceptance test: 8 domains share a 2-tab pool; every scan gets
// its own session/driver and emits a domain-specific high-confidence API URL
// scored by the real classifier. Results must route back to the right domain
// and every leased tab must be returned.
func TestProcess_ConcurrentDomains_ResultsStayByDomain(t *testing.T) {
	domains := []string{
		"alpha.com", "beta.com", "gamma.com", "delta.com",
		"epsilon.com", "zeta.com", "eta.com", "theta.com",
	}
	apiURL := map[string]string{
		"alpha.com":   "https://boards-api.greenhouse.io/v1/boards/alpha/jobs?page=1",
		"beta.com":    "https://api.lever.co/v0/postings/beta?mode=json",
		"gamma.com":   "https://api.ashbyhq.com/job-postings?organization=gamma",
		"delta.com":   "https://myworkdayjobs.com/wday/cxs/delta/External/jobs",
		"epsilon.com": "https://jobs.smartrecruiters.com/epsilon/api/jobs?limit=20",
		"zeta.com":    "https://boards-api.greenhouse.io/v1/boards/zeta/jobs?offset=0",
		"eta.com":     "https://api.lever.co/v0/postings/eta?mode=json&page=2",
		"theta.com":   "https://api.ashbyhq.com/job-postings?organization=theta&limit=50",
	}

	// Sanity-check the fixtures really clear the early-exit threshold with
	// the unchanged fusion + ATS floor before the concurrency run.
	cl := NewClassifier()
	for _, d := range domains {
		ev := strongEvent(apiURL[d], "GET", richJobBody(d))
		urlConf := ScoreURLPath(ev.URL, ev.Method, ev.ContentType, len(ev.ResponseBody))
		bodyConf, _ := cl.ScoreResponseBody(ev.URL, ev.ResponseBody)
		conf := cl.CalculateFinalConfidence(urlConf, bodyConf, ev.URL)
		if conf < earlyExitConfidence {
			t.Fatalf("fixture for %s scores %.3f (< %.2f); tune the fixture", d, conf, earlyExitConfidence)
		}
	}

	broker := newFakeTabBroker(2)
	wp := newHermeticPool(t, broker, func(_ *rod.Page, req scanRequest) scanDriver {
		ev := strongEvent(apiURL[req.Domain], "GET", richJobBody(req.Domain))
		return newFakeDriver(func(d *fakeScanDriver, _ *scanSession) {
			// Interleave goroutine scheduling so buffers/signals are genuinely
			// concurrent rather than serialised.
			time.Sleep(2 * time.Millisecond)
			d.Emit(ev)
		})
	})

	results := make([]CDPResult, len(domains))
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i, d := range domains {
		wg.Add(1)
		go func(i int, domain string) {
			defer wg.Done()
			<-start
			results[i] = wp.Process(context.Background(),
				"https://"+domain+"/careers", domain, "company-"+domain)
		}(i, d)
	}
	close(start)
	wg.Wait()

	for i, d := range domains {
		r := results[i]
		if r.Cancelled {
			t.Errorf("domain %s: unexpected cancellation", d)
			continue
		}
		if !r.Success {
			t.Errorf("domain %s: expected success, got error=%q", d, r.Error)
			continue
		}
		if r.Domain != d {
			t.Errorf("domain attribution wrong: result.Domain=%q requested=%q", r.Domain, d)
		}
		if r.CompanyID != "company-"+d {
			t.Errorf("domain %s: company id = %q", d, r.CompanyID)
		}
		if r.APIURL != apiURL[d] {
			t.Errorf("domain %s: APIURL=%q want %q (cross-domain bleed?)", d, r.APIURL, apiURL[d])
		}
		if r.Confidence < earlyExitConfidence {
			t.Errorf("domain %s: confidence %.3f below early threshold", d, r.Confidence)
		}
		// The returned URL must never be another domain's fixture.
		for other, u := range apiURL {
			if other != d && r.APIURL == u {
				t.Errorf("domain %s received %s belonging to %s", d, r.APIURL, other)
			}
		}
	}

	if got := broker.acquired.Load(); got != int64(len(domains)) {
		t.Errorf("tab acquisitions = %d, want %d", got, len(domains))
	}
	if got := broker.released.Load(); got != int64(len(domains)) {
		t.Errorf("tab releases = %d, want %d (leaked lease?)", got, len(domains))
	}
}

// TestProcess_CancelledWhileWaitingForTab_Recognizable covers both an
// already-cancelled caller and cancellation while queued for a tab.
func TestProcess_CancelledWhileWaitingForTab_Recognizable(t *testing.T) {
	driverCalled := false
	wp := newHermeticPool(t, newFakeTabBroker(0), func(*rod.Page, scanRequest) scanDriver {
		driverCalled = true
		return newFakeDriver(nil)
	})

	// 1) Already-cancelled context: immediate recognizable result.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r := wp.Process(ctx, "https://cancel-wait.com/careers", "cancel-wait.com", "c1")
	if !r.Cancelled || r.Success {
		t.Fatalf("expected cancelled non-success result, got %+v", r)
	}
	if !strings.Contains(r.Error, "cancel") {
		t.Fatalf("error = %q, want recognisable cancellation text", r.Error)
	}
	if driverCalled {
		t.Fatal("driver must not be constructed when tab acquisition is cancelled")
	}

	// 2) Cancelled while queued on an exhausted pool: returns promptly and
	//    consumes no token.
	broker := newFakeTabBroker(0)
	wp.tabs = broker
	ctx2, cancel2 := context.WithCancel(context.Background())
	go func() {
		time.Sleep(80 * time.Millisecond)
		cancel2()
	}()
	start := time.Now()
	r2 := wp.Process(ctx2, "https://cancel-wait2.com/careers", "cancel-wait2.com", "c2")
	elapsed := time.Since(start)
	if !r2.Cancelled || r2.Success {
		t.Fatalf("expected cancelled result while waiting, got %+v", r2)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("cancellation during tab wait took %v", elapsed)
	}
	if broker.acquired.Load() != 0 {
		t.Fatalf("cancelled wait must not acquire a tab (acquired=%d)", broker.acquired.Load())
	}
	if broker.released.Load() != 0 {
		t.Fatalf("cancelled wait must not release a tab (released=%d)", broker.released.Load())
	}
}

// TestProcess_CancellationIsolatedToItsOwnScan verifies a cancelled scan on
// an empty pool does not block or poison a subsequent healthy scan.
func TestProcess_CancellationIsolatedToItsOwnScan(t *testing.T) {
	// Cancelled attempt against an exhausted pool.
	wp := newHermeticPool(t, newFakeTabBroker(0), func(*rod.Page, scanRequest) scanDriver {
		t.Fatal("driver factory must not run for cancelled acquisition")
		return nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cr := wp.Process(ctx, "https://dead.com/careers", "dead.com", "cd")
	if !cr.Cancelled {
		t.Fatalf("expected cancellation, got %+v", cr)
	}

	// A healthy batch-mate on a pool with a free tab succeeds normally.
	goodURL := "https://api.lever.co/v0/postings/survivor?mode=json"
	goodBroker := newFakeTabBroker(1)
	wp.tabs = goodBroker
	wp.driverFactory = func(_ *rod.Page, req scanRequest) scanDriver {
		if req.Domain != "survivor.com" {
			t.Fatalf("factory saw wrong domain %q", req.Domain)
		}
		ev := strongEvent(goodURL, "GET", richJobBody("survivor"))
		return newFakeDriver(func(d *fakeScanDriver, _ *scanSession) { d.Emit(ev) })
	}
	gr := wp.Process(context.Background(), "https://survivor.com/careers", "survivor.com", "cs")
	if !gr.Success {
		t.Fatalf("healthy scan after cancellation failed: %q", gr.Error)
	}
	if gr.APIURL != goodURL {
		t.Fatalf("healthy scan URL = %q want %q", gr.APIURL, goodURL)
	}
	if goodBroker.acquired.Load() != 1 || goodBroker.released.Load() != 1 {
		t.Fatalf("healthy broker balance acquired=%d released=%d", goodBroker.acquired.Load(), goodBroker.released.Load())
	}
}

// TestRodTabBroker_CancelVersusDeadline checks the production broker maps
// explicit cancellation to ErrScanCancelled and deadline exhaustion to the
// timeout sentinel (which keeps the failure→escalation path intact).
func TestRodTabBroker_CancelVersusDeadline(t *testing.T) {
	// Explicitly cancelled caller -> ErrScanCancelled and the pooled page is
	// not consumed.
	b := &rodTabBroker{pool: make(chan *rod.Page, 1), timeout: time.Second}
	dummy := &rod.Page{}
	b.pool <- dummy
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := b.Acquire(ctx); !errors.Is(err, ErrScanCancelled) {
		t.Fatalf("cancelled ctx: err = %v, want ErrScanCancelled", err)
	}
	if len(b.pool) != 1 {
		t.Fatal("cancelled acquire must not consume a pooled tab")
	}

	// Caller deadline shorter than the acquire window -> timeout failure.
	b2 := &rodTabBroker{pool: make(chan *rod.Page, 1), timeout: 5 * time.Second}
	ctx2, cancel2 := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel2()
	if _, err := b2.Acquire(ctx2); !errors.Is(err, ErrTabAcquireTimeout) {
		t.Fatalf("deadline ctx: err = %v, want ErrTabAcquireTimeout", err)
	}

	// The broker's own acquire timeout with a live caller -> timeout failure.
	b3 := &rodTabBroker{pool: make(chan *rod.Page, 1), timeout: 20 * time.Millisecond}
	start := time.Now()
	if _, err := b3.Acquire(context.Background()); !errors.Is(err, ErrTabAcquireTimeout) {
		t.Fatalf("own timeout: err = %v, want ErrTabAcquireTimeout", err)
	}
	if time.Since(start) > time.Second {
		t.Fatal("acquire timeout did not fire promptly")
	}

	// A delivered tab is leased and released back.
	page := &rod.Page{} // zero-value token; the fake lease path does not call rod
	b4 := &rodTabBroker{pool: make(chan *rod.Page, 1), timeout: time.Second}
	b4.pool <- page
	lease, err := b4.Acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire with available tab failed: %v", err)
	}
	if lease.Page() != page {
		t.Fatal("lease did not return the borrowed page")
	}
	lease.Release()
	select {
	case returned := <-b4.pool:
		if returned != page {
			t.Fatal("release did not return the same page")
		}
	default:
		t.Fatal("released page was not returned to the pool")
	}
	lease.Release() // idempotent: second release must not double-send
}

// TestProcess_RepeatedSameDomain_StableAndRoutesCleaned reuses one driver
// (standing in for one recycled tab) across two scans of the same domain.
// Conclusions must be identical, each scan arms/stops/resets its own route
// lifecycle, and a stale event emitted after cleanup cannot leak in.
func TestProcess_RepeatedSameDomain_StableAndRoutesCleaned(t *testing.T) {
	goodURL := "https://boards-api.greenhouse.io/v1/boards/repeatco/jobs?page=1"
	ev := strongEvent(goodURL, "GET", richJobBody("repeatco"))
	fd := newFakeDriver(func(d *fakeScanDriver, _ *scanSession) { d.Emit(ev) })

	broker := newFakeTabBroker(1)
	wp := newHermeticPool(t, broker, func(*rod.Page, scanRequest) scanDriver {
		return fd // same "tab"/driver for every scan, like a recycled pool page
	})

	runOnce := func() CDPResult {
		return wp.Process(context.Background(),
			"https://repeatco.com/careers", "repeatco.com", "co-repeat")
	}

	r1 := runOnce()
	if !r1.Success {
		t.Fatalf("first scan failed: %q", r1.Error)
	}
	if r1.APIURL != goodURL {
		t.Fatalf("first scan URL = %q want %q", r1.APIURL, goodURL)
	}

	// Simulate a stale request arriving on the recycled tab AFTER scan 1's
	// router was removed. It must be dropped by the disarmed driver.
	stale := strongEvent("https://stale-leak.example.com/jobs", "GET", richJobBody("stale"))
	if out := fd.Emit(stale); out.Action != EventContinue {
		t.Fatalf("stale post-cleanup event action = %v, want EventContinue", out.Action)
	}

	r2 := runOnce()
	if !r2.Success {
		t.Fatalf("second (repeat) scan failed: %q", r2.Error)
	}
	if r2.APIURL != r1.APIURL {
		t.Fatalf("repeat scan URL changed: first=%q second=%q", r1.APIURL, r2.APIURL)
	}
	if r2.Confidence != r1.Confidence {
		t.Fatalf("repeat confidence unstable: first=%v second=%v", r1.Confidence, r2.Confidence)
	}
	if r2.Domain != r1.Domain || r2.CompanyID != r1.CompanyID {
		t.Fatalf("repeat result identity changed: %+v vs %+v", r2, r1)
	}

	prepare, arm, stop, reset, _ := fd.snapshot()
	if prepare != 2 || arm != 2 || stop != 2 || reset != 2 {
		t.Fatalf("lifecycle counts = prepare:%d arm:%d stop:%d reset:%d; want 2/2/2/2",
			prepare, arm, stop, reset)
	}
	if broker.acquired.Load() != 2 || broker.released.Load() != 2 {
		t.Fatalf("broker balance acquired=%d released=%d want 2/2", broker.acquired.Load(), broker.released.Load())
	}

	// A stale event after the second cleanup is likewise ignored.
	if out := fd.Emit(stale); out.Action != EventContinue {
		t.Fatalf("stale event after second cleanup action = %v, want EventContinue", out.Action)
	}
}

// TestProcess_FailureStillReturnsFailure_AndReleasesTab ensures the original
// failure contract is preserved: no candidate -> Success=false (the cmd
// layer marks failed and escalates), the tab is released and cleanup runs.
func TestProcess_FailureStillReturnsFailure_AndReleasesTab(t *testing.T) {
	withShortHitWindow(t, 30*time.Millisecond)
	fd := newFakeDriver(nil)
	broker := newFakeTabBroker(1)
	wp := newHermeticPool(t, broker, func(*rod.Page, scanRequest) scanDriver { return fd })

	r := wp.Process(context.Background(), "https://ghost-domain.com/careers", "ghost-domain.com", "co-ghost")
	if r.Success {
		t.Fatalf("traffic-free domain must not report success: %+v", r)
	}
	if r.Cancelled {
		t.Fatal("timeout failure must not be flagged cancelled")
	}
	if !strings.Contains(r.Error, "no job API") {
		t.Fatalf("error = %q, want failure reason for escalation", r.Error)
	}
	if got := broker.released.Load(); got != 1 {
		t.Fatalf("tab release count = %d, want 1", got)
	}
	if _, arm, stop, reset, _ := fd.snapshot(); arm != 1 || stop != 1 || reset != 1 {
		t.Fatalf("cleanup counts arm=%d stop=%d reset=%d, want 1/1/1", arm, stop, reset)
	}
}

// TestScanSession_KnownATSFloor_PreservedThroughPipeline verifies the
// unchanged ATS lower-bound rule still applies inside the new session
// pipeline (fusion confidence is raised to 0.62 for known ATS domains when
// the body score exceeds 0.20).
func TestScanSession_KnownATSFloor_PreservedThroughPipeline(t *testing.T) {
	sess := newTestSession(t, "floor.com")
	sess.MarkNavigationStart()
	body := []byte(`{"jobs":[{"title":"Engineer","location":{"city":"NYC"}}]}`)
	ev := ScanEvent{
		URL:          "https://api.greenhouse.io/v1/boards/acme/jobs",
		Method:       "GET",
		ResourceType: "XHR",
		ContentType:  "application/json",
		ResponseBody: body,
	}
	out := sess.HandleEvent(ev)
	if out.Candidate == nil {
		t.Fatalf("floored confidence should cross MIN_CONFIDENCE=0.60 and buffer; action=%v", out.Action)
	}
	best := sess.BestCandidate()
	if best.Confidence < 0.62-1e-9 {
		t.Fatalf("ATS floor not applied through pipeline: confidence=%.4f want >=0.62", best.Confidence)
	}
	if best.Confidence >= earlyExitConfidence {
		t.Fatalf("weak fixture should not early-exit at %.3f", best.Confidence)
	}
}
