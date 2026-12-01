package scanner_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ilyxenc/rattle/internal/docker"
	"github.com/ilyxenc/rattle/internal/models"
	"github.com/ilyxenc/rattle/internal/rules"
	"github.com/ilyxenc/rattle/internal/scanner"
	"github.com/ilyxenc/rattle/internal/telegram"
)

// ---------------------------------------------------------------------------
// Fakes
// ---------------------------------------------------------------------------

type fakeNotifier struct {
	mu    sync.Mutex
	notes []telegram.Notification
}

func (n *fakeNotifier) Notify(_ context.Context, note telegram.Notification) error {
	n.mu.Lock()
	n.notes = append(n.notes, note)
	n.mu.Unlock()
	return nil
}

func (n *fakeNotifier) all() []telegram.Notification {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]telegram.Notification(nil), n.notes...)
}

func (n *fakeNotifier) logEvents() []telegram.Notification {
	var out []telegram.Notification
	for _, note := range n.all() {
		if note.Type == telegram.NotificationLogEvent {
			out = append(out, note)
		}
	}
	return out
}

func (n *fakeNotifier) logCount() int { return len(n.logEvents()) }

// blockingLogNotifier records notifications but blocks the first log-event
// delivery until its context is cancelled or release is closed.
type blockingLogNotifier struct {
	mu      sync.Mutex
	notes   []telegram.Notification
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func newBlockingLogNotifier() *blockingLogNotifier {
	return &blockingLogNotifier{entered: make(chan struct{}), release: make(chan struct{})}
}

func (n *blockingLogNotifier) Notify(ctx context.Context, note telegram.Notification) error {
	n.mu.Lock()
	n.notes = append(n.notes, note)
	n.mu.Unlock()

	if note.Type != telegram.NotificationLogEvent {
		return nil
	}
	n.once.Do(func() { close(n.entered) })
	select {
	case <-n.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (n *blockingLogNotifier) logCount() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	count := 0
	for _, note := range n.notes {
		if note.Type == telegram.NotificationLogEvent {
			count++
		}
	}
	return count
}

type fakeSource struct {
	mu       sync.Mutex
	infos    []docker.ContainerInfo
	listErr  error
	events   chan scanner.ContainerEvent
	errs     chan error
	listings atomic.Int32
}

func newFakeSource(infos ...docker.ContainerInfo) *fakeSource {
	return &fakeSource{
		infos:  infos,
		events: make(chan scanner.ContainerEvent, 64),
		errs:   make(chan error, 1),
	}
}

func (f *fakeSource) ListRunning(ctx context.Context) ([]docker.ContainerInfo, error) {
	f.listings.Add(1)
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.listErr != nil {
		return nil, f.listErr
	}
	return append([]docker.ContainerInfo(nil), f.infos...), nil
}

func (f *fakeSource) Watch(_ context.Context) (<-chan scanner.ContainerEvent, <-chan error) {
	return f.events, f.errs
}

func (f *fakeSource) setInfos(infos ...docker.ContainerInfo) {
	f.mu.Lock()
	f.infos = infos
	f.mu.Unlock()
}

type fakeRun struct {
	info docker.ContainerInfo
	ctx  context.Context
	emit scanner.LineHandler
	done chan struct{}
}

type fakeStreamer struct {
	mu    sync.Mutex
	runs  []*fakeRun
	onRun func(*fakeRun)
}

func (s *fakeStreamer) Stream(ctx context.Context, info docker.ContainerInfo, emit scanner.LineHandler) error {
	run := &fakeRun{info: info, ctx: ctx, emit: emit, done: make(chan struct{})}
	s.mu.Lock()
	s.runs = append(s.runs, run)
	hook := s.onRun
	s.mu.Unlock()

	if hook != nil {
		hook(run)
	}
	<-ctx.Done()
	close(run.done)
	return ctx.Err()
}

func (s *fakeStreamer) allRuns() []*fakeRun {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*fakeRun(nil), s.runs...)
}

func (s *fakeStreamer) runCount() int { return len(s.allRuns()) }

func (s *fakeStreamer) runsFor(id string) []*fakeRun {
	var out []*fakeRun
	for _, r := range s.allRuns() {
		if r.info.ID == id {
			out = append(out, r)
		}
	}
	return out
}

func (s *fakeStreamer) latestRunFor(id string) *fakeRun {
	runs := s.runsFor(id)
	if len(runs) == 0 {
		return nil
	}
	return runs[len(runs)-1]
}

type mutableLoader struct {
	mu       sync.Mutex
	snapshot *rules.Snapshot
	err      error
	calls    atomic.Int32
}

func (l *mutableLoader) load(_ context.Context) (*rules.Snapshot, error) {
	l.calls.Add(1)
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.err != nil {
		return nil, l.err
	}
	return l.snapshot, nil
}

func (l *mutableLoader) set(snapshot *rules.Snapshot, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.snapshot = snapshot
	l.err = err
}

// ---------------------------------------------------------------------------
// Helpers and fixtures
// ---------------------------------------------------------------------------

func waitUntil(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func errorSnapshot(t *testing.T, mutate func(*rules.Snapshot)) *rules.Snapshot {
	t.Helper()
	snap := mustErrorSnapshot()
	if mutate != nil {
		mutate(snap)
	}
	return snap
}

// mustErrorSnapshot builds an allow-all blacklist snapshot with the default
// error include pattern. The regex is a compile-time-constant valid pattern,
// so no *testing.T is needed (usable from Loader closures).
func mustErrorSnapshot() *rules.Snapshot {
	snap := rules.NewSnapshot().WithMode(models.Blacklist)
	if err := snap.AddLogInclude(models.EventTypeError, `(?i)\berror\b`); err != nil {
		panic(fmt.Sprintf("invalid built-in test regex: %v", err))
	}
	return snap
}

var (
	webInfo   = docker.ContainerInfo{ID: "container-web-id-0001", Name: "web", Image: "nginx:1.27", Labels: map[string]string{"app": "web"}}
	dbInfo    = docker.ContainerInfo{ID: "container-db-id-0002", Name: "db", Image: "postgres:16", Labels: map[string]string{"app": "db"}}
	cacheInfo = docker.ContainerInfo{ID: "container-cache-id-0003", Name: "cache", Image: "redis:7", Labels: map[string]string{"app": "cache"}}
	raceInfo  = docker.ContainerInfo{ID: "container-race-id-0004", Name: "race-app", Image: "race:latest"}
)

func newTestManager(t *testing.T, store *rules.Store, src scanner.ContainerSource, str scanner.LogStreamer, notif scanner.Notifier, bus *rules.ChangeBus) *scanner.LogScanManager {
	t.Helper()
	m := scanner.NewManager(context.Background(), scanner.Options{
		Rules:           store,
		Notifier:        notif,
		Containers:      src,
		Logs:            str,
		Bus:             bus,
		ShutdownTimeout: 5 * time.Second,
		NotifyTimeout:   2 * time.Second,
	})
	t.Cleanup(func() { m.StopAll() })
	return m
}

func startManager(t *testing.T, m *scanner.LogScanManager) {
	t.Helper()
	if err := m.StartAll(); err != nil {
		t.Fatalf("StartAll failed: %v", err)
	}
}

// ---------------------------------------------------------------------------
// Scenario 1 + baseline: unchanged rules still push hits, and an admin rule
// add/delete takes effect promptly through the same reload kick the HTTP
// handlers / Postgres NOTIFY / poller use.
// ---------------------------------------------------------------------------

func TestBaselinePushAndRuleChangeEffect(t *testing.T) {
	t.Parallel()

	v1 := errorSnapshot(t, func(s *rules.Snapshot) {
		// Blacklist entry that matches none of the fixtures.
		s.AddContainerRule(models.Blacklist, models.ContainerName, "unrelated")
		if err := s.AddLogExclude(`(?i)heartbeat`); err != nil {
			t.Fatal(err)
		}
	})
	loader := &mutableLoader{snapshot: v1}
	store := rules.NewStore(loader.load, v1, nil)
	src := newFakeSource(webInfo, dbInfo)
	str := &fakeStreamer{}
	notif := &fakeNotifier{}
	bus := rules.NewChangeBus()
	m := newTestManager(t, store, src, str, notif, bus)
	startManager(t, m)

	waitUntil(t, time.Second, "both initial scanners started", func() bool {
		return str.runCount() == 2
	})
	webRun := str.latestRunFor(webInfo.ID)
	dbRun := str.latestRunFor(dbInfo.ID)
	if webRun == nil || dbRun == nil {
		t.Fatal("missing initial runs")
	}

	// --- Baseline behaviour: matching lines are pushed via the notifier. ---
	webRun.emit("2026-01-01T00:00:00Z INFO boot completed")
	webRun.emit("ERROR disk full on /var/lib")
	webRun.emit("ERROR heartbeat detected") // matches include but is excluded
	webRun.emit("everything is fine")

	events := notif.logEvents()
	if len(events) != 1 {
		t.Fatalf("expected exactly 1 log alert under baseline rules, got %d: %+v", len(events), events)
	}
	if events[0].EventType != models.EventTypeError {
		t.Fatalf("event type = %q, want %q", events[0].EventType, models.EventTypeError)
	}
	if events[0].Details != "ERROR disk full on /var/lib" {
		t.Fatalf("alert details = %q", events[0].Details)
	}
	if events[0].Container.Name != webInfo.Name {
		t.Fatalf("alert container = %q, want %q", events[0].Container.Name, webInfo.Name)
	}

	// --- Admin adds a container blacklist rule for "web": scanner must stop
	// promptly (this is the kick path wired to the rule APIs). ---
	v2 := errorSnapshot(t, func(s *rules.Snapshot) {
		s.AddContainerRule(models.Blacklist, models.ContainerName, "unrelated")
		s.AddContainerRule(models.Blacklist, models.ContainerName, "web") // new rule
		if err := s.AddLogExclude(`(?i)heartbeat`); err != nil {
			t.Fatal(err)
		}
	})
	loader.set(v2, nil)

	changeStart := time.Now()
	m.KickReload()
	waitUntil(t, 2*time.Second, "web scanner stopped after container rule add", func() bool {
		r := str.latestRunFor(webInfo.ID)
		return r != nil && r.ctx.Err() != nil
	})
	applyLatency := time.Since(changeStart)
	t.Logf("container rule change applied in %s", applyLatency)
	if applyLatency > time.Second {
		t.Fatalf("rule change took %s — not prompt enough", applyLatency)
	}
	if store.Current() != v2 {
		t.Fatal("store did not publish v2")
	}

	// db must keep scanning under the unchanged rule decision.
	if dbRun.ctx.Err() != nil {
		t.Fatal("db scanner was cancelled although new rules still allow it")
	}

	// --- A newly visible container that the new rules allow gets scanned. ---
	src.setInfos(webInfo, dbInfo, cacheInfo)
	v3 := errorSnapshot(t, func(s *rules.Snapshot) {
		s.AddContainerRule(models.Blacklist, models.ContainerName, "web")
		if err := s.AddLogExclude(`(?i)heartbeat`); err != nil {
			t.Fatal(err)
		}
	})
	loader.set(v3, nil)
	m.KickReload()
	waitUntil(t, 2*time.Second, "cache scanner started after reconciliation", func() bool {
		r := str.latestRunFor(cacheInfo.ID)
		return r != nil && r.ctx.Err() == nil
	})
	cacheRun := str.latestRunFor(cacheInfo.ID)
	cacheRun.emit("ERROR cache eviction failed")
	if got := notif.logCount(); got != 2 {
		t.Fatalf("expected cache alert (total 2), got %d", got)
	}
	last := notif.logEvents()[len(notif.logEvents())-1]
	if last.Container.Name != cacheInfo.Name || last.Details != "ERROR cache eviction failed" {
		t.Fatalf("unexpected cache alert: %+v", last)
	}

	// --- Admin adds a log exclusion: the same line text must no longer hit. ---
	v4 := errorSnapshot(t, func(s *rules.Snapshot) {
		s.AddContainerRule(models.Blacklist, models.ContainerName, "web")
		if err := s.AddLogExclude(`(?i)heartbeat`); err != nil {
			t.Fatal(err)
		}
		if err := s.AddLogExclude(`eviction`); err != nil { // new log rule
			t.Fatal(err)
		}
	})
	loader.set(v4, nil)
	m.KickReload()
	waitUntil(t, 2*time.Second, "log rule reload published", func() bool {
		return store.Current() == v4
	})
	cacheRun.emit("ERROR cache eviction failed again")
	time.Sleep(50 * time.Millisecond)
	if got := notif.logCount(); got != 2 {
		t.Fatalf("new exclusion did not suppress matching line: alerts=%d", got)
	}

	// --- The in-process ChangeBus path (used by co-located wiring and the
	// handler's bus publish) also triggers immediate application. ---
	v5 := rules.NewSnapshot().WithMode(models.Whitelist).
		AddContainerRule(models.Whitelist, models.ContainerName, "db")
	if err := v5.AddLogInclude(models.EventTypeError, `(?i)\berror\b`); err != nil {
		t.Fatal(err)
	}
	loader.set(v5, nil)
	bus.Publish()
	waitUntil(t, 2*time.Second, "bus signal applied whitelist snapshot", func() bool {
		return store.Current() == v5 && str.latestRunFor(cacheInfo.ID).ctx.Err() != nil
	})
	if dbRun.ctx.Err() != nil {
		t.Fatal("whitelist change incorrectly stopped the allowed db scanner")
	}

	m.StopAll()
	for _, r := range str.allRuns() {
		select {
		case <-r.done:
		case <-time.After(2 * time.Second):
			t.Fatalf("run for %s did not finish after StopAll", r.info.Name)
		}
	}
}

// ---------------------------------------------------------------------------
// Scenario 2: a failed reload keeps serving the last complete snapshot and
// records the failure; recovery applies the new rules.
// ---------------------------------------------------------------------------

func TestReloadFailureFallsBackToLastSnapshot(t *testing.T) {
	t.Parallel()

	v1 := errorSnapshot(t, func(s *rules.Snapshot) {
		s.AddContainerRule(models.Blacklist, models.ContainerName, "evil")
	})
	loader := &mutableLoader{snapshot: v1}

	var (
		errMu    sync.Mutex
		failures []error
	)
	store := rules.NewStore(loader.load, v1, func(err error) {
		errMu.Lock()
		failures = append(failures, err)
		errMu.Unlock()
	})

	evil := docker.ContainerInfo{ID: "evil-id", Name: "evil-box", Image: "evil/img"}
	good := docker.ContainerInfo{ID: "good-id", Name: "good-box", Image: "good/img"}
	src := newFakeSource(evil, good)
	str := &fakeStreamer{}
	notif := &fakeNotifier{}
	m := newTestManager(t, store, src, str, notif, nil)
	startManager(t, m)

	// v1 blacklists "evil": only good gets a scanner.
	waitUntil(t, time.Second, "only allowed container scanned", func() bool {
		return str.runCount() == 1 && str.latestRunFor(good.ID) != nil
	})
	if r := str.latestRunFor(good.ID); r == nil || r.info.Name != "good-box" {
		t.Fatalf("expected only good-box scanner, runs=%+v", str.allRuns())
	}

	// Reload fails (DB error): the manager must stay on v1 and keep alerting.
	boom := errors.New("database is unavailable")
	loader.set(nil, boom)
	m.KickReload()
	waitUntil(t, time.Second, "failure recorded by error handler", func() bool {
		errMu.Lock()
		defer errMu.Unlock()
		return len(failures) >= 1
	})

	if store.Current() != v1 {
		t.Fatal("failed reload replaced the last good snapshot")
	}
	if !store.Current().IgnoresContainer(evil) || !store.Current().AllowsContainer(good) {
		t.Fatal("retained snapshot no longer evaluates correctly")
	}

	goodRun := str.latestRunFor(good.ID)
	goodRun.emit("ERROR still matched by retained rules")
	if got := notif.logCount(); got != 1 {
		t.Fatalf("baseline alerting broke during reload failure: count=%d", got)
	}
	errMu.Lock()
	if !errors.Is(failures[0], boom) {
		errMu.Unlock()
		t.Fatalf("recorded failure = %v, want %v", failures[0], boom)
	}
	errMu.Unlock()

	// Recovery with a new snapshot that also blacklists good: reconciliation
	// must stop the previously scanning container.
	v2 := errorSnapshot(t, func(s *rules.Snapshot) {
		s.AddContainerRule(models.Blacklist, models.ContainerName, "evil")
		s.AddContainerRule(models.Blacklist, models.ContainerName, "good")
	})
	loader.set(v2, nil)
	m.KickReload()
	waitUntil(t, 2*time.Second, "recovery snapshot applied and good scanner stopped", func() bool {
		r := str.latestRunFor(good.ID)
		return store.Current() == v2 && r != nil && r.ctx.Err() != nil
	})

	m.StopAll()
}

// ---------------------------------------------------------------------------
// Scenario 3: shutdown concurrent with reload/event activity. Stop must be
// idempotent, bounded, must cancel all in-flight scans and must not emit
// alerts after the gate closes.
// ---------------------------------------------------------------------------

type stormLoader struct {
	calls atomic.Int32
}

func (l *stormLoader) load(_ context.Context) (*rules.Snapshot, error) {
	n := l.calls.Add(1)
	if n%3 == 0 {
		return nil, errors.New("simulated reload failure")
	}
	return mustErrorSnapshot(), nil
}

func TestShutdownConcurrentWithReloadsAndEvents(t *testing.T) {
	t.Parallel()

	const n = 6
	infos := make([]docker.ContainerInfo, n)
	for i := range infos {
		infos[i] = docker.ContainerInfo{
			ID:    fmt.Sprintf("storm-c-%d", i),
			Name:  fmt.Sprintf("storm-container-%d", i),
			Image: "storm/img:1",
		}
	}

	loader := &stormLoader{}
	store := rules.NewStore(loader.load, mustErrorSnapshot(), func(error) {})
	src := newFakeSource(infos...)
	str := &fakeStreamer{}
	notif := &fakeNotifier{}
	bus := rules.NewChangeBus()
	m := newTestManager(t, store, src, str, notif, bus)
	startManager(t, m)

	waitUntil(t, time.Second, "all storm scanners started", func() bool {
		return str.runCount() == n
	})

	stormStop := make(chan struct{})
	var stormWG sync.WaitGroup

	// Kicks through the serialized command path.
	for range 3 {
		stormWG.Add(1)
		go func() {
			defer stormWG.Done()
			for {
				select {
				case <-stormStop:
					return
				default:
				}
				m.KickReload()
				runtime.Gosched()
			}
		}()
	}

	// Direct concurrent Store reloads (serialized inside the store; some fail).
	for range 2 {
		stormWG.Add(1)
		go func() {
			defer stormWG.Done()
			for {
				select {
				case <-stormStop:
					return
				default:
				}
				_, _ = store.Reload(context.Background())
				runtime.Gosched()
			}
		}()
	}

	// Container event storm (start/die/destroy cycling all IDs).
	stormWG.Add(1)
	go func() {
		defer stormWG.Done()
		actions := []string{"start", "die", "destroy"}
		for i := 0; ; i++ {
			select {
			case <-stormStop:
				return
			default:
			}
			ev := scanner.ContainerEvent{
				ID:     fmt.Sprintf("storm-c-%d", i%n),
				Name:   fmt.Sprintf("storm-container-%d", i%n),
				Action: actions[i%len(actions)],
			}
			select {
			case src.events <- ev:
			case <-stormStop:
				return
			}
		}
	}()

	time.Sleep(150 * time.Millisecond)
	close(stormStop)
	stormWG.Wait()

	// Concurrent repeated shutdown: no panic, bounded wait.
	var stopWG sync.WaitGroup
	stopStart := time.Now()
	for range 8 {
		stopWG.Add(1)
		go func() {
			defer stopWG.Done()
			m.StopAll()
		}()
	}
	stopWG.Wait()
	if elapsed := time.Since(stopStart); elapsed > 5*time.Second {
		t.Fatalf("concurrent StopAll took %s (expected bounded shutdown)", elapsed)
	}

	// Repeated sequential shutdown must also be panic-free.
	for range 5 {
		m.StopAll()
	}

	// Every scanner run (including sessions created by late reconciliation)
	// must have observed cancellation and exited.
	waitUntil(t, 2*time.Second, "all scanner runs finished", func() bool {
		for _, r := range str.allRuns() {
			select {
			case <-r.done:
			default:
				return false
			}
		}
		return str.runCount() >= n
	})

	// A line judged after the shutdown gate closed must not alert.
	before := notif.logCount()
	if runs := str.allRuns(); len(runs) > 0 {
		runs[0].emit("ERROR emitted after shutdown gate closed")
	}
	time.Sleep(50 * time.Millisecond)
	if after := notif.logCount(); after != before {
		t.Fatalf("alerts emitted after shutdown: before=%d after=%d", before, after)
	}
}

// An alert delivery still in flight when StopAll arrives must be aborted by
// context cancellation, and StopAll must return within the bound.
func TestShutdownAbortsInFlightNotification(t *testing.T) {
	t.Parallel()

	snap := errorSnapshot(t, nil)
	store := rules.NewStore(func(context.Context) (*rules.Snapshot, error) { return snap, nil }, snap, nil)
	src := newFakeSource(webInfo)
	notif := newBlockingLogNotifier()
	str := &fakeStreamer{
		onRun: func(r *fakeRun) {
			r.emit("ERROR line whose Telegram delivery is stuck")
		},
	}
	m := scanner.NewManager(context.Background(), scanner.Options{
		Rules:           store,
		Notifier:        notif,
		Containers:      src,
		Logs:            str,
		ShutdownTimeout: 3 * time.Second,
		NotifyTimeout:   10 * time.Second, // outer timeout must not fire before shutdown cancels
	})
	t.Cleanup(m.StopAll)
	startManager(t, m)

	select {
	case <-notif.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight log notification never started")
	}

	stopped := make(chan struct{})
	go func() {
		m.StopAll()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(3 * time.Second):
		t.Fatal("StopAll blocked while a notification was in flight")
	}

	if got := notif.logCount(); got != 1 {
		t.Fatalf("expected exactly the one in-flight alert recorded, got %d", got)
	}
	time.Sleep(50 * time.Millisecond)
	if got := notif.logCount(); got != 1 {
		t.Fatalf("new alerts appeared after shutdown: count=%d", got)
	}

	// Repeated stop is safe.
	m.StopAll()
}

// ---------------------------------------------------------------------------
// Boundary: a container start event racing a rule change must end with the
// decision matching the latest committed snapshot.
// ---------------------------------------------------------------------------

func TestStartEventRaceConvergesToLatestRules(t *testing.T) {
	t.Parallel()

	t.Run("start decided on old snapshot then rule forbids container", func(t *testing.T) {
		v1 := errorSnapshot(t, nil) // allow everything
		loader := &mutableLoader{snapshot: v1}
		store := rules.NewStore(loader.load, v1, nil)
		src := newFakeSource() // empty at startup
		str := &fakeStreamer{}
		notif := &fakeNotifier{}
		m := newTestManager(t, store, src, str, notif, nil)
		startManager(t, m)

		waitUntil(t, time.Second, "initial empty reconciliation", func() bool {
			return str.runCount() == 0
		})

		// Container appears and its start event is processed under v1.
		src.setInfos(raceInfo)
		src.events <- scanner.ContainerEvent{ID: raceInfo.ID, Name: raceInfo.Name, Action: "start"}
		waitUntil(t, time.Second, "start event started scanner under old rules", func() bool {
			r := str.latestRunFor(raceInfo.ID)
			return r != nil && r.ctx.Err() == nil
		})

		// Rule change commits (v2 blacklists race-app) and the change signal
		// arrives almost immediately after the start decision.
		v2 := errorSnapshot(t, func(s *rules.Snapshot) {
			s.AddContainerRule(models.Blacklist, models.ContainerName, "race-app")
		})
		loader.set(v2, nil)
		m.KickReload()

		waitUntil(t, 2*time.Second, "final state matches v2 (scanner stopped)", func() bool {
			r := str.latestRunFor(raceInfo.ID)
			return store.Current() == v2 && r != nil && r.ctx.Err() != nil
		})

		time.Sleep(50 * time.Millisecond)
		for _, r := range str.runsFor(raceInfo.ID) {
			if r.ctx.Err() == nil {
				t.Fatal("a scanner for the newly forbidden container is still active")
			}
		}
		m.StopAll()
	})

	t.Run("new rule already committed before start event", func(t *testing.T) {
		v2 := errorSnapshot(t, func(s *rules.Snapshot) {
			s.AddContainerRule(models.Blacklist, models.ContainerName, "race-app")
		})
		loader := &mutableLoader{snapshot: v2}
		store := rules.NewStore(loader.load, v2, nil)
		src := newFakeSource()
		str := &fakeStreamer{}
		notif := &fakeNotifier{}
		m := newTestManager(t, store, src, str, notif, nil)
		startManager(t, m)

		beforeListings := src.listings.Load()
		src.setInfos(raceInfo)
		src.events <- scanner.ContainerEvent{ID: raceInfo.ID, Name: raceInfo.Name, Action: "start"}

		// The event handler performs a ListRunning; wait for it to be served.
		waitUntil(t, time.Second, "start event handled", func() bool {
			return src.listings.Load() > beforeListings
		})
		time.Sleep(100 * time.Millisecond)

		if str.runCount() != 0 {
			t.Fatalf("container forbidden by current snapshot must not be scanned, runs=%d", str.runCount())
		}
		m.StopAll()
	})
}

// Property-style storm: many containers, interleaved start events and
// reloads cycling rule versions; after settling on a final snapshot the
// active scanner set must exactly match that snapshot's allow decisions.
func TestReconcileStormConvergesToFinalSnapshot(t *testing.T) {
	t.Parallel()

	const n = 10
	infos := make([]docker.ContainerInfo, n)
	for i := range infos {
		infos[i] = docker.ContainerInfo{ID: fmt.Sprintf("storm2-c-%d", i), Name: fmt.Sprintf("app-%d", i)}
	}

	allowAll := errorSnapshot(t, nil)
	// Final rules blacklist every even-indexed app by exact name substring.
	final := errorSnapshot(t, func(s *rules.Snapshot) {
		for i := 0; i < n; i += 2 {
			s.AddContainerRule(models.Blacklist, models.ContainerName, fmt.Sprintf("app-%d", i))
		}
	})

	loader := &mutableLoader{snapshot: allowAll}
	store := rules.NewStore(loader.load, allowAll, nil)
	src := newFakeSource(infos...)
	str := &fakeStreamer{}
	notif := &fakeNotifier{}
	m := newTestManager(t, store, src, str, notif, rules.NewChangeBus())
	startManager(t, m)
	waitUntil(t, time.Second, "initial scanners", func() bool { return str.runCount() == n })

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		i := 0
		for {
			select {
			case <-stop:
				return
			default:
			}
			// Cycle between allow-all and a mixed version while events fly.
			if i%2 == 0 {
				loader.set(allowAll, nil)
			} else {
				mixed := errorSnapshot(t, func(s *rules.Snapshot) {
					s.AddContainerRule(models.Blacklist, models.ContainerName, "app-0")
					s.AddContainerRule(models.Blacklist, models.ContainerName, "app-5")
				})
				loader.set(mixed, nil)
			}
			m.KickReload()
			ev := scanner.ContainerEvent{
				ID:     fmt.Sprintf("storm2-c-%d", i%n),
				Name:   fmt.Sprintf("app-%d", i%n),
				Action: "start",
			}
			select {
			case src.events <- ev:
			case <-stop:
				return
			}
			i++
			runtime.Gosched()
		}
	}()

	time.Sleep(200 * time.Millisecond)
	close(stop)
	wg.Wait()

	// Settle on the final committed rules and request one more reconcile.
	loader.set(final, nil)
	m.KickReload()

	waitUntil(t, 3*time.Second, "scanner set matches final snapshot", func() bool {
		current := store.Current()
		if current != final {
			return false
		}
		for _, info := range infos {
			active := false
			for _, r := range str.runsFor(info.ID) {
				if r.ctx.Err() == nil {
					active = true
					break
				}
			}
			if current.AllowsContainer(info) != active {
				return false
			}
		}
		return true
	})

	m.StopAll()
}
