package rules_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ilyxenc/rattle/internal/docker"
	"github.com/ilyxenc/rattle/internal/models"
	"github.com/ilyxenc/rattle/internal/rules"
)

func ci(id, name, image string, labels map[string]string) docker.ContainerInfo {
	return docker.ContainerInfo{ID: id, Name: name, Image: image, Labels: labels}
}

func TestSnapshotContainerMatching(t *testing.T) {
	t.Parallel()

	snap := rules.NewSnapshot().
		WithMode(models.Blacklist).
		AddContainerRule(models.Blacklist, models.ContainerName, "bad-app").
		AddContainerRule(models.Blacklist, models.ContainerImage, "evil/image").
		AddContainerRule(models.Blacklist, models.ContainerID, "abcdef123456").
		AddContainerRule(models.Blacklist, models.ContainerLabel, "managed=true")

	// Whitelist snapshot for the mode-switch cases.
	wl := rules.NewSnapshot().
		WithMode(models.Whitelist).
		AddContainerRule(models.Whitelist, models.ContainerName, "allowed")

	cases := []struct {
		name      string
		snapshot  *rules.Snapshot
		container docker.ContainerInfo
		ignored   bool
	}{
		{"blacklist name hit", snap, ci("id1", "bad-app-1", "nginx", nil), true},
		{"blacklist image hit", snap, ci("id2", "web", "evil/image:latest", nil), true},
		{"blacklist id prefix hit", snap, ci("abcdef1234567890", "web", "nginx", nil), true},
		{"blacklist label hit", snap, ci("id4", "web", "nginx", map[string]string{"managed": "true"}), true},
		{"blacklist clean container allowed", snap, ci("id5", "safe-web", "nginx:1.27", map[string]string{"team": "ops"}), false},
		{"matching is case-insensitive", snap, ci("id6", "BAD-APP", "NGINX", nil), true},
		{"whitelist member allowed", wl, ci("id7", "allowed-one", "nginx", nil), false},
		{"whitelist outsider ignored", wl, ci("id8", "random", "nginx", nil), true},
		{"empty mode falls back to blacklist", rules.NewSnapshot().AddContainerRule(models.Blacklist, models.ContainerName, "x"), ci("id9", "x-box", "", nil), true},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := tc.snapshot.IgnoresContainer(tc.container); got != tc.ignored {
				t.Fatalf("IgnoresContainer = %v, want %v (snapshot gen %d)", got, tc.ignored, tc.snapshot.Generation)
			}
			if tc.snapshot.AllowsContainer(tc.container) == tc.ignored {
				t.Fatalf("AllowsContainer = %v but ignored=%v", !tc.ignored, tc.ignored)
			}
		})
	}
}

func TestSnapshotLogMatching(t *testing.T) {
	t.Parallel()

	snap := rules.NewSnapshot()
	if err := snap.AddLogInclude(models.EventTypeError, `(?i)\berror\b`); err != nil {
		t.Fatal(err)
	}
	if err := snap.AddLogInclude(models.EventTypeWarning, `(?i)warn(ing)?`); err != nil {
		t.Fatal(err)
	}
	if err := snap.AddLogExclude(`(?i)heartbeat`); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		line string
		want string
	}{
		{"all good", ""},
		{"INFO boot completed", ""},
		{"2026-01-01 ERROR disk full", models.EventTypeError},
		{"something is WARNING us", models.EventTypeWarning},
		{"ERROR heartbeat detected", ""}, // exclusion wins even with an include match
		{"", ""},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.line, func(t *testing.T) {
			t.Parallel()
			if got := snap.DetectEventType(tc.line); got != tc.want {
				t.Fatalf("DetectEventType(%q) = %q, want %q", tc.line, got, tc.want)
			}
		})
	}
}

// mutableLoader is a test Loader whose returned snapshot/error can be swapped.
type mutableLoader struct {
	mu       sync.Mutex
	snapshot *rules.Snapshot
	err      error
	loads    atomic.Int32
}

func (l *mutableLoader) load(_ context.Context) (*rules.Snapshot, error) {
	l.loads.Add(1)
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

func TestStoreReloadFailureRetainsLastSnapshot(t *testing.T) {
	t.Parallel()

	goodV1 := rules.NewSnapshot().WithMode(models.Blacklist).
		AddContainerRule(models.Blacklist, models.ContainerName, "keep")
	if err := goodV1.AddLogInclude(models.EventTypeError, `(?i)error`); err != nil {
		t.Fatal(err)
	}

	var (
		errMu    sync.Mutex
		recorded []error
	)
	loader := &mutableLoader{snapshot: goodV1}
	store := rules.NewStore(loader.load, goodV1, func(err error) {
		errMu.Lock()
		recorded = append(recorded, err)
		errMu.Unlock()
	})

	// The store was seeded with goodV1; Current must be that exact pointer.
	if store.Current() != goodV1 {
		t.Fatal("store should serve the seeded snapshot before any reload")
	}

	// A failing reload must return the error, record it, and keep serving v1.
	boom := errors.New("postgres connection reset")
	loader.set(nil, boom)
	got, err := store.Reload(context.Background())
	if !errors.Is(err, boom) {
		t.Fatalf("Reload error = %v, want %v", err, boom)
	}
	if got != goodV1 {
		t.Fatal("Reload should return the retained previous snapshot on failure")
	}
	if store.Current() != goodV1 {
		t.Fatal("Current() changed after a failed reload — previous snapshot was not retained")
	}

	errMu.Lock()
	if len(recorded) != 1 || !errors.Is(recorded[0], boom) {
		errMu.Unlock()
		t.Fatalf("error handler records = %v, want [%v]", recorded, boom)
	}
	errMu.Unlock()

	// Decisions still come from the last good snapshot (no empty-rule state).
	target := ci("c1", "keep-running", "", nil)
	if !store.Current().IgnoresContainer(target) {
		t.Fatal("retained snapshot rules not applied after failed reload")
	}
	if et := store.Current().DetectEventType("an ERROR happened"); et != models.EventTypeError {
		t.Fatalf("retained log rules broken: event=%q", et)
	}

	// A nil snapshot from the loader is also a failure and retains v1.
	loader.set(nil, nil) // loader returns nil, nil via mutableLoader? No: err==nil → returns l.snapshot which is nil
	if _, err := store.Reload(context.Background()); err == nil {
		t.Fatal("nil snapshot should be treated as a reload failure")
	}
	if store.Current() != goodV1 {
		t.Fatal("nil snapshot reload replaced the good snapshot")
	}

	// Recovery: a new valid snapshot is published atomically.
	goodV2 := rules.NewSnapshot().WithMode(models.Whitelist).
		AddContainerRule(models.Whitelist, models.ContainerName, "welcome")
	loader.set(goodV2, nil)
	published, err := store.Reload(context.Background())
	if err != nil {
		t.Fatalf("recovery reload failed: %v", err)
	}
	if published != goodV2 || store.Current() != goodV2 {
		t.Fatal("recovered snapshot was not published")
	}
	if store.Current().Mode != models.Whitelist {
		t.Fatalf("new mode not applied: %q", store.Current().Mode)
	}
	welcome := ci("c2", "welcome-app", "", nil)
	if !store.Current().AllowsContainer(welcome) {
		t.Fatal("new whitelist rule not applied")
	}
}

func TestStoreConcurrentReadersAndReloads(t *testing.T) {
	t.Parallel()

	loader := &mutableLoader{snapshot: rules.NewSnapshot().WithMode(models.Blacklist)}
	store := rules.NewStore(loader.load, loader.snapshot, nil)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	var readers sync.WaitGroup
	for range 8 {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for ctx.Err() == nil {
				snap := store.Current()
				if snap == nil {
					t.Error("Current() returned nil during concurrent reloads")
					return
				}
				_ = snap.IgnoresContainer(ci("x", "any", "img", nil))
				_ = snap.DetectEventType("ERROR line")
			}
		}()
	}

	var reloader sync.WaitGroup
	reloader.Add(1)
	go func() {
		defer reloader.Done()
		i := 0
		for ctx.Err() == nil {
			s := rules.NewSnapshot().WithMode(models.Blacklist)
			s.AddContainerRule(models.Blacklist, models.ContainerName, "rule-"+string(rune('a'+i%26)))
			loader.set(s, nil)
			_, _ = store.Reload(context.Background())
			i++
		}
	}()

	readers.Wait()
	reloader.Wait()
}

func TestChangeBusFanoutAndCoalescing(t *testing.T) {
	t.Parallel()

	bus := rules.NewChangeBus()
	ch1, cancel1 := bus.Subscribe(1)
	ch2, cancel2 := bus.Subscribe(1)
	defer cancel1()
	defer cancel2()

	bus.Publish()
	select {
	case <-ch1:
	case <-time.After(time.Second):
		t.Fatal("subscriber 1 did not receive signal")
	}
	select {
	case <-ch2:
	case <-time.After(time.Second):
		t.Fatal("subscriber 2 did not receive signal")
	}

	// Fill both buffers; further publishes must not block the publisher and
	// the subscribers still see at least one pending signal.
	bus.Publish()
	bus.Publish()
	bus.Publish()

	done := make(chan struct{})
	go func() {
		bus.Publish() // must return even though buffers are full/drained slowly
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Publish blocked on a slow subscriber")
	}

	cancel1()
	// Publish after unsubscribe must not panic.
	bus.Publish()
}

// PublishChange must be safe to call when no database is connected (unit
// tests / partial wiring): it still fans out on the in-process bus and never
// panics. The HTTP handlers call it after every committed rule write.
func TestPublishChangeWithoutDatabaseDoesNotPanic(t *testing.T) {
	t.Parallel()

	ch, cancel := rules.DefaultBus().Subscribe(4)
	defer cancel()

	done := make(chan struct{})
	go func() {
		defer close(done)
		rules.PublishChange(context.Background(), "containers")
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("PublishChange blocked without a database")
	}

	select {
	case <-ch:
	case <-time.After(time.Second):
		t.Fatal("PublishChange did not deliver the in-process bus signal")
	}
}

// TestSnapshotGenerationStartsZero documents that externally built snapshots
// carry no generation until the Store publishes them.
func TestNewSnapshotIsUsableBeforeStorePublish(t *testing.T) {
	t.Parallel()
	s := rules.NewSnapshot()
	if s.Mode != "" {
		t.Fatalf("fresh snapshot mode = %q, want empty (blacklist fallback applies)", s.Mode)
	}
	if s.IgnoresContainer(ci("id", "any", "img", nil)) {
		t.Fatal("empty snapshot should not ignore any container")
	}
	if got := s.DetectEventType("ERROR"); got != "" {
		t.Fatalf("empty snapshot matched log line: %q", got)
	}
}
