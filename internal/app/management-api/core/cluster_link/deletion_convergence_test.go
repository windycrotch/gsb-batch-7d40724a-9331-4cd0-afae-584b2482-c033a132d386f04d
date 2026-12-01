package cluster_link

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/canonical/lxd/shared/api"
	"github.com/canonical/microcloud-cluster-manager/internal/pkg/api/models/v1"
	"github.com/canonical/microcloud-cluster-manager/internal/pkg/database/store"
)

// cleanupStubBackend is a scriptable CleanupBackend that records every peer operation and can block on
// gates to reproduce concurrent deletion and cancellation timing deterministically.
type cleanupStubBackend struct {
	mu sync.Mutex

	sourceLinks map[string]api.ClusterLink

	reverseCleanups   atomic.Int32
	identityCleanups  atomic.Int32
	sourceLinkGets    atomic.Int32
	sourceLinkDeletes atomic.Int32

	// Hooks/gates. When non-nil the hook is invoked (and may block) inside the corresponding call.
	onReverseCleanup  func(ctx context.Context) error
	onIdentityCleanup func(ctx context.Context) error
	onSourceGet       func(ctx context.Context) error
	onSourceDelete    func(ctx context.Context) error

	// Scripted errors (StatusError via helper).
	reverseErr   error
	identityErr  error
	sourceGetErr error
	sourceDelErr error
}

func newCleanupStubBackend(links ...api.ClusterLink) *cleanupStubBackend {
	b := &cleanupStubBackend{sourceLinks: make(map[string]api.ClusterLink)}
	for _, link := range links {
		b.sourceLinks[link.Name] = link
	}

	return b
}

func (b *cleanupStubBackend) GetClusterLink(ctx context.Context, source store.RemoteClusterWithDetail, linkName string) (api.ClusterLink, error) {
	b.sourceLinkGets.Add(1)
	if b.onSourceGet != nil {
		if err := b.onSourceGet(ctx); err != nil {
			return api.ClusterLink{}, err
		}
	}
	if b.sourceGetErr != nil {
		return api.ClusterLink{}, b.sourceGetErr
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	link, ok := b.sourceLinks[linkName]
	if !ok {
		return api.ClusterLink{}, api.StatusErrorf(http.StatusNotFound, "cluster link %q not found", linkName)
	}

	return link, nil
}

func (b *cleanupStubBackend) DeleteClusterLink(ctx context.Context, source store.RemoteClusterWithDetail, linkName string) error {
	b.sourceLinkDeletes.Add(1)
	if b.onSourceDelete != nil {
		if err := b.onSourceDelete(ctx); err != nil {
			return err
		}
	}
	if b.sourceDelErr != nil {
		return b.sourceDelErr
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.sourceLinks[linkName]; !ok {
		return api.StatusErrorf(http.StatusNotFound, "cluster link %q not found", linkName)
	}
	delete(b.sourceLinks, linkName)
	return nil
}

func (b *cleanupStubBackend) CleanupReverseLink(ctx context.Context, source, target store.RemoteClusterWithDetail) error {
	b.reverseCleanups.Add(1)
	if b.onReverseCleanup != nil {
		if err := b.onReverseCleanup(ctx); err != nil {
			return err
		}
	}
	return b.reverseErr
}

func (b *cleanupStubBackend) CleanupLinkIdentity(ctx context.Context, source, target store.RemoteClusterWithDetail) error {
	b.identityCleanups.Add(1)
	if b.onIdentityCleanup != nil {
		if err := b.onIdentityCleanup(ctx); err != nil {
			return err
		}
	}
	return b.identityErr
}

func (b *cleanupStubBackend) linkNames() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	names := make([]string, 0, len(b.sourceLinks))
	for name := range b.sourceLinks {
		names = append(names, name)
	}
	return names
}

func stubClusters() []store.RemoteClusterWithDetail {
	return []store.RemoteClusterWithDetail{
		{Name: "alpha", ClusterUUID: "source-uuid", TunnelManagerMemberURL: "https://alpha.example/connector"},
		{Name: "beta", ClusterUUID: "target-uuid", TunnelManagerMemberURL: "https://beta.example/connector"},
	}
}

func bidirectionalLink() api.ClusterLink {
	return api.ClusterLink{
		Name: "alpha-beta",
		Type: api.ClusterLinkTypeBidirectional,
		Config: map[string]string{
			"volatile.uuid": "target-uuid",
		},
	}
}

func unidirectionalLink() api.ClusterLink {
	return api.ClusterLink{
		Name: "alpha-beta-uni",
		Type: api.ClusterLinkTypeUnidirectional,
		Config: map[string]string{
			"volatile.uuid": "target-uuid",
		},
	}
}

// waitForCondition polls a condition with a short deadline; used instead of fixed sleeps.
func waitForCondition(t *testing.T, timeout time.Duration, condition func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !condition() {
		t.Fatalf("timed out waiting for condition: %s", msg)
	}
}

func TestDeletionManager_BidirectionalHappyPath(t *testing.T) {
	manager := NewDeletionManager()
	backend := newCleanupStubBackend(bidirectionalLink())

	err := manager.Delete(context.Background(), DeleteInput{
		SourceName: "alpha",
		LinkName:   "alpha-beta",
		Clusters:   stubClusters(),
		Backend:    backend,
	})
	if err != nil {
		t.Fatalf("expected successful deletion, got %v", err)
	}

	if got := backend.reverseCleanups.Load(); got != 1 {
		t.Errorf("expected exactly 1 reverse-link cleanup, got %d", got)
	}
	if got := backend.identityCleanups.Load(); got != 0 {
		t.Errorf("bidirectional deletion must not clean a TLS identity, got %d identity cleanups", got)
	}
	if got := backend.sourceLinkDeletes.Load(); got != 1 {
		t.Errorf("expected exactly 1 source link delete, got %d", got)
	}
	if len(backend.linkNames()) != 0 {
		t.Errorf("source link should be removed, remaining: %v", backend.linkNames())
	}
	if manager.IsActive(DeletionKey("alpha", "alpha-beta")) {
		t.Error("operation should no longer be active after success")
	}
	if stage, ok := manager.Stage(DeletionKey("alpha", "alpha-beta")); !ok || stage != DeletionStageCompleted {
		t.Errorf("expected completed stage, got stage=%q ok=%v", stage, ok)
	}
}

func TestDeletionManager_UnidirectionalCleansIdentity(t *testing.T) {
	manager := NewDeletionManager()
	backend := newCleanupStubBackend(unidirectionalLink())

	err := manager.Delete(context.Background(), DeleteInput{
		SourceName: "alpha",
		LinkName:   "alpha-beta-uni",
		Clusters:   stubClusters(),
		Backend:    backend,
	})
	if err != nil {
		t.Fatalf("expected successful unidirectional deletion, got %v", err)
	}

	if got := backend.identityCleanups.Load(); got != 1 {
		t.Errorf("expected exactly 1 identity cleanup, got %d", got)
	}
	if got := backend.reverseCleanups.Load(); got != 0 {
		t.Errorf("unidirectional deletion must not delete a reverse link, got %d reverse cleanups", got)
	}
	if got := backend.sourceLinkDeletes.Load(); got != 1 {
		t.Errorf("expected exactly 1 source link delete, got %d", got)
	}
	if len(backend.linkNames()) != 0 {
		t.Errorf("source link should be removed, remaining: %v", backend.linkNames())
	}
}

func TestDeletionManager_PeerFailureKeepsSourceAndAllowsRetry(t *testing.T) {
	manager := NewDeletionManager()
	backend := newCleanupStubBackend(bidirectionalLink())
	backend.reverseErr = api.StatusErrorf(http.StatusInternalServerError, "target connector down")

	key := DeletionKey("alpha", "alpha-beta")
	err := manager.Delete(context.Background(), DeleteInput{
		SourceName: "alpha", LinkName: "alpha-beta", Clusters: stubClusters(), Backend: backend,
	})
	if !api.StatusErrorCheck(err, http.StatusInternalServerError) {
		t.Fatalf("expected a 500-style peer error, got %v", err)
	}

	// The source link must still exist and the operation must not stay active.
	if len(backend.linkNames()) != 1 {
		t.Fatalf("source link must remain after peer failure, remaining: %v", backend.linkNames())
	}
	if manager.IsActive(key) {
		t.Error("failed operation should not remain active")
	}
	if stage, _ := manager.Stage(key); stage != DeletionStageSourceLoaded {
		t.Errorf("expected stage to remain source_loaded after target failure, got %q", stage)
	}

	// The list filter must present the link again after the failed attempt.
	resolved := ResolveLinks("alpha", []api.ClusterLink{bidirectionalLink()}, NewTargetIndex(stubClusters()))
	visible := FilterActiveDeletions(resolved, manager)
	if len(visible) != 1 {
		t.Fatalf("expected the link to be visible after failure, got %d entries", len(visible))
	}

	// Retry with a healthy peer: it must converge and remove both sides.
	backend.reverseErr = nil
	err = manager.Delete(context.Background(), DeleteInput{
		SourceName: "alpha", LinkName: "alpha-beta", Clusters: stubClusters(), Backend: backend,
	})
	if err != nil {
		t.Fatalf("retry should succeed after peer recovered, got %v", err)
	}
	if got := backend.reverseCleanups.Load(); got != 2 {
		t.Errorf("expected one cleanup per attempt (2 total), got %d", got)
	}
	if len(backend.linkNames()) != 0 {
		t.Errorf("source link should be removed after retry, remaining: %v", backend.linkNames())
	}
}

func TestDeletionManager_Peer404IsCompletion(t *testing.T) {
	manager := NewDeletionManager()
	backend := newCleanupStubBackend(bidirectionalLink())
	// The adapter normalizes a 404 on the target delete to nil; simulate the already-gone counterpart.
	backend.reverseErr = nil

	// A source GET 404 means a previous run already removed the source link: idempotent success with no
	// target cleanup at all.
	missingSource := newCleanupStubBackend()
	missingSource.sourceGetErr = api.StatusErrorf(http.StatusNotFound, "source link gone")
	err := manager.Delete(context.Background(), DeleteInput{
		SourceName: "alpha", LinkName: "gone", Clusters: stubClusters(), Backend: missingSource,
	})
	if err != nil {
		t.Fatalf("source 404 must be idempotent success, got %v", err)
	}
	if got := missingSource.reverseCleanups.Load(); got != 0 {
		t.Errorf("source 404 must not trigger target cleanup, got %d", got)
	}

	// A source DELETE 404 after successful target cleanup is also convergence.
	backend.sourceDelErr = api.StatusErrorf(http.StatusNotFound, "source link already deleted")
	err = manager.Delete(context.Background(), DeleteInput{
		SourceName: "alpha", LinkName: "alpha-beta", Clusters: stubClusters(), Backend: backend,
	})
	if err != nil {
		t.Fatalf("source delete 404 must be treated as success, got %v", err)
	}
}

func TestDeletionManager_ConcurrentDeletesCoalesce(t *testing.T) {
	manager := NewDeletionManager()
	backend := newCleanupStubBackend(bidirectionalLink())

	cleanupStarted := make(chan struct{}, 1)
	releaseCleanup := make(chan struct{})
	backend.onReverseCleanup = func(ctx context.Context) error {
		select {
		case cleanupStarted <- struct{}{}:
		default:
		}
		select {
		case <-releaseCleanup:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	const callers = 2
	errs := make([]error, callers)
	var wg sync.WaitGroup
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs[i] = manager.Delete(context.Background(), DeleteInput{
				SourceName: "alpha", LinkName: "alpha-beta", Clusters: stubClusters(), Backend: backend,
			})
		}(i)
	}

	select {
	case <-cleanupStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("leader never entered target cleanup")
	}

	key := DeletionKey("alpha", "alpha-beta")
	waitForCondition(t, time.Second, func() bool { return manager.IsActive(key) }, "operation active while cleanup blocked")

	// While the cleanup is blocked the list must hide the link.
	resolved := ResolveLinks("alpha", []api.ClusterLink{bidirectionalLink(), {Name: "other-link", Type: api.ClusterLinkTypeBidirectional, Config: map[string]string{"volatile.uuid": "target-uuid"}}}, NewTargetIndex(stubClusters()))
	filtered := FilterActiveDeletions(resolved, manager)
	if len(filtered) != 1 || filtered[0].Link.Name != "other-link" {
		t.Fatalf("list during cleanup must omit only the deleting link, got %+v", filtered)
	}

	close(releaseCleanup)
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Errorf("concurrent caller %d got error: %v", i, err)
		}
	}
	if got := backend.reverseCleanups.Load(); got != 1 {
		t.Fatalf("expected exactly one target cleanup for concurrent deletes, got %d", got)
	}
	if got := backend.sourceLinkDeletes.Load(); got != 1 {
		t.Fatalf("expected exactly one source delete, got %d", got)
	}
	if len(backend.linkNames()) != 0 {
		t.Fatalf("source link should be gone, remaining: %v", backend.linkNames())
	}

	// A later duplicate within the retention window gets idempotent success with no new cleanup.
	before := backend.reverseCleanups.Load()
	err := manager.Delete(context.Background(), DeleteInput{
		SourceName: "alpha", LinkName: "alpha-beta", Clusters: stubClusters(), Backend: backend,
	})
	if err != nil {
		t.Fatalf("duplicate delete should be idempotent success, got %v", err)
	}
	if got := backend.reverseCleanups.Load(); got != before {
		t.Errorf("terminal success record must short-circuit duplicate cleanup, calls %d -> %d", before, got)
	}
}

func TestDeletionManager_CancelThenRetryContinues(t *testing.T) {
	manager := NewDeletionManager()
	backend := newCleanupStubBackend(bidirectionalLink())

	sourceDeleteStarted := make(chan struct{}, 1)
	releaseSourceDelete := make(chan struct{})
	backend.onSourceDelete = func(ctx context.Context) error {
		select {
		case sourceDeleteStarted <- struct{}{}:
		default:
		}
		select {
		case <-releaseSourceDelete:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	key := DeletionKey("alpha", "alpha-beta")

	// First request: cancelled after the target cleanup completed and the source delete is in flight.
	firstCtx, cancelFirst := context.WithCancel(context.Background())
	firstErr := make(chan error, 1)
	go func() {
		firstErr <- manager.Delete(firstCtx, DeleteInput{
			SourceName: "alpha", LinkName: "alpha-beta", Clusters: stubClusters(), Backend: backend,
		})
	}()

	select {
	case <-sourceDeleteStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("source delete never started")
	}
	if got := backend.reverseCleanups.Load(); got != 1 {
		t.Fatalf("expected target cleanup to have run once, got %d", got)
	}

	cancelFirst()
	select {
	case err := <-firstErr:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled first request should return context.Canceled, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("first request did not return after cancellation")
	}

	// The manager-owned operation must still be running and claimable by a retry.
	waitForCondition(t, time.Second, func() bool { return manager.IsActive(key) }, "operation stays active after request cancellation")

	// Retry the same deletion: it must coalesce onto the running operation instead of starting a new run.
	retryErr := make(chan error, 1)
	go func() {
		retryErr <- manager.Delete(context.Background(), DeleteInput{
			SourceName: "alpha", LinkName: "alpha-beta", Clusters: stubClusters(), Backend: backend,
		})
	}()

	// Give the retry a moment to attach to the operation.
	time.Sleep(50 * time.Millisecond)
	if got := backend.reverseCleanups.Load(); got != 1 {
		t.Fatalf("retry must not repeat the target cleanup, got %d calls", got)
	}

	// Let the in-flight source delete finish.
	close(releaseSourceDelete)

	select {
	case err := <-retryErr:
		if err != nil {
			t.Fatalf("retry should converge successfully, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("retry did not complete after releasing source delete")
	}

	waitForCondition(t, time.Second, func() bool { return !manager.IsActive(key) }, "operation completes after retry")
	if got := backend.reverseCleanups.Load(); got != 1 {
		t.Errorf("target cleanup must run exactly once across cancel and retry, got %d", got)
	}
	if got := backend.sourceLinkDeletes.Load(); got != 1 {
		t.Errorf("source delete must run exactly once, got %d", got)
	}
	if len(backend.linkNames()) != 0 {
		t.Errorf("source link should be removed, remaining: %v", backend.linkNames())
	}
}

func TestDeletionManager_CancelDuringPeerCleanupStillConverges(t *testing.T) {
	manager := NewDeletionManager()
	backend := newCleanupStubBackend(bidirectionalLink())

	peerStarted := make(chan struct{}, 1)
	releasePeer := make(chan struct{})
	backend.onReverseCleanup = func(ctx context.Context) error {
		select {
		case peerStarted <- struct{}{}:
		default:
		}
		select {
		case <-releasePeer:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	firstCtx, cancelFirst := context.WithCancel(context.Background())
	firstDone := make(chan error, 1)
	go func() {
		firstDone <- manager.Delete(firstCtx, DeleteInput{
			SourceName: "alpha", LinkName: "alpha-beta", Clusters: stubClusters(), Backend: backend,
		})
	}()

	<-peerStarted
	cancelFirst()
	select {
	case err := <-firstDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("first request did not return")
	}

	// Retry attaches to the still-running detached operation; release the peer call and let it converge.
	retryDone := make(chan error, 1)
	go func() {
		retryDone <- manager.Delete(context.Background(), DeleteInput{
			SourceName: "alpha", LinkName: "alpha-beta", Clusters: stubClusters(), Backend: backend,
		})
	}()

	close(releasePeer)
	select {
	case err := <-retryDone:
		if err != nil {
			t.Fatalf("retry should converge, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("retry did not complete")
	}

	if got := backend.reverseCleanups.Load(); got != 1 {
		t.Errorf("peer cleanup must run exactly once, got %d", got)
	}
	if len(backend.linkNames()) != 0 {
		t.Errorf("source link should be removed, remaining: %v", backend.linkNames())
	}
}

func TestDeletionManager_PreconditionsAndKeys(t *testing.T) {
	t.Run("unknown source cluster is 404", func(t *testing.T) {
		manager := NewDeletionManager()
		backend := newCleanupStubBackend(bidirectionalLink())
		err := manager.Delete(context.Background(), DeleteInput{
			SourceName: "ghost", LinkName: "alpha-beta", Clusters: stubClusters(), Backend: backend,
		})
		if !api.StatusErrorCheck(err, http.StatusNotFound) {
			t.Fatalf("expected 404, got %v", err)
		}
	})

	t.Run("in-use link is 409 and no cleanup runs", func(t *testing.T) {
		link := bidirectionalLink()
		link.UsedBy = []string{"/1.0/instances/foo"}
		manager := NewDeletionManager()
		backend := newCleanupStubBackend(link)
		err := manager.Delete(context.Background(), DeleteInput{
			SourceName: "alpha", LinkName: "alpha-beta", Clusters: stubClusters(), Backend: backend,
		})
		if !api.StatusErrorCheck(err, http.StatusConflict) {
			t.Fatalf("expected 409, got %v", err)
		}
		if got := backend.reverseCleanups.Load(); got != 0 {
			t.Errorf("in-use link must not trigger target cleanup, got %d", got)
		}
		if len(backend.linkNames()) != 1 {
			t.Error("in-use source link must remain")
		}
	})

	t.Run("unsupported type is 400", func(t *testing.T) {
		link := api.ClusterLink{Name: "public-link", Type: api.ClusterLinkTypePublic, Config: map[string]string{"volatile.addresses": "10.0.0.1:8443"}}
		manager := NewDeletionManager()
		backend := newCleanupStubBackend(link)
		err := manager.Delete(context.Background(), DeleteInput{
			SourceName: "alpha", LinkName: "public-link", Clusters: stubClusters(), Backend: backend,
		})
		if !api.StatusErrorCheck(err, http.StatusBadRequest) {
			t.Fatalf("expected 400, got %v", err)
		}
	})

	t.Run("unresolvable target is 409", func(t *testing.T) {
		link := api.ClusterLink{Name: "orphan", Type: api.ClusterLinkTypeBidirectional, Config: map[string]string{}}
		manager := NewDeletionManager()
		backend := newCleanupStubBackend(link)
		err := manager.Delete(context.Background(), DeleteInput{
			SourceName: "alpha", LinkName: "orphan", Clusters: stubClusters(), Backend: backend,
		})
		if !api.StatusErrorCheck(err, http.StatusConflict) {
			t.Fatalf("expected 409 for unresolvable target, got %v", err)
		}
		if got := backend.reverseCleanups.Load(); got != 0 {
			t.Errorf("unresolvable target must not call peer cleanup, got %d", got)
		}
	})

	t.Run("nil backend is rejected", func(t *testing.T) {
		manager := NewDeletionManager()
		if err := manager.Delete(context.Background(), DeleteInput{SourceName: "alpha", LinkName: "x"}); err == nil {
			t.Fatal("expected error for nil backend")
		}
	})
}

func TestDeletionManager_RetentionEvictionRunsIdempotentRecheck(t *testing.T) {
	clock := time.Now()
	manager := NewDeletionManager()
	manager.retention = time.Minute
	manager.now = func() time.Time { return clock }

	backend := newCleanupStubBackend(bidirectionalLink())
	key := DeletionKey("alpha", "alpha-beta")

	if err := manager.Delete(context.Background(), DeleteInput{
		SourceName: "alpha", LinkName: "alpha-beta", Clusters: stubClusters(), Backend: backend,
	}); err != nil {
		t.Fatalf("first delete failed: %v", err)
	}
	if _, ok := manager.Stage(key); !ok {
		t.Fatal("expected terminal record to exist")
	}

	// Advance past retention and issue another delete. The record is swept; the fresh run loads the source
	// link and observes 404 (already deleted by the stub), converging without another peer cleanup.
	clock = clock.Add(2 * time.Minute)
	getsBefore := backend.sourceLinkGets.Load()
	cleanupsBefore := backend.reverseCleanups.Load()
	if err := manager.Delete(context.Background(), DeleteInput{
		SourceName: "alpha", LinkName: "alpha-beta", Clusters: stubClusters(), Backend: backend,
	}); err != nil {
		t.Fatalf("post-eviction delete should be idempotent success, got %v", err)
	}
	if got := backend.sourceLinkGets.Load(); got <= getsBefore {
		t.Error("expected a source link re-check after eviction")
	}
	if got := backend.reverseCleanups.Load(); got != cleanupsBefore {
		t.Errorf("already-cleaned peer must not be called again, %d -> %d", cleanupsBefore, got)
	}
}

func TestFilterActiveDeletions_UnchangedShape(t *testing.T) {
	manager := NewDeletionManager()
	links := []models.ResolvedClusterLink{
		{Link: bidirectionalLink(), SourceCluster: "alpha", TargetCluster: ptrString("beta")},
		{Link: unidirectionalLink(), SourceCluster: "alpha", TargetCluster: ptrString("beta")},
	}

	// No active operations: all entries pass through with their fields intact.
	filtered := FilterActiveDeletions(links, manager)
	if len(filtered) != 2 || filtered[0].TargetCluster == nil || *filtered[0].TargetCluster != "beta" {
		t.Fatalf("filter must preserve entries and structure when idle: %+v", filtered)
	}

	if FilterActiveDeletions(links, nil) == nil {
		t.Error("nil manager should return the input slice")
	}
}

func ptrString(s string) *string { return &s }
