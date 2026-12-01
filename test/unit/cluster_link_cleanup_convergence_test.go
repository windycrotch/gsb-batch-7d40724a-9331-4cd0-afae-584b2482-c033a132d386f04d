package main

import (
	"context"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/canonical/lxd/shared/api"
	clConv "github.com/canonical/microcloud-cluster-manager/internal/app/management-api/core/cluster_link"
	"github.com/canonical/microcloud-cluster-manager/internal/pkg/database/store"
)

// clConvBackend is the local cluster/tunnel stub used by the test/unit acceptance reproduction for the
// cleanupTarget deletion convergence contract. It stands in for the two managed clusters behind their
// tunnels and counts the peer operations the coordinator is allowed to issue.
type clConvBackend struct {
	mu            sync.Mutex
	sourceLinks   map[string]api.ClusterLink
	reverseCalls  atomic.Int32
	identityCalls atomic.Int32
	sourceDeletes atomic.Int32

	blockReverse chan struct{}
	releaseRev   chan struct{}
	blockSource  chan struct{}
	releaseSrc   chan struct{}
	revStatus    int
	srcStatus    int
}

func clConvNewBackend(links ...api.ClusterLink) *clConvBackend {
	b := &clConvBackend{sourceLinks: make(map[string]api.ClusterLink)}
	for _, link := range links {
		b.sourceLinks[link.Name] = link
	}
	return b
}

func (b *clConvBackend) GetClusterLink(_ context.Context, _ store.RemoteClusterWithDetail, name string) (api.ClusterLink, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	link, ok := b.sourceLinks[name]
	if !ok {
		return api.ClusterLink{}, api.StatusErrorf(http.StatusNotFound, "link %q not found", name)
	}
	return link, nil
}

func (b *clConvBackend) DeleteClusterLink(_ context.Context, _ store.RemoteClusterWithDetail, name string) error {
	b.sourceDeletes.Add(1)
	if b.blockSource != nil {
		close(b.blockSource)
		<-b.releaseSrc
	}
	if b.srcStatus != 0 {
		return api.StatusErrorf(b.srcStatus, "injected source delete failure")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.sourceLinks, name)
	return nil
}

func (b *clConvBackend) CleanupReverseLink(_ context.Context, _, _ store.RemoteClusterWithDetail) error {
	b.reverseCalls.Add(1)
	if b.blockReverse != nil {
		close(b.blockReverse)
		<-b.releaseRev
	}
	if b.revStatus != 0 {
		return api.StatusErrorf(b.revStatus, "injected target reverse delete failure")
	}
	return nil
}

func (b *clConvBackend) CleanupLinkIdentity(_ context.Context, _, _ store.RemoteClusterWithDetail) error {
	b.identityCalls.Add(1)
	return nil
}

func (b *clConvBackend) remaining() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	names := make([]string, 0, len(b.sourceLinks))
	for name := range b.sourceLinks {
		names = append(names, name)
	}
	return names
}

func clConvClusters() []store.RemoteClusterWithDetail {
	return []store.RemoteClusterWithDetail{
		{Name: "alpha", ClusterUUID: "source-uuid"},
		{Name: "beta", ClusterUUID: "target-uuid"},
	}
}

func clConvBidirectional() api.ClusterLink {
	return api.ClusterLink{Name: "ab", Type: api.ClusterLinkTypeBidirectional, Config: map[string]string{"volatile.uuid": "target-uuid"}}
}

func clConvUnidirectional() api.ClusterLink {
	return api.ClusterLink{Name: "ab-uni", Type: api.ClusterLinkTypeUnidirectional, Config: map[string]string{"volatile.uuid": "target-uuid"}}
}

func clConvWait(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out: %s", msg)
}

// TestClusterLinkCleanupConvergenceAcceptance reproduces the A1-A7 contract with locally constructed
// clusters and tunnel stubs through the same coordinator the management /1.0/cluster-links DELETE and
// list handlers use: both link types, concurrent deletion, peer failure and retry, and cancel-then-retry.
func TestClusterLinkCleanupConvergenceAcceptance(t *testing.T) {
	t.Run("bidirectional removes both sides once", func(t *testing.T) {
		manager := clConv.NewDeletionManager()
		backend := clConvNewBackend(clConvBidirectional())
		err := manager.Delete(context.Background(), clConv.DeleteInput{
			SourceName: "alpha", LinkName: "ab", Clusters: clConvClusters(), Backend: backend,
		})
		if err != nil {
			t.Fatalf("delete: %v", err)
		}
		if backend.reverseCalls.Load() != 1 || backend.identityCalls.Load() != 0 || backend.sourceDeletes.Load() != 1 {
			t.Fatalf("unexpected calls reverse=%d identity=%d sourceDelete=%d", backend.reverseCalls.Load(), backend.identityCalls.Load(), backend.sourceDeletes.Load())
		}
		if len(backend.remaining()) != 0 {
			t.Fatalf("source link remains: %v", backend.remaining())
		}
	})

	t.Run("unidirectional cleans identity not reverse link", func(t *testing.T) {
		manager := clConv.NewDeletionManager()
		backend := clConvNewBackend(clConvUnidirectional())
		err := manager.Delete(context.Background(), clConv.DeleteInput{
			SourceName: "alpha", LinkName: "ab-uni", Clusters: clConvClusters(), Backend: backend,
		})
		if err != nil {
			t.Fatalf("delete: %v", err)
		}
		if backend.identityCalls.Load() != 1 || backend.reverseCalls.Load() != 0 {
			t.Fatalf("expected one identity cleanup and no reverse cleanup, got identity=%d reverse=%d", backend.identityCalls.Load(), backend.reverseCalls.Load())
		}
	})

	t.Run("peer failure keeps source visible and retry converges", func(t *testing.T) {
		manager := clConv.NewDeletionManager()
		backend := clConvNewBackend(clConvBidirectional())
		backend.revStatus = http.StatusInternalServerError

		err := manager.Delete(context.Background(), clConv.DeleteInput{
			SourceName: "alpha", LinkName: "ab", Clusters: clConvClusters(), Backend: backend,
		})
		if !api.StatusErrorCheck(err, http.StatusInternalServerError) {
			t.Fatalf("expected 500, got %v", err)
		}
		if len(backend.remaining()) != 1 {
			t.Fatalf("source link must remain after peer failure: %v", backend.remaining())
		}

		// The list projection must expose the link again once the failed run is terminal.
		resolved := clConv.ResolveLinks("alpha", []api.ClusterLink{clConvBidirectional()}, clConv.NewTargetIndex(clConvClusters()))
		if visible := clConv.FilterActiveDeletions(resolved, manager); len(visible) != 1 {
			t.Fatalf("failed deletion must not hide the link from the list, got %d", len(visible))
		}

		// Retry after the peer recovers (the production adapter also normalizes a peer 404 to done).
		backend.revStatus = 0
		err = manager.Delete(context.Background(), clConv.DeleteInput{
			SourceName: "alpha", LinkName: "ab", Clusters: clConvClusters(), Backend: backend,
		})
		if err != nil {
			t.Fatalf("retry: %v", err)
		}
		if len(backend.remaining()) != 0 {
			t.Fatalf("source link should be gone after retry: %v", backend.remaining())
		}
	})

	t.Run("concurrent deletes issue one peer cleanup and list hides in progress", func(t *testing.T) {
		manager := clConv.NewDeletionManager()
		backend := clConvNewBackend(clConvBidirectional())
		backend.blockReverse = make(chan struct{})
		backend.releaseRev = make(chan struct{})

		var wg sync.WaitGroup
		errs := make([]error, 2)
		for i := 0; i < 2; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				errs[i] = manager.Delete(context.Background(), clConv.DeleteInput{
					SourceName: "alpha", LinkName: "ab", Clusters: clConvClusters(), Backend: backend,
				})
			}(i)
		}

		<-backend.blockReverse
		key := clConv.DeletionKey("alpha", "ab")
		clConvWait(t, time.Second, func() bool { return manager.IsActive(key) }, "active deletion")

		resolved := clConv.ResolveLinks("alpha", []api.ClusterLink{
			clConvBidirectional(),
			{Name: "healthy", Type: api.ClusterLinkTypeBidirectional, Config: map[string]string{"volatile.uuid": "target-uuid"}},
		}, clConv.NewTargetIndex(clConvClusters()))
		filtered := clConv.FilterActiveDeletions(resolved, manager)
		if len(filtered) != 1 || filtered[0].Link.Name != "healthy" {
			t.Fatalf("list during cleanup must omit only the deleting link, got %+v", filtered)
		}

		close(backend.releaseRev)
		wg.Wait()
		for i, err := range errs {
			if err != nil {
				t.Fatalf("concurrent caller %d: %v", i, err)
			}
		}
		if backend.reverseCalls.Load() != 1 {
			t.Fatalf("expected one peer cleanup for concurrent deletes, got %d", backend.reverseCalls.Load())
		}
		if len(backend.remaining()) != 0 {
			t.Fatalf("both sides should converge: %v", backend.remaining())
		}
	})

	t.Run("cancel after peer cleanup then retry continues without duplicate cleanup", func(t *testing.T) {
		manager := clConv.NewDeletionManager()
		backend := clConvNewBackend(clConvBidirectional())
		backend.blockSource = make(chan struct{})
		backend.releaseSrc = make(chan struct{})

		ctx, cancel := context.WithCancel(context.Background())
		first := make(chan error, 1)
		go func() {
			first <- manager.Delete(ctx, clConv.DeleteInput{
				SourceName: "alpha", LinkName: "ab", Clusters: clConvClusters(), Backend: backend,
			})
		}()

		<-backend.blockSource // target cleanup done; source delete in flight
		cancel()
		if err := <-first; err != context.Canceled {
			t.Fatalf("first request should return context.Canceled, got %v", err)
		}

		key := clConv.DeletionKey("alpha", "ab")
		clConvWait(t, time.Second, func() bool { return manager.IsActive(key) }, "operation survives cancellation")

		retry := make(chan error, 1)
		go func() {
			retry <- manager.Delete(context.Background(), clConv.DeleteInput{
				SourceName: "alpha", LinkName: "ab", Clusters: clConvClusters(), Backend: backend,
			})
		}()

		time.Sleep(50 * time.Millisecond)
		if backend.reverseCalls.Load() != 1 {
			t.Fatalf("retry must not repeat peer cleanup, got %d", backend.reverseCalls.Load())
		}

		close(backend.releaseSrc)
		select {
		case err := <-retry:
			if err != nil {
				t.Fatalf("retry should converge: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("retry did not complete")
		}

		clConvWait(t, time.Second, func() bool { return !manager.IsActive(key) }, "operation completes")
		if backend.reverseCalls.Load() != 1 || backend.sourceDeletes.Load() != 1 {
			t.Fatalf("expected exactly one peer and one source operation, reverse=%d source=%d", backend.reverseCalls.Load(), backend.sourceDeletes.Load())
		}
		if len(backend.remaining()) != 0 {
			t.Fatalf("source link should be removed: %v", backend.remaining())
		}
	})
}
