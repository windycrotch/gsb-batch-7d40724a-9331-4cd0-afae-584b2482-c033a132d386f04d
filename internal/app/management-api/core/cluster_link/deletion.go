package cluster_link

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/canonical/lxd/shared/api"
	"github.com/canonical/microcloud-cluster-manager/internal/pkg/api/models/v1"
	"github.com/canonical/microcloud-cluster-manager/internal/pkg/database/store"
)

// DeletionStage describes how far a coordinated cleanupTarget deletion has progressed. The stage is
// observable for tests and diagnostics; the state machine itself is resumable because every peer
// operation is idempotent and a 404 means the target object is already gone.
type DeletionStage string

const (
	// DeletionStageQueued is the initial state before the source link has been loaded.
	DeletionStageQueued DeletionStage = "queued"
	// DeletionStageSourceLoaded means the source link was read and its type, usage and target are known.
	DeletionStageSourceLoaded DeletionStage = "source_loaded"
	// DeletionStageTargetCleaned means the target-side reverse link or TLS identity was removed.
	DeletionStageTargetCleaned DeletionStage = "target_cleaned"
	// DeletionStageSourceDeleted means the source link deletion was requested successfully.
	DeletionStageSourceDeleted DeletionStage = "source_deleted"
	// DeletionStageCompleted means the whole deletion converged (including an already-gone source link).
	DeletionStageCompleted DeletionStage = "completed"
)

const (
	// DefaultDeletionOperationTimeout bounds a single background cleanup run. It is deliberately longer
	// than the inbound request timeout because the cleanup must keep running after the user cancels.
	DefaultDeletionOperationTimeout = 2 * time.Minute
	// defaultDeletionRetention is how long terminal operation records stay in the coordinator so that
	// concurrent and late duplicate requests receive the idempotent outcome instead of re-running cleanup.
	defaultDeletionRetention = 10 * time.Minute
)

// LinkDeletionKey identifies the coordinated deletion of one cluster link on one source cluster.
type LinkDeletionKey struct {
	Cluster string
	Link    string
}

// String renders the key used in the coordinator map.
func (k LinkDeletionKey) String() string {
	return k.Cluster + "/" + k.Link
}

// DeletionKey returns the coordination key for a link owned by the named source cluster.
func DeletionKey(clusterName, linkName string) LinkDeletionKey {
	return LinkDeletionKey{Cluster: clusterName, Link: linkName}
}

// CleanupBackend is the set of cluster-member operations the convergent deletion needs. The production
// implementation talks to the cluster connector tunnels; tests supply an in-memory stub. Every delete
// operation must treat an upstream 404 as "the object is already gone" and return nil.
type CleanupBackend interface {
	// GetClusterLink loads one link from the source cluster through its connector.
	GetClusterLink(ctx context.Context, source store.RemoteClusterWithDetail, linkName string) (api.ClusterLink, error)
	// DeleteClusterLink removes the link from the source cluster through its connector. A 404 is success.
	DeleteClusterLink(ctx context.Context, source store.RemoteClusterWithDetail, linkName string) error
	// CleanupReverseLink removes the bidirectional reverse link on target that points back at source.
	CleanupReverseLink(ctx context.Context, source, target store.RemoteClusterWithDetail) error
	// CleanupLinkIdentity removes the TLS cluster-link identity of source registered on target.
	CleanupLinkIdentity(ctx context.Context, source, target store.RemoteClusterWithDetail) error
}

// DeleteInput carries everything a Delete call needs to drive the state machine.
type DeleteInput struct {
	// SourceName is the managed cluster that owns the link being deleted.
	SourceName string
	// LinkName is the name of the link on the source cluster.
	LinkName string
	// Clusters are the managed clusters loaded for the request, used to resolve source and target.
	Clusters []store.RemoteClusterWithDetail
	// Backend performs the cluster-member calls. It is bound to the request that leads the operation;
	// the manager runs it with a detached context so request cancellation cannot orphan an in-flight cleanup.
	Backend CleanupBackend
	// OperationTimeout optionally overrides DefaultDeletionOperationTimeout for the background run.
	OperationTimeout time.Duration
}

// DeletionManager coordinates cleanupTarget deletions of cluster links within one management-api process.
//
// For each link key it guarantees that at most one cleanup run executes at a time. Concurrent requests
// for the same key coalesce onto the same operation and observe its terminal outcome: success means the
// link and its target counterpart are both gone (idempotent success for every waiter), a failure is
// returned explicitly so the source link stays in place and the user can retry. The running operation is
// owned by the manager rather than by the inbound HTTP request, so cancelling the request after a peer
// cleanup was issued does not leave an untracked intermediate state; a retry joins the running operation
// or starts a resumable attempt whose steps are idempotent.
type DeletionManager struct {
	mu        sync.Mutex
	ops       map[string]*deletionOperation
	retention time.Duration
	now       func() time.Time
}

// NewDeletionManager creates an empty coordinator.
func NewDeletionManager() *DeletionManager {
	return &DeletionManager{
		ops:       make(map[string]*deletionOperation),
		retention: defaultDeletionRetention,
		now:       time.Now,
	}
}

// DefaultDeletionManager is the process-wide coordinator shared by the management-api handlers.
var DefaultDeletionManager = NewDeletionManager()

// ResetDefaultDeletionManager replaces the process-wide coordinator. It is intended for tests that need
// an isolated coordinator; production code keeps using DefaultDeletionManager.
func ResetDefaultDeletionManager() *DeletionManager {
	DefaultDeletionManager = NewDeletionManager()
	return DefaultDeletionManager
}

// deletionOperation is the mutable state of one coordinated deletion attempt chain.
type deletionOperation struct {
	key      string
	done     chan struct{}
	mu       sync.Mutex
	stage    DeletionStage
	err      error
	started  time.Time
	finished time.Time
}

func newDeletionOperation(key string, now time.Time) *deletionOperation {
	return &deletionOperation{
		key:     key,
		done:    make(chan struct{}),
		stage:   DeletionStageQueued,
		started: now,
	}
}

func (op *deletionOperation) setStage(stage DeletionStage) {
	op.mu.Lock()
	op.stage = stage
	op.mu.Unlock()
}

// isFinished reports whether the operation reached its terminal outcome.
func (op *deletionOperation) isFinished() bool {
	op.mu.Lock()
	defer op.mu.Unlock()
	return !op.finished.IsZero()
}

func (op *deletionOperation) terminalState() (DeletionStage, error, bool) {
	op.mu.Lock()
	defer op.mu.Unlock()
	return op.stage, op.err, !op.finished.IsZero()
}

// finish records the terminal outcome and releases every waiter.
func (op *deletionOperation) finish(err error, now time.Time) {
	op.mu.Lock()
	op.err = err
	op.finished = now
	if err == nil {
		op.stage = DeletionStageCompleted
	}
	op.mu.Unlock()
	close(op.done)
}

// Delete runs the convergent cleanupTarget deletion for the link described by in.
//
// ctx is the inbound request context: it only governs how long the calling request waits for a coalesced
// outcome. The cleanup run itself is detached from it, so cancelling ctx never abandons an issued peer
// cleanup. A nil ctx is treated as context.Background.
func (m *DeletionManager) Delete(ctx context.Context, in DeleteInput) error {
	if in.Backend == nil {
		return fmt.Errorf("cluster link deletion coordinator requires a cleanup backend")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	key := DeletionKey(in.SourceName, in.LinkName)
	keyString := key.String()

	m.mu.Lock()
	m.sweepLocked()

	op := m.ops[keyString]
	switch {
	case op == nil:
		// First request for this key: become the leader of a new operation.
		op = newDeletionOperation(keyString, m.now())
		m.ops[keyString] = op
	case op.isFinished():
		_, prevErr, _ := op.terminalState()
		if prevErr == nil {
			// The deletion already converged in this process. Answer the duplicate idempotently
			// without issuing any peer cleanup again.
			m.mu.Unlock()
			return nil
		}
		// The previous attempt terminated with an error and the source link was kept. A retry starts
		// a fresh, resumable run; every step re-checks the peer state idempotently.
		op = newDeletionOperation(keyString, m.now())
		m.ops[keyString] = op
	default:
		// An operation is still running: coalesce onto it as a waiter.
		m.mu.Unlock()
		return m.waitFor(ctx, op)
	}
	m.mu.Unlock()

	// The executor is owned by the manager. It must outlive the HTTP request that happened to lead it.
	go m.execute(op, ctx, in)

	return m.waitFor(ctx, op)
}

// waitFor blocks until the operation reaches a terminal state or the caller's context ends. When the
// caller gives up the operation is left running and remains discoverable by retries and the list filter.
func (m *DeletionManager) waitFor(ctx context.Context, op *deletionOperation) error {
	select {
	case <-op.done:
		_, err, _ := op.terminalState()
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// execute drives the idempotent state machine to its terminal outcome.
func (m *DeletionManager) execute(op *deletionOperation, requestCtx context.Context, in DeleteInput) {
	timeout := in.OperationTimeout
	if timeout <= 0 {
		timeout = DefaultDeletionOperationTimeout
	}

	execCtx, cancel := context.WithTimeout(detachedContext(requestCtx), timeout)
	defer cancel()

	err := m.run(execCtx, op, in)
	op.finish(err, m.now())
}

// run performs the ordered cleanup steps. Each step is safe to repeat: reads distinguish 404 and every
// target/source delete normalizes 404 to success.
func (m *DeletionManager) run(ctx context.Context, op *deletionOperation, in DeleteInput) error {
	source := FindCluster(in.Clusters, in.SourceName)
	if source == nil {
		return api.StatusErrorf(http.StatusNotFound, "Remote cluster %q not found", in.SourceName)
	}

	// Step 1: load the source link. A 404 means an earlier attempt (or a concurrent converged delete)
	// already removed the source link, so the operation is done without touching the peer again.
	link, err := in.Backend.GetClusterLink(ctx, *source, in.LinkName)
	if err != nil {
		if api.StatusErrorCheck(err, http.StatusNotFound) {
			return nil
		}
		return err
	}

	if len(link.UsedBy) > 0 {
		return api.StatusErrorf(http.StatusConflict, "Cluster link %q on cluster %q is in use", in.LinkName, source.Name)
	}

	if !ClusterLinkTypeSupportsTargetCleanup(link.Type) {
		return api.StatusErrorf(http.StatusBadRequest, "Target cleanup is supported only for %s and %s cluster links", api.ClusterLinkTypeBidirectional, api.ClusterLinkTypeUnidirectional)
	}

	op.setStage(DeletionStageSourceLoaded)

	// Step 2: resolve the managed target cluster from the UUID recorded on the link.
	target := FindClusterByUUID(in.Clusters, link.Config["volatile.uuid"])
	if target == nil || target.Name == source.Name {
		return api.StatusErrorf(http.StatusConflict, "Could not identify the target cluster for link %q on cluster %q. Retry later or delete the source link separately", in.LinkName, source.Name)
	}

	// Step 3: remove the target-side counterpart. A failure here happens before the source link is
	// deleted, so the source stays available and the user can retry.
	if strings.EqualFold(link.Type, api.ClusterLinkTypeBidirectional) {
		err = in.Backend.CleanupReverseLink(ctx, *source, *target)
	} else {
		err = in.Backend.CleanupLinkIdentity(ctx, *source, *target)
	}
	if err != nil {
		return fmt.Errorf("target cleanup on cluster %q failed before source deletion: %w", target.Name, err)
	}

	op.setStage(DeletionStageTargetCleaned)

	// Step 4: delete the source link. A 404 is convergence: a coalesced or retried run may have removed it.
	if err := in.Backend.DeleteClusterLink(ctx, *source, in.LinkName); err != nil {
		if api.StatusErrorCheck(err, http.StatusNotFound) {
			return nil
		}
		return fmt.Errorf("target cleanup on cluster %q completed, but deletion of source link %q on cluster %q failed: %w", target.Name, in.LinkName, source.Name, err)
	}

	op.setStage(DeletionStageSourceDeleted)
	return nil
}

// IsActive reports whether a deletion for the key is currently running (not terminal). List handlers use
// it to hide links that are being deleted so they are never presented as available.
func (m *DeletionManager) IsActive(key LinkDeletionKey) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	op := m.ops[key.String()]
	if op == nil {
		return false
	}

	_, _, finished := op.terminalState()
	return !finished
}

// Stage returns the current stage and whether an operation record exists for the key.
func (m *DeletionManager) Stage(key LinkDeletionKey) (DeletionStage, bool) {
	m.mu.Lock()
	op := m.ops[key.String()]
	m.mu.Unlock()

	if op == nil {
		return "", false
	}

	stage, _, _ := op.terminalState()
	return stage, true
}

// ActiveKeys returns the keys with a running deletion. It is used by tests and diagnostics.
func (m *DeletionManager) ActiveKeys() []LinkDeletionKey {
	m.mu.Lock()
	defer m.mu.Unlock()

	keys := make([]LinkDeletionKey, 0)
	for keyString, op := range m.ops {
		_, _, finished := op.terminalState()
		if finished {
			continue
		}

		if key, ok := parseKey(keyString); ok {
			keys = append(keys, key)
		}
	}

	return keys
}

// sweepLocked drops terminal records whose retention elapsed. Callers must hold m.mu.
func (m *DeletionManager) sweepLocked() {
	if m.retention <= 0 {
		return
	}

	now := m.now()
	for keyString, op := range m.ops {
		_, _, finished := op.terminalState()
		if !finished {
			continue
		}

		op.mu.Lock()
		finishedAt := op.finished
		op.mu.Unlock()

		if now.Sub(finishedAt) > m.retention {
			delete(m.ops, keyString)
		}
	}
}

// parseKey reconstructs a LinkDeletionKey from its map representation. Cluster and link names never
// contain the separator because path parameters are URL-escaped and names are validated by LXD, but the
// parser still treats only the first separator as the boundary.
func parseKey(keyString string) (LinkDeletionKey, bool) {
	cluster, link, ok := strings.Cut(keyString, "/")
	if !ok || cluster == "" || link == "" {
		return LinkDeletionKey{}, false
	}

	return LinkDeletionKey{Cluster: cluster, Link: link}, true
}

// FilterActiveDeletions returns links whose deletion is not currently in progress. The response model and
// JSON structure are untouched: in-progress links are omitted rather than annotated, so existing list
// consumers see exactly the same shape.
func FilterActiveDeletions(links []models.ResolvedClusterLink, manager *DeletionManager) []models.ResolvedClusterLink {
	if manager == nil {
		return links
	}

	filtered := make([]models.ResolvedClusterLink, 0, len(links))
	for _, resolved := range links {
		if manager.IsActive(DeletionKey(resolved.SourceCluster, resolved.Link.Name)) {
			continue
		}

		filtered = append(filtered, resolved)
	}

	return filtered
}

// detachedContext returns a context that preserves the values of parent (notably the authenticated
// session credentials) but is not cancelled when the inbound request is cancelled or times out.
func detachedContext(parent context.Context) context.Context {
	if parent == nil {
		return context.Background()
	}

	return context.WithoutCancel(parent)
}
