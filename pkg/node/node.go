package node

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/autobrr/distribrr/pkg/agent"
	"github.com/autobrr/distribrr/pkg/stats"
	"github.com/autobrr/distribrr/pkg/task"

	"github.com/pkg/errors"
)

// ErrNodeNotCurrent is returned by StartTask when the node changed after the
// caller selected it: it was marked REMOVED (deregister or a config reload), or
// it re-registered with another address or token. Such a node must not receive
// a task picked for the node it was at selection time.
var ErrNodeNotCurrent = errors.New("node changed after the task was scheduled for it")

type Status string

const (
	StatusReady    = "READY"
	StatusNotReady = "NOT_READY"
	StatusUnknown  = "UNKNOWN"
	StatusRemoved  = "REMOVED"
)

// Node is the server-side handle for an agent. Health checks, scheduling,
// registration and config reload use the same Node concurrently, so the
// fields that change after creation are unexported and guarded by m.
type Node struct {
	Name        string    `json:"name"`
	Role        string    `json:"role"`
	DateCreated time.Time `json:"date_created"`

	m      sync.RWMutex
	addr   string
	token  string
	stats  stats.Stats
	status Status
	labels map[string]string
	client *agent.Client
	// epoch bumps whenever the node could no longer take a task picked for an
	// earlier view of it: entering REMOVED, or a new addr/token on Update.
	// Callers capture it at selection time and pass it back to StartTask.
	epoch uint64
}

func NewNode(name string, clientAddr string, token string, role string) *Node {
	return &Node{
		Name:        name,
		addr:        clientAddr,
		token:       token,
		Role:        role,
		status:      StatusNotReady,
		client:      agent.NewClient(clientAddr, name, token),
		DateCreated: time.Now().UTC(),
	}
}

// MarshalJSON adds the unexported addr, status and labels.
func (n *Node) MarshalJSON() ([]byte, error) {
	n.m.RLock()
	defer n.m.RUnlock()

	return json.Marshal(struct {
		Name        string            `json:"name"`
		Addr        string            `json:"addr"`
		Role        string            `json:"role"`
		DateCreated time.Time         `json:"date_created"`
		Status      Status            `json:"status"`
		Labels      map[string]string `json:"labels"`
	}{
		Name:        n.Name,
		Addr:        n.addr,
		Role:        n.Role,
		DateCreated: n.DateCreated,
		Status:      n.status,
		Labels:      n.labels,
	})
}

func (n *Node) Addr() string {
	n.m.RLock()
	defer n.m.RUnlock()

	return n.addr
}

func (n *Node) Token() string {
	n.m.RLock()
	defer n.m.RUnlock()

	return n.token
}

func (n *Node) Status() Status {
	n.m.RLock()
	defer n.m.RUnlock()

	return n.status
}

// SetStatus sets the node status. Any transition into or out of REMOVED bumps
// the epoch: a task selected before a deregister/reload cannot be delivered to
// the removed node, and an epoch captured while removed stays invalid after
// the node registers again.
func (n *Node) SetStatus(status Status) {
	n.m.Lock()
	defer n.m.Unlock()

	if (status == StatusRemoved) != (n.status == StatusRemoved) {
		n.epoch++
	}

	n.status = status
}

// Epoch returns the node's current generation. It changes whenever the node
// becomes unable to take a task picked for an earlier view (REMOVED, or an
// addr/token change), so callers can detect that change between selection and
// delivery.
func (n *Node) Epoch() uint64 {
	n.m.RLock()
	defer n.m.RUnlock()

	return n.epoch
}

// SetHealth records a health check result. It never overrides REMOVED: a
// check that started before a deregister must not bring the node back.
func (n *Node) SetHealth(status Status) {
	n.m.Lock()
	defer n.m.Unlock()

	if n.status == StatusRemoved {
		return
	}

	n.status = status
}

// Labels returns the labels the agent registered with. The map is replaced,
// never changed, so callers must not modify it.
func (n *Node) Labels() map[string]string {
	n.m.RLock()
	defer n.m.RUnlock()

	return n.labels
}

func (n *Node) SetLabels(labels map[string]string) {
	n.m.Lock()
	defer n.m.Unlock()

	n.labels = labels
}

// Stats returns the stats from the last GetStats call.
func (n *Node) Stats() stats.Stats {
	n.m.RLock()
	defer n.m.RUnlock()

	return n.stats
}

func (n *Node) SetStats(st stats.Stats) {
	n.m.Lock()
	defer n.m.Unlock()

	n.stats = st
}

// Update points the node at a new address and token and replaces its labels.
// The agent client is bound to addr and token, so it is rebuilt. A new addr or
// token bumps the epoch: a task selected for the old agent must not land on
// the agent that re-registered at the new address. Status is left untouched;
// callers decide whether the node is ready.
func (n *Node) Update(addr string, token string, labels map[string]string) {
	client := agent.NewClient(addr, n.Name, token)

	n.m.Lock()
	defer n.m.Unlock()

	if addr != n.addr || token != n.token {
		n.epoch++
	}

	n.addr = addr
	n.token = token
	n.labels = labels
	n.client = client
}

// currentClient returns the node's agent client when the node still matches the
// view the caller selected (same epoch and not REMOVED). It returns
// ErrNodeNotCurrent otherwise, without touching the agent.
func (n *Node) currentClient(epoch uint64) (*agent.Client, error) {
	n.m.RLock()
	defer n.m.RUnlock()

	if n.status == StatusRemoved || n.epoch != epoch {
		return nil, errors.Wrapf(ErrNodeNotCurrent, "node %s (status %s)", n.Name, n.status)
	}

	return n.client, nil
}

// StartTask sends te to the agent when the node still matches the view the
// caller selected (the epoch captured with Epoch at selection time). A node
// removed or re-registered since then is rejected without a request.
func (n *Node) StartTask(ctx context.Context, epoch uint64, te *task.Event) error {
	client, err := n.currentClient(epoch)
	if err != nil {
		return err
	}

	if err := client.StartTask(ctx, te); err != nil {
		return err
	}

	return nil
}

func (n *Node) HealthCheck(ctx context.Context) error {
	n.m.RLock()
	client := n.client
	n.m.RUnlock()

	return client.HealthCheck(ctx)
}

func (n *Node) VerifyToken(ctx context.Context) error {
	n.m.RLock()
	client := n.client
	n.m.RUnlock()

	return client.VerifyToken(ctx)
}

// GetStats fetches fresh stats from the agent and stores them. The returned
// value belongs to the caller.
func (n *Node) GetStats(ctx context.Context) (*stats.Stats, error) {
	n.m.RLock()
	client := n.client
	n.m.RUnlock()

	nodeStats, err := client.GetStats(ctx)
	if err != nil {
		return nil, err
	}

	n.m.Lock()
	n.stats = *nodeStats
	n.m.Unlock()

	return nodeStats, nil
}

func (n *Node) GetLabels(ctx context.Context) (map[string]string, error) {
	if labels := n.Labels(); labels != nil {
		return labels, nil
	}

	n.m.RLock()
	client := n.client
	n.m.RUnlock()

	labels, err := client.GetLabels(ctx)
	if err != nil {
		return nil, err
	}

	if labels == nil {
		labels = map[string]string{}
	}

	// cache them; the agent sends new labels when it registers again
	n.SetLabels(labels)

	return labels, nil
}
