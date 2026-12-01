package scanner

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/docker/docker/client"
	"github.com/ilyxenc/rattle/internal/docker"
	"github.com/ilyxenc/rattle/internal/logger"
	"github.com/ilyxenc/rattle/internal/rules"
	"github.com/ilyxenc/rattle/internal/telegram"
)

const (
	// defaultShutdownTimeout bounds how long StopAll waits for in-flight
	// scanner goroutines after the shutdown signal.
	defaultShutdownTimeout = 15 * time.Second
	// defaultNotifyTimeout bounds a single alert delivery so an in-flight
	// Telegram call cannot outlive the shutdown budget.
	defaultNotifyTimeout = 8 * time.Second
	// commandBufferSize buffers coalesced reload/event commands.
	commandBufferSize = 64
)

// Options configures a LogScanManager. Zero values are wired to production
// defaults by NewManager; tests inject fakes for every external dependency.
type Options struct {
	Client          *client.Client
	Rules           *rules.Store
	Notifier        Notifier
	Containers      ContainerSource
	Logs            LogStreamer
	Bus             *rules.ChangeBus
	ShutdownTimeout time.Duration
	NotifyTimeout   time.Duration
}

type commandKind int

const (
	cmdReload commandKind = iota
	cmdContainerEvent
)

// command is a single serialized reconciliation step. Routing both rule
// reloads and container events through one channel guarantees that event
// handling and snapshot application never interleave mid-decision: the final
// reconciliation after a reload always converges the scanner set to the
// newest committed snapshot.
type command struct {
	kind commandKind
	ev   ContainerEvent
}

// scanSession tracks one per-container scanner goroutine and its cancel.
type scanSession struct {
	info   docker.ContainerInfo
	cancel context.CancelFunc
}

// LogScanManager manages log scanners for all running containers.
//
// Rule decisions always read a single immutable *rules.Snapshot (see
// internal/rules). Rule-change signals trigger an immediate snapshot reload
// followed by a full reconciliation of the scanner set, so edits take effect
// without waiting for the polling watcher and a container-start event racing
// a rule change converges to the latest committed rules.
//
// Shutdown is idempotent: StopAll closes a once-only stop channel, flips the
// stopped gate, cancels every session and the manager root context, and waits
// for scanner goroutines with a bounded timeout. After shutdown begins no new
// scanner is started and no new notification is emitted.
type LogScanManager struct {
	// Ctx is the parent context supplied by the process (signal context in
	// production). The manager derives its own root context from it.
	Ctx context.Context
	// Client is the Docker client (nil in dependency-injected tests).
	Client *client.Client

	rules    *rules.Store
	notifier Notifier
	source   ContainerSource
	streamer LogStreamer
	bus      *rules.ChangeBus

	shutdownTimeout time.Duration
	notifyTimeout   time.Duration

	rootCtx    context.Context
	rootCancel context.CancelFunc

	commands chan command

	mu       sync.Mutex
	sessions map[string]*scanSession // container ID -> active session
	wg       sync.WaitGroup          // tracks per-container scanner goroutines

	stopOnce sync.Once
	stopCh   chan struct{} // closed exactly once when shutdown begins
	stopped  bool          // guarded by mu
}

// NewLogScanManager creates a production-wired LogScanManager using the given
// Docker client and the DB-backed rule snapshot store.
func NewLogScanManager(ctx context.Context, cli *client.Client) *LogScanManager {
	return NewManager(ctx, Options{Client: cli})
}

// NewManager creates a LogScanManager with explicit dependencies (used by
// tests and alternative wiring).
func NewManager(ctx context.Context, opts Options) *LogScanManager {
	if ctx == nil {
		ctx = context.Background()
	}

	m := &LogScanManager{
		Ctx:             ctx,
		Client:          opts.Client,
		commands:        make(chan command, commandBufferSize),
		stopCh:          make(chan struct{}),
		sessions:        make(map[string]*scanSession),
		shutdownTimeout: defaultDuration(opts.ShutdownTimeout, defaultShutdownTimeout),
		notifyTimeout:   defaultDuration(opts.NotifyTimeout, defaultNotifyTimeout),
	}
	m.rootCtx, m.rootCancel = context.WithCancel(ctx)

	m.rules = opts.Rules
	if m.rules == nil {
		m.rules = rules.NewStore(rules.DBLoader, nil, func(err error) {
			logger.Log.Warnw("Rules reload failed; keeping last valid snapshot", "error", err)
		})
	}

	m.notifier = opts.Notifier
	if m.notifier == nil {
		m.notifier = telegramNotifier{}
	}

	m.source = opts.Containers
	if m.source == nil && opts.Client != nil {
		m.source = newDockerContainerSource(opts.Client)
	}

	m.streamer = opts.Logs
	if m.streamer == nil && opts.Client != nil {
		m.streamer = newDockerLogStreamer(opts.Client)
	}

	m.bus = opts.Bus
	if m.bus == nil && opts.Client != nil {
		m.bus = rules.DefaultBus()
	}

	return m
}

// Rules exposes the atomic rule snapshot store (used by bootstrap to perform
// the initial blocking load and by tests to seed/inspect snapshots).
func (m *LogScanManager) Rules() *rules.Store { return m.rules }

// KickReload requests an immediate rule reload + reconciliation. It is safe
// to call from any goroutine (change-bus subscriber, Postgres LISTEN loop,
// polling fallback, tests). Signals are coalesced: a full command buffer
// means a reload is already queued/running and will read the newest committed
// state when it executes.
func (m *LogScanManager) KickReload() {
	select {
	case m.commands <- command{kind: cmdReload}:
	default:
		logger.Log.Debug("Rule reload kick coalesced because the command queue is full")
	}
}

// StartAll starts scanners for all currently running containers and launches
// the serialized reconciliation loop plus the Docker event and change-signal
// pumps.
func (m *LogScanManager) StartAll() error {
	if m.source == nil {
		return errors.New("LogScanManager: no ContainerSource configured")
	}
	if m.streamer == nil {
		return errors.New("LogScanManager: no LogStreamer configured")
	}
	if m.rules.Current() == nil {
		return errors.New("LogScanManager: no rules snapshot loaded; call Rules().Reload before StartAll")
	}

	go m.commandLoop()
	go m.eventPump()

	if m.bus != nil {
		changeCh, cancelSubscription := m.bus.Subscribe(4)
		go func() {
			defer cancelSubscription()
			for {
				select {
				case <-m.rootCtx.Done():
					return
				case <-changeCh:
					m.KickReload()
				}
			}
		}()
	}

	infos, err := m.reconcile(m.rootCtx)
	if err != nil {
		return err
	}

	// Startup summary lists exactly the containers that pass the current
	// snapshot (the ones we just started scanning).
	snapshot := m.rules.Current()
	active := make([]docker.ContainerInfo, 0, len(infos))
	for _, info := range infos {
		if snapshot.AllowsContainer(info) {
			active = append(active, info)
		}
	}
	m.emit(telegram.Notification{
		Type:       telegram.NotificationContainersSummary,
		Containers: active,
	})

	logger.Log.Infof("Log scan manager started with snapshot generation %d (%d containers evaluated)",
		snapshot.Generation, len(infos))
	return nil
}

// StopAll begins shutdown exactly once: it closes the stop gate, cancels the
// root context and every active scanner, then waits for scanner goroutines
// up to ShutdownTimeout. It is safe to call concurrently and repeatedly;
// repeated calls never panic.
func (m *LogScanManager) StopAll() {
	m.stopOnce.Do(func() { close(m.stopCh) })

	m.mu.Lock()
	if !m.stopped {
		m.stopped = true
		m.rootCancel() // unblocks command/event/bus loops and notification contexts
		for _, sess := range m.sessions {
			sess.cancel()
		}
	}
	m.mu.Unlock()

	m.waitForScanners(m.shutdownTimeout)
}

// waitForScanners waits for all scanner goroutines with a bounded budget so a
// stuck stream can never hang process termination indefinitely.
func (m *LogScanManager) waitForScanners(timeout time.Duration) {
	done := make(chan struct{})
	go func() {
		m.wg.Wait()
		close(done)
	}()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-done:
	case <-timer.C:
		logger.Log.Errorw("Shutdown timed out waiting for scanner goroutines to finish",
			"timeout", timeout.String())
	}
}

// reconcile lists running containers and converges the session set to the
// current snapshot: allowed containers get a session, ignored containers have
// their session stopped, and sessions for containers absent from the list
// are cancelled. It returns the listed container metadata.
func (m *LogScanManager) reconcile(ctx context.Context) ([]docker.ContainerInfo, error) {
	snapshot := m.rules.Current()
	if snapshot == nil {
		logger.Log.Error("Reconciliation refused: no committed rules snapshot")
		return nil, errors.New("no rules snapshot available")
	}

	infos, err := m.source.ListRunning(ctx)
	if err != nil {
		logger.Log.Errorf("Failed to list containers for reconciliation: %v", err)
		return nil, err
	}

	wanted := make(map[string]docker.ContainerInfo, len(infos))
	for _, info := range infos {
		wanted[info.ID] = info
		if snapshot.IgnoresContainer(info) {
			logger.Log.Infof("Snapshot gen %d ignores container %s (%s); ensuring scanner is stopped",
				snapshot.Generation, info.Name, info.ID)
			m.stopSession(info.ID)
		} else {
			m.startSession(info)
		}
	}

	// Stop sessions for containers that are no longer running (covers missed
	// die/destroy events and list-driven convergence).
	m.mu.Lock()
	for id, sess := range m.sessions {
		if _, ok := wanted[id]; !ok {
			logger.Log.Infof("Container %s (%s) absent from running list; stopping scanner", sess.info.Name, id)
			sess.cancel()
		}
	}
	m.mu.Unlock()

	return infos, nil
}

// handleContainerEvent applies one Docker lifecycle event using the snapshot
// current at processing time. Because events and reloads are processed by the
// single commandLoop, an event racing a rule change is followed by a
// reconciliation that converges to the newest committed snapshot.
func (m *LogScanManager) handleContainerEvent(ctx context.Context, ev ContainerEvent) {
	switch ev.Action {
	case "start":
		logger.Log.Infof("Container started: %s (%s)", ev.Name, ev.ID)

		// List first, then read the snapshot: this narrows the window in
		// which a decision can use a stale generation.
		infos, err := m.source.ListRunning(ctx)
		if err != nil {
			logger.Log.Errorf("Failed to list containers after start event: %v", err)
			return
		}

		snapshot := m.rules.Current()
		if snapshot == nil {
			return
		}

		for _, info := range infos {
			if info.ID != ev.ID {
				continue
			}
			if snapshot.IgnoresContainer(info) {
				logger.Log.Infof("Ignoring started container %s due to snapshot gen %d", info.Name, snapshot.Generation)
				// A session may exist from an older snapshot (race with a
				// rule reload); stop it so the final state matches rules.
				m.stopSession(info.ID)
				return
			}
			m.startSession(info)
			return
		}
		logger.Log.Warnf("Start event for container %s (%s) not found among running containers", ev.Name, ev.ID)

	case "die", "destroy":
		logger.Log.Infof("Container stopped/destroyed: %s (%s)", ev.Name, ev.ID)
		m.stopSession(ev.ID)
	}
}

// commandLoop serializes all reconciliation work. A blocked/stopped root
// context exits the loop.
func (m *LogScanManager) commandLoop() {
	for {
		select {
		case <-m.rootCtx.Done():
			return
		case cmd := <-m.commands:
			switch cmd.kind {
			case cmdReload:
				snapshot, err := m.rules.Reload(m.rootCtx)
				if err != nil {
					// Store already retained the previous good snapshot and
					// invoked the error handler/log; keep scanning with it.
					logger.Log.Warnw("Rule reload failed; continuing with previous snapshot", "error", err)
					continue
				}
				logger.Log.Infof("Rules applied: snapshot generation %d (mode=%s)", snapshot.Generation, snapshot.Mode)
				if _, err := m.reconcile(m.rootCtx); err != nil {
					logger.Log.Warnw("Reconciliation after rule reload failed: %v", err)
				}
			case cmdContainerEvent:
				m.handleContainerEvent(m.rootCtx, cmd.ev)
			}
		}
	}
}

// eventPump forwards normalized Docker events into the serialized command
// queue.
func (m *LogScanManager) eventPump() {
	events, errs := m.source.Watch(m.rootCtx)

	for {
		select {
		case <-m.rootCtx.Done():
			return
		case err, ok := <-errs:
			if !ok {
				return
			}
			if err != nil {
				logger.Log.Errorf("Docker event stream error: %v", err)
			}
			return
		case ev, ok := <-events:
			if !ok {
				return
			}
			select {
			case m.commands <- command{kind: cmdContainerEvent, ev: ev}:
			case <-m.rootCtx.Done():
				return
			}
		}
	}
}

// startSession creates and launches a scanner for info unless shutdown has
// begun or a session for the container already exists. The WaitGroup Add is
// performed while holding mu, which makes the Add/Wait ordering with
// StopAll's Wait race-free.
func (m *LogScanManager) startSession(info docker.ContainerInfo) {
	m.mu.Lock()
	if m.stopped {
		m.mu.Unlock()
		logger.Log.Debugf("Refusing to start scanner for %s: manager is stopping", info.Name)
		return
	}
	if _, exists := m.sessions[info.ID]; exists {
		m.mu.Unlock()
		return // Already scanning; rule-driven re-evaluation stops/restarts explicitly.
	}

	ctx, cancel := context.WithCancel(m.rootCtx)
	sess := &scanSession{info: info, cancel: cancel}
	m.sessions[info.ID] = sess
	m.wg.Add(1)
	m.mu.Unlock()

	logger.Log.Infof("Started scanner for container %s (%s)", info.Name, info.ID)
	m.emit(telegram.Notification{
		Type:      telegram.NotificationContainerStart,
		Container: info,
	})

	go m.runSession(ctx, sess)
}

// stopSession cancels and unregisters the session for id, if any. The
// goroutine removes itself only if it still owns the registry entry (identity
// check), so a replaced session can never delete its successor.
func (m *LogScanManager) stopSession(id string) {
	m.mu.Lock()
	sess, ok := m.sessions[id]
	if ok {
		delete(m.sessions, id)
		sess.cancel()
	}
	m.mu.Unlock()
}

// runSession is the per-container goroutine.
func (m *LogScanManager) runSession(ctx context.Context, sess *scanSession) {
	defer m.wg.Done()

	err := m.streamer.Stream(ctx, sess.info, func(line string) {
		m.handleLogLine(sess.info, line)
	})

	// Identity-checked cleanup of the registry.
	m.mu.Lock()
	if current, ok := m.sessions[sess.info.ID]; ok && current == sess {
		delete(m.sessions, sess.info.ID)
	}
	m.mu.Unlock()

	// Cancellation means shutdown or a rule-driven stop: no lifecycle alert.
	if m.isStopped() || errors.Is(ctx.Err(), context.Canceled) {
		return
	}

	if err != nil {
		logger.Log.Warnw("Scanner stopped with error", "container", sess.info.Name, "error", err)
		m.emit(telegram.Notification{
			Type:      telegram.NotificationContainerStopWithError,
			Container: sess.info,
		})
		return
	}

	logger.Log.Infof("Scanner removed for container %s", sess.info.Name)
	m.emit(telegram.Notification{
		Type:      telegram.NotificationContainerStop,
		Container: sess.info,
	})
}

// handleLogLine judges one line against a single snapshot and forwards hits
// to the notifier. The shutdown gate ensures no new alert is produced after
// StopAll has begun.
func (m *LogScanManager) handleLogLine(c docker.ContainerInfo, line string) {
	line = cleanLine(line)
	if line == "" {
		return
	}

	select {
	case <-m.stopCh:
		return
	default:
	}

	snapshot := m.rules.Current()
	if snapshot == nil {
		return
	}

	eventType := snapshot.DetectEventType(line)
	if eventType == "" {
		return
	}

	m.emit(telegram.Notification{
		Type:      telegram.NotificationLogEvent,
		EventType: eventType,
		Details:   line,
		Container: c,
	})
}

// emit delivers a notification through the configured Notifier with a
// bounded, cancellable context. It is a no-op once shutdown has started.
func (m *LogScanManager) emit(n telegram.Notification) {
	select {
	case <-m.stopCh:
		return
	default:
	}

	ctx, cancel := context.WithTimeout(m.rootCtx, m.notifyTimeout)
	defer cancel()

	if err := m.notifier.Notify(ctx, n); err != nil {
		if ctx.Err() != nil {
			logger.Log.Debugw("Notification delivery aborted during shutdown", "type", n.Type, "error", err)
			return
		}
		logger.Log.Warnw("Failed to deliver notification", "type", n.Type, "error", err)
	}
}

// isStopped reports whether StopAll has flipped the stopped gate.
func (m *LogScanManager) isStopped() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.stopped
}

// sessionCount returns the number of registered sessions (test helper).
func (m *LogScanManager) sessionCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.sessions)
}

func defaultDuration(value, fallback time.Duration) time.Duration {
	if value > 0 {
		return value
	}
	return fallback
}
