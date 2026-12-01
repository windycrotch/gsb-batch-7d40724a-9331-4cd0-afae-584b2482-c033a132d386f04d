// Package tier2_v3 — scan.go
//
// Per-scan isolation core for the Tier2 browser interception worker.
//
// Every call to WorkerPool.Process owns exactly one scanSession. The session
// owns the three mutable pieces of scan state that must never be shared
// between concurrent domains:
//
//   - candidate buffer  — a mutex-protected slice retaining every qualifying
//     hit (no lossy channel drops; BestCandidate always returns the highest
//     confidence candidate in THIS scan's buffer);
//   - early-exit signal — a channel closed at most once, when a candidate
//     reaches earlyExitConfidence;
//   - interception switch — an atomic flag that gates events delivered to the
//     session. It is switched off as soon as early exit fires, so late
//     events from this scan's router are ignored.
//
// The session also owns the navigation gate: intercepted requests are only
// scored after MarkNavigationStart, so traffic still in flight from a previous
// scan on a recycled tab can never be attributed to the current domain.
//
// runScan is the framework-neutral orchestration (wait window, early exit,
// navigation-error handling, cancellation). The Rod adapter in worker.go
// implements scanDriver; the hermetic tests in scan_isolation_test.go supply
// a fake driver and exercise the same state machine without Chrome or the
// network.
package tier2_v3

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/careerscout/careerscout/internal/capture"
	"go.uber.org/zap"
)

// Sentinel errors used to recognise the two ways tab acquisition can end
// without a scan running. Callers must treat ErrScanCancelled as a
// caller-initiated cancellation (not a scan failure that should escalate).
var (
	// ErrScanCancelled means the caller's context was cancelled (or already
	// done) while the scan was waiting for a tab, or raced with tab delivery.
	ErrScanCancelled = errors.New("tier2 scan cancelled by caller")

	// ErrTabAcquireTimeout means no tab became available within the bounded
	// acquisition window — a capacity/backpressure failure, not a cancel.
	ErrTabAcquireTimeout = errors.New("timeout waiting for browser tab (>60s)")
)

const (
	// tabAcquireTimeout bounds how long a scan waits for a free tab.
	tabAcquireTimeout = 60 * time.Second

	// scanProcessingTimeout bounds the Rod page operations of one scan. The
	// 4s hit window is the primary wait; this is the backstop for CDP calls.
	scanProcessingTimeout = 20 * time.Second

	// resetPageTimeout bounds the best-effort about:blank reset performed
	// before a tab is returned to the pool.
	resetPageTimeout = 3 * time.Second
)

// hitWaitTimeout is the maximum time we wait for a job API XHR to fire.
// APEX upgrade: 4s window — real XHRs fire within 1–3s of navigation.
// It is a variable (not a const) so hermetic tests can shrink the window;
// production keeps the original 4s value.
var hitWaitTimeout = 4 * time.Second

// earlyExitConfidence triggers immediate tab release and result return.
// Fixed by the scanning contract; tests never override it.
const earlyExitConfidence = 0.85

// scanMinConfidenceDefault is the fallback hit threshold when MIN_CONFIDENCE
// is unset or unparseable. The historical worker default is 0.60 (the
// cmd/discover entrypoint uses its own 0.55 threshold for post-write
// bookkeeping and does not export it to the worker).
const scanMinConfidenceDefault = 0.60

// scanMinConfidence resolves the worker hit threshold from the environment,
// preserving the historical per-process behaviour.
func scanMinConfidence() float64 {
	v := os.Getenv("MIN_CONFIDENCE")
	if v == "" {
		return scanMinConfidenceDefault
	}
	if n, err := strconv.ParseFloat(v, 64); err == nil {
		return n
	}
	return scanMinConfidenceDefault
}

// ScanEvent is the framework-neutral description of one intercepted
// XHR/Fetch request after its response body has been made available.
// The Rod adapter maps *rod.Hijack into this type; the fake driver used by
// tests constructs it directly.
type ScanEvent struct {
	URL             string
	Method          string
	ResourceType    string // "XHR", "Fetch", "Image", ...
	ContentType     string
	StatusCode      int
	ResponseBody    []byte
	RequestHeaders  map[string]string
	ResponseHeaders map[string]string
	PostData        string
}

// EventAction tells the browser adapter how to finish the paused request
// after the session has scored it.
type EventAction int

const (
	// EventFulfill means the adapter has already loaded the real response
	// into the Rod hijack payload and Rod should fulfill the paused request
	// with it when the handler returns.
	EventFulfill EventAction = iota
	// EventContinue means the request should proceed to the network untouched.
	EventContinue
	// EventAbort means the request should be failed at the network layer.
	EventAbort
)

// EventOutcome is the session's verdict for one intercepted event.
type EventOutcome struct {
	Action    EventAction
	Candidate *NetworkHit
	// EarlyExit is true when this event (or a concurrent event) fired the
	// scan's early-exit signal.
	EarlyExit bool
}

// candidateBuffer is the per-scan candidate store. It retains every hit that
// crossed the confidence threshold instead of relying on a bounded channel
// with lossy non-blocking sends, so BestCandidate always sees the whole
// scan's buffer and can never return a dropped-trigger wrong winner.
type candidateBuffer struct {
	mu   sync.Mutex
	hits []*NetworkHit
}

func newCandidateBuffer() *candidateBuffer {
	return &candidateBuffer{}
}

func (b *candidateBuffer) add(hit *NetworkHit) {
	b.mu.Lock()
	b.hits = append(b.hits, hit)
	b.mu.Unlock()
}

// Best returns the highest-confidence candidate in the buffer. Ties are
// broken by URL (lexicographic) so repeated scans with identical traffic
// pick the same endpoint. Returns nil when the buffer is empty.
func (b *candidateBuffer) best() *NetworkHit {
	b.mu.Lock()
	defer b.mu.Unlock()

	var best *NetworkHit
	for _, h := range b.hits {
		switch {
		case best == nil:
			best = h
		case h.Confidence > best.Confidence:
			best = h
		case h.Confidence == best.Confidence && h.URL < best.URL:
			best = h
		}
	}
	return best
}

func (b *candidateBuffer) size() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.hits)
}

// scanDeps carries the shared (stateless or thread-safe) dependencies a
// session needs. All hooks are nil-safe so unit tests can construct a
// minimal session.
type scanDeps struct {
	Classifier    *Classifier
	Logger        *zap.Logger
	MinConfidence float64

	// Capture records every scored request for post-scan analytics. It is
	// safe for concurrent use (capture.NetworkCapture has its own mutex).
	Capture *capture.NetworkCapture

	// RecordNearMiss is invoked asynchronously for sub-threshold but
	// interesting responses; production wires it to WorkerPool.recordNearMiss.
	RecordNearMiss func(domain, url, contentType, body string, size int, urlScore, bodyScore, confidence float64)

	// ScoreEvent overrides the URL+body fusion pipeline. It exists only for
	// deterministic hermetic tests; production leaves it nil to use the
	// real Classifier scoring and the unchanged ATS floor.
	ScoreEvent func(ev ScanEvent) (urlConf, bodyConf, confidence float64)
}

// scanSession holds the isolated state of one scan. A session is used by
// exactly one Process call and its router handler closure. HandleEvent may
// be invoked concurrently (Rod spawns a goroutine per paused request).
type scanSession struct {
	domain string
	deps   scanDeps

	buf       *candidateBuffer
	earlyCh   chan struct{}
	earlyOnce sync.Once

	// navStarted gates counting to requests issued after this navigation
	// began. Set once by the driver immediately before starting navigation.
	navStarted atomic.Bool

	// interceptOn is the per-scan interception switch. It starts on and is
	// flipped off exactly when early exit fires.
	interceptOn atomic.Bool

	earlyFired atomic.Bool
}

// newScanSession creates an isolated scan session. Each call gets fresh
// buffer, signal channel and switch — nothing is shared between scans.
func newScanSession(domain string, deps scanDeps) *scanSession {
	if deps.Logger == nil {
		deps.Logger = zap.NewNop()
	}
	if deps.MinConfidence <= 0 {
		deps.MinConfidence = scanMinConfidenceDefault
	}
	s := &scanSession{
		domain:  domain,
		deps:    deps,
		buf:     newCandidateBuffer(),
		earlyCh: make(chan struct{}),
	}
	s.interceptOn.Store(true)
	return s
}

func (s *scanSession) Domain() string               { return s.domain }
func (s *scanSession) EarlySignal() <-chan struct{} { return s.earlyCh }
func (s *scanSession) Buffer() *candidateBuffer     { return s.buf }
func (s *scanSession) BestCandidate() *NetworkHit   { return s.buf.best() }
func (s *scanSession) MarkNavigationStart()         { s.navStarted.Store(true) }
func (s *scanSession) NavigationStarted() bool      { return s.navStarted.Load() }
func (s *scanSession) InterceptionActive() bool     { return s.interceptOn.Load() }
func (s *scanSession) EarlyExitFired() bool         { return s.earlyFired.Load() }

// Stop switches the per-scan interception gate off. It is idempotent and does
// not close the early-exit signal (that happens only on a confidence trigger).
func (s *scanSession) Stop() { s.interceptOn.Store(false) }

// score runs the unchanged scoring pipeline: independent URL and body paths
// fused by Classifier.CalculateFinalConfidence, including the known-ATS
// confidence floor.
func (s *scanSession) score(ev ScanEvent) (urlConf, bodyConf, conf float64) {
	if s.deps.ScoreEvent != nil {
		return s.deps.ScoreEvent(ev)
	}
	urlConf = ScoreURLPath(ev.URL, ev.Method, ev.ContentType, len(ev.ResponseBody))
	bodyConf, _ = s.deps.Classifier.ScoreResponseBody(ev.URL, ev.ResponseBody)
	conf = s.deps.Classifier.CalculateFinalConfidence(urlConf, bodyConf, ev.URL)
	return urlConf, bodyConf, conf
}

// HandleEvent runs the full per-request pipeline for one intercepted event:
// navigation/switch gates, blocking rules, scoring, capture/near-miss
// bookkeeping, buffering and the one-shot early-exit signal.
func (s *scanSession) HandleEvent(ev ScanEvent) EventOutcome {
	// Gate 1 — only requests from THIS navigation are counted. Events that
	// were already in flight when the session was armed (e.g. residue from a
	// previous scan on a recycled tab) are passed through untouched.
	if !s.navStarted.Load() {
		return EventOutcome{Action: EventContinue}
	}

	// Gate 2 — the per-scan interception switch. After early exit the switch
	// is off; late events from this scan's own router must not add candidates
	// or re-trigger anything.
	if !s.interceptOn.Load() {
		return EventOutcome{Action: EventContinue}
	}

	reqURL := ev.URL
	reqType := ev.ResourceType

	// Block non-API resource types at the network layer.
	for _, t := range blockedResourceTypes {
		if reqType == t {
			return EventOutcome{Action: EventAbort}
		}
	}

	// Block analytics/tracking/static URLs.
	if ShouldBlockURL(reqURL) {
		return EventOutcome{Action: EventAbort}
	}

	// Only XHR and Fetch are scored; everything else continues.
	if reqType != "XHR" && reqType != "Fetch" {
		return EventOutcome{Action: EventContinue}
	}

	// Job APIs return JSON, never HTML. The response has already been loaded
	// by the adapter; letting Rod fulfill it preserves page behaviour.
	if ShouldBlockContentType(ev.ContentType) || isBlockedResponseURL(reqURL) {
		return EventOutcome{Action: EventFulfill}
	}

	urlConf, bodyConf, conf := s.score(ev)
	minConf := s.deps.MinConfidence

	// Always record to the capture sink for post-scan analytics.
	entry := capture.CaptureEntry{
		Timestamp:           time.Now(),
		Domain:              s.domain,
		URL:                 reqURL,
		Method:              ev.Method,
		RequestHeaders:      ev.RequestHeaders,
		ResponseStatus:      ev.StatusCode,
		ResponseHeaders:     ev.ResponseHeaders,
		ClassifierScore:     urlConf,
		BodyScore:           bodyConf,
		WasHit:              conf >= minConf,
		ResponseBodyPreview: previewBody(ev.ResponseBody),
	}
	if s.deps.Capture != nil {
		_ = s.deps.Capture.Record(entry)
	}

	if conf < minConf && (urlConf >= 0.35 || bodyConf >= 0.35) && s.deps.RecordNearMiss != nil {
		bodyStr := string(ev.ResponseBody)
		s.deps.RecordNearMiss(s.domain, reqURL, ev.ContentType, bodyStr, len(ev.ResponseBody), urlConf, bodyConf, conf)
	}

	// Below the hit threshold: nothing to buffer; the adapter fulfills the
	// loaded response transparently.
	if conf < minConf {
		return EventOutcome{Action: EventFulfill}
	}

	hit := &NetworkHit{
		URL:        reqURL,
		Method:     ev.Method,
		Headers:    ev.RequestHeaders,
		PostData:   ev.PostData,
		Confidence: conf,
	}
	s.buf.add(hit)

	s.deps.Logger.Info("interceptor: candidate",
		zap.String("domain", s.domain),
		zap.String("url", reqURL),
		zap.Float64("url_conf", urlConf),
		zap.Float64("body_conf", bodyConf),
		zap.Float64("conf", conf),
	)

	out := EventOutcome{Action: EventFulfill, Candidate: hit}

	if conf >= earlyExitConfidence {
		s.earlyOnce.Do(func() {
			s.earlyFired.Store(true)
			// Flip the switch before closing the signal so concurrent event
			// handlers observe the scan as stopped.
			s.interceptOn.Store(false)
			close(s.earlyCh)
		})
		out.EarlyExit = true
	}

	return out
}

// previewBody returns the UTF-8-safe, 2048-byte response preview used by the
// capture sink (the capture package also enforces its own limit).
func previewBody(b []byte) string {
	if len(b) <= 2048 {
		return string(b)
	}
	return string(b[:2048])
}

// scanRequest is the per-scan input bundle.
type scanRequest struct {
	RawURL    string
	Domain    string
	CompanyID string
}

// scanDriver is the minimal browser/page surface the orchestration needs.
// The production adapter wraps a Rod page and its HijackRequests router;
// tests supply a fake. Implementations must be safe for the orchestrator's
// goroutine usage.
type scanDriver interface {
	// Prepare resets the borrowed tab to a clean blank state and applies
	// anti-automation detection suppression before interception is armed.
	Prepare(ctx context.Context) error

	// ArmInterception installs this scan's private route set and wires
	// captured events to sess. The returned stop function removes the routes
	// and stops the router; it is idempotent and runs before the tab is
	// returned to the pool.
	ArmInterception(ctx context.Context, sess *scanSession) (stop func(), err error)

	// StartNavigation begins navigation to the target URL and opens the
	// session's navigation gate. It returns a buffered channel that receives
	// the navigation error (nil on success).
	StartNavigation(ctx context.Context, rawURL string, sess *scanSession) <-chan error

	// StopLoading best-effort interrupts ongoing page loading.
	StopLoading(ctx context.Context) error

	// ResetPage discards the scan's page state (typically navigate to
	// about:blank) after interception has been stopped, before the tab is
	// returned to the pool. Best-effort; must not block indefinitely.
	ResetPage()
}

// successResult fills base with the winning candidate. The caller guarantees
// hit is non-nil.
func successResult(base CDPResult, hit *NetworkHit, log *zap.Logger, stage string) CDPResult {
	base.Success = true
	base.APIURL = hit.URL
	base.HTTPMethod = hit.Method
	base.Headers = hit.Headers
	base.Body = hit.PostData
	base.Confidence = hit.Confidence
	log.Info("discovered ("+stage+")",
		zap.String("domain", base.Domain),
		zap.String("url", hit.URL),
		zap.Float64("conf", hit.Confidence),
	)
	return base
}

// abortResult turns a context-driven select wake-up into either a
// recognisable cancellation result (explicit caller cancel) or the historical
// timeout failure (deadline exhaustion), which callers still escalate.
func abortResult(base CDPResult, ctx context.Context, timeoutMessage string) CDPResult {
	if errors.Is(ctx.Err(), context.Canceled) {
		base.Cancelled = true
		base.Error = fmt.Sprintf("scan cancelled: %v", ctx.Err())
		return base
	}
	base.Error = timeoutMessage
	return base
}

// runScan executes one isolated scan against driver and returns the result.
// It contains no shared mutable state: all scan state lives in sess.
//
// callCtx is the caller's context (cancellation is observable here);
// pageCtx bounds Rod page operations and is derived by the caller.
func runScan(callCtx, pageCtx context.Context, req scanRequest, sess *scanSession, driver scanDriver, log *zap.Logger) CDPResult {
	base := CDPResult{Domain: req.Domain, RawURL: req.RawURL, CompanyID: req.CompanyID}

	// Whatever outcome the orchestration returns, switch this scan's
	// interception gate off so late router events cannot mutate the session
	// after the result has been decided.
	defer sess.Stop()

	// Reset to blank before reuse and suppress webdriver detection. Errors
	// are best-effort, matching the historical behaviour.
	if err := driver.Prepare(pageCtx); err != nil {
		log.Debug("tab prepare reported an error (continuing)", zap.String("domain", req.Domain), zap.Error(err))
	}

	// Install the per-scan interception route set. Each scan gets its own
	// router via the driver; stopping it is guaranteed by the defer.
	stopInterception, err := driver.ArmInterception(pageCtx, sess)
	if err != nil {
		base.Error = fmt.Sprintf("hijack setup failed: %v", err)
		return base
	}
	defer stopInterception()

	// Navigation is non-blocking; the driver owns the navigation error channel.
	navErrCh := driver.StartNavigation(pageCtx, req.RawURL, sess)

	hitTimer := time.NewTimer(hitWaitTimeout)
	defer hitTimer.Stop()

	select {
	case <-sess.EarlySignal():
		// Threshold reached: stop the page and return the BEST candidate in
		// this scan's buffer. The signal is only closed after the triggering
		// hit was buffered, and BestCandidate never returns nil here unless
		// the session implementation is broken — guard anyway.
		_ = driver.StopLoading(pageCtx)
		if hit := sess.BestCandidate(); hit != nil {
			return successResult(base, hit, log, "early-exit")
		}
		base.Error = "early-exit triggered but no candidate in buffer"
		return base

	case <-hitTimer.C:
		if hit := sess.BestCandidate(); hit != nil {
			return successResult(base, hit, log, "drained")
		}
		base.Error = "no job API detected"
		return base

	case navErr := <-navErrCh:
		if navErr != nil {
			// Navigation failed but XHRs may already have captured a job API.
			if hit := sess.BestCandidate(); hit != nil {
				return successResult(base, hit, log, "nav-error-drain")
			}
			select {
			case <-hitTimer.C:
				if hit := sess.BestCandidate(); hit != nil {
					return successResult(base, hit, log, "nav-error-drain")
				}
				base.Error = fmt.Sprintf("nav error: %v", navErr)
				return base
			case <-callCtx.Done():
				return abortResult(base, callCtx, "timeout")
			}
		}

		// Navigation succeeded — keep waiting for the hit window to drain.
		select {
		case <-hitTimer.C:
			if hit := sess.BestCandidate(); hit != nil {
				return successResult(base, hit, log, "post-nav")
			}
			base.Error = "page loaded, no job API found"
			return base
		case <-callCtx.Done():
			return abortResult(base, callCtx, "timeout")
		}

	case <-callCtx.Done():
		return abortResult(base, callCtx, "process timeout (45s)")
	}
}
