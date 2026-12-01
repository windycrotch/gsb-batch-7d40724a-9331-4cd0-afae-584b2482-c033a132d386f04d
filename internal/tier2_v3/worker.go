// Package tier2_v3 — worker.go
// Manages a singleton Rod browser process and a tab pool.
// go-rod replaces chromedp entirely. All classifier logic, 4s window,
// and early-exit are preserved from the original implementation.
//
// Concurrency isolation model (see scan.go):
//
//   - Each Process call borrows one tab via the tabBroker lease and owns a
//     private scanSession (candidate buffer + early-exit signal + interception
//     switch + navigation gate).
//   - Each scan installs its own Rod HijackRequests router on the borrowed
//     page and stops it (idempotently) before the lease is released.
//   - The tab is reset to about:blank before it returns to the pool, so the
//     next domain on the same tab starts from a clean page state.
//   - Tab acquisition is cancellation-aware: a cancelled caller gets a
//     recognizable CDPResult{Cancelled: true} without consuming a tab.
package tier2_v3

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/careerscout/careerscout/internal/capture"
	"github.com/go-rod/rod"
	"github.com/go-rod/rod/lib/launcher"
	"github.com/go-rod/rod/lib/proto"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

// WorkerPool manages a singleton Rod browser and a bounded pool of reusable tabs.
type WorkerPool struct {
	classifier *Classifier
	browser    *rod.Browser

	// tabPool is the pre-warmed reusable pages channel. It is wrapped by
	// tabs (rodTabBroker) in production.
	tabPool chan *rod.Page
	tabs    tabBroker

	// driverFactory builds the browser driver for an acquired page. It is a
	// test seam: production leaves it nil and Process uses newRodScanDriver.
	driverFactory func(page *rod.Page, req scanRequest) scanDriver

	log     *zap.Logger
	capture *capture.NetworkCapture
	db      *pgxpool.Pool
	runID   string
}

// CDPResult is the output from a single browser-based URL analysis.
type CDPResult struct {
	Domain    string
	RawURL    string
	CompanyID string
	Success   bool
	// Cancelled is true when the scan was aborted because the caller's
	// context was cancelled (not because no API was found). Such results are
	// not scan failures: callers must not escalate them to Tier 3 or mark
	// the domain failed.
	Cancelled  bool
	APIURL     string
	HTTPMethod string
	Headers    map[string]string
	Body       string
	Confidence float64
	Error      string
}

// IsCancelled reports whether the result is a caller-initiated cancellation.
func IsCancelled(r CDPResult) bool { return r.Cancelled }

// tabLease is an exclusive borrow of a pooled tab. Release returns the tab
// to the broker exactly once.
type tabLease interface {
	Page() *rod.Page
	Release()
}

// tabBroker abstracts tab acquisition so the cancellation/backpressure
// behaviour can be tested without a real browser or channel of rod pages.
type tabBroker interface {
	Acquire(ctx context.Context) (tabLease, error)
}

// rodTabBroker is the production tab pool backed by a buffered channel of
// pre-warmed Rod pages.
type rodTabBroker struct {
	pool    chan *rod.Page
	timeout time.Duration

	closeOnce sync.Once
	closeMu   sync.Mutex
	closed    bool
}

// Acquire waits for a free tab. Explicit caller cancellation is reported as
// ErrScanCancelled (a recognisable, non-escalating cancellation); deadline
// exhaustion is reported as ErrTabAcquireTimeout (a capacity failure that
// follows the original timeout → escalate path). If a tab is received in the
// same instant the context ends, the tab is returned immediately so the pool
// is never depleted by a cancelled scan.
func (b *rodTabBroker) Acquire(ctx context.Context) (tabLease, error) {
	if err := ctx.Err(); err != nil {
		return nil, classifyAcquireCtxErr(err)
	}

	acquireCtx, cancel := context.WithTimeout(ctx, b.timeout)
	defer cancel()

	select {
	case <-ctx.Done():
		return nil, classifyAcquireCtxErr(ctx.Err())
	case <-acquireCtx.Done():
		if err := ctx.Err(); err != nil {
			return nil, classifyAcquireCtxErr(err)
		}
		return nil, ErrTabAcquireTimeout
	case page := <-b.pool:
		if err := ctx.Err(); err != nil {
			// Race between tab delivery and context end: hand the tab back.
			b.releasePage(page)
			return nil, classifyAcquireCtxErr(err)
		}
		return &rodTabLease{broker: b, page: page}, nil
	}
}

// classifyAcquireCtxErr maps a context error onto the scan result class.
func classifyAcquireCtxErr(err error) error {
	if errors.Is(err, context.Canceled) {
		return ErrScanCancelled
	}
	// context.DeadlineExceeded (caller deadline shorter than the acquire
	// window, or the acquire window itself) is a tab-wait timeout failure.
	return ErrTabAcquireTimeout
}

// releasePage returns a page to the pool, or closes it if the pool is
// shutting down. Holding closeMu while sending makes the send safe against
// Close's channel close.
func (b *rodTabBroker) releasePage(page *rod.Page) {
	if page == nil {
		return
	}
	b.closeMu.Lock()
	defer b.closeMu.Unlock()
	if b.closed {
		_ = page.Close()
		return
	}
	b.pool <- page
}

// closePool marks the broker closed and closes the backing channel exactly
// once. Callers then range over the channel to close idle pages.
func (b *rodTabBroker) closePool() {
	b.closeOnce.Do(func() {
		b.closeMu.Lock()
		b.closed = true
		close(b.pool)
		b.closeMu.Unlock()
	})
}

type rodTabLease struct {
	broker *rodTabBroker
	page   *rod.Page
	once   sync.Once
}

func (l *rodTabLease) Page() *rod.Page { return l.page }

func (l *rodTabLease) Release() {
	l.once.Do(func() { l.broker.releasePage(l.page) })
}

// NewWorkerPool starts a singleton headless Chrome via Rod and pre-warms the tab pool.
func NewWorkerPool(ctx context.Context, _ int, log *zap.Logger, db *pgxpool.Pool, runID string) *WorkerPool {
	defaultTabs := 6
	if runtime.GOOS == "linux" {
		defaultTabs = 20
	}
	tabCount := envIntPositive("BROWSER_TABS", defaultTabs)

	chromeBin := os.Getenv("CHROME_BIN")
	if chromeBin == "" && runtime.GOOS == "linux" {
		chromeBin = "/usr/bin/google-chrome"
	}

	if chromeBin != "" {
		log.Info("initializing rod browser", zap.String("os", runtime.GOOS), zap.String("chrome_bin", chromeBin))
	} else {
		log.Info("initializing rod browser", zap.String("os", runtime.GOOS), zap.String("chrome_bin", "rod-default"))
	}

	l := launcher.New().
		Headless(true).
		NoSandbox(true).
		Set("disable-gpu", "").
		Set("disable-dev-shm-usage", "").
		Set("disable-extensions", "").
		Set("disable-background-networking", "").
		Set("disable-default-apps", "").
		Set("disable-sync", "").
		Set("blink-settings", "imagesEnabled=false")

	if chromeBin != "" {
		l = l.Bin(chromeBin)
	}

	u := l.MustLaunch()

	browser := rod.New().ControlURL(u).MustConnect()

	// Pre-warm the tab pool.
	pool := make(chan *rod.Page, tabCount)
	for i := 0; i < tabCount; i++ {
		page := browser.MustPage("")
		pool <- page
	}

	log.Info("go-rod browser ready", zap.Int("tab_pool", tabCount))

	nc, err := capture.New()
	if err != nil {
		log.Fatal("failed to initialize network capture", zap.Error(err))
	}

	wp := &WorkerPool{
		classifier: NewClassifier(),
		browser:    browser,
		tabPool:    pool,
		log:        log,
		capture:    nc,
		db:         db,
		runID:      runID,
	}
	wp.tabs = &rodTabBroker{pool: pool, timeout: tabAcquireTimeout}

	// ctx is accepted for API symmetry with callers; Rod owns the browser
	// lifecycle and is closed via Close.
	_ = ctx

	return wp
}

func (wp *WorkerPool) recordNearMiss(domain, url, contentType, body string, size int, urlScore, bodyScore, confidence float64) {
	if wp.db == nil {
		return
	}
	_, err := wp.db.Exec(context.Background(), `
		INSERT INTO near_misses (run_id, domain, url, response_content_type, response_body, response_size, url_score, body_score, final_confidence)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		ON CONFLICT DO NOTHING`,
		wp.runID, domain, url, contentType, body, size, urlScore, bodyScore, confidence,
	)
	if err != nil {
		wp.log.Warn("failed to record near-miss", zap.String("url", url), zap.Error(err))
	}
}

// Close stops all tabs and the browser process.
func (wp *WorkerPool) Close() {
	if wp.capture != nil {
		_ = wp.capture.Close()
	}
	if broker, ok := wp.tabs.(*rodTabBroker); ok {
		broker.closePool()
		for page := range broker.pool {
			_ = page.Close()
		}
	} else if wp.tabPool != nil {
		close(wp.tabPool)
		for page := range wp.tabPool {
			_ = page.Close()
		}
	}
	_ = wp.browser.Close()
}

// Process navigates rawURL in a borrowed tab, intercepts XHR/Fetch calls via
// a scan-private Rod HijackRequests router, and returns the best job API hit
// within hitWaitTimeout.
//
// Each invocation has fully isolated per-scan state (see scanSession). The
// returned CDPResult carries Cancelled=true when the caller cancels while
// waiting for a tab (or during the scan); such results are not failures and
// callers should not escalate them.
func (wp *WorkerPool) Process(ctx context.Context, rawURL, domain, companyID string) CDPResult {
	base := CDPResult{Domain: domain, RawURL: rawURL, CompanyID: companyID}

	wp.log.Debug("waiting for browser tab", zap.String("domain", domain))
	waitStart := time.Now()

	broker := wp.tabs
	if broker == nil {
		if wp.tabPool == nil {
			base.Error = "worker pool has no tab broker"
			return base
		}
		broker = &rodTabBroker{pool: wp.tabPool, timeout: tabAcquireTimeout}
	}

	// Borrow a tab — blocks if all tabs are busy (backpressure). Cancellation
	// is recognised here and never leaves a tab acquired.
	lease, err := broker.Acquire(ctx)
	if err != nil {
		if errors.Is(err, ErrScanCancelled) {
			wp.log.Info("scan cancelled before acquiring tab", zap.String("domain", domain))
			base.Cancelled = true
			if ctx.Err() != nil {
				base.Error = fmt.Sprintf("scan cancelled while waiting for browser tab: %v", ctx.Err())
			} else {
				base.Error = ErrScanCancelled.Error()
			}
			return base
		}
		// ErrTabAcquireTimeout (or any broker acquisition failure): keep the
		// historical failure message so callers' escalation logic is unchanged.
		base.Error = err.Error()
		return base
	}
	defer lease.Release()

	wp.log.Debug("acquired browser tab",
		zap.String("domain", domain),
		zap.Duration("wait_time", time.Since(waitStart).Round(time.Millisecond)))

	page := lease.Page()

	// Scope all page ops to a dedicated processing context derived from the
	// caller's context (historical 20s bound).
	pageCtx, pageCancel := context.WithTimeout(ctx, scanProcessingTimeout)
	defer pageCancel()

	req := scanRequest{RawURL: rawURL, Domain: domain, CompanyID: companyID}

	// Fresh, private session for this scan: its buffer, early-exit signal,
	// interception switch and navigation gate are all independent of every
	// other concurrent or previous scan.
	sess := newScanSession(domain, scanDeps{
		Classifier:    wp.classifier,
		Logger:        wp.log,
		MinConfidence: scanMinConfidence(),
		Capture:       wp.capture,
		RecordNearMiss: func(d, u, ct, body string, size int, urlScore, bodyScore, confidence float64) {
			// Preserve the historical fire-and-forget near-miss write.
			go wp.recordNearMiss(d, u, ct, body, size, urlScore, bodyScore, confidence)
		},
	})

	factory := wp.driverFactory
	if factory == nil {
		factory = func(p *rod.Page, _ scanRequest) scanDriver {
			return newRodScanDriver(wp, p, pageCtx)
		}
	}
	driver := factory(page, req)

	result := runScan(ctx, pageCtx, req, sess, driver, wp.log)

	// Clean this scan's interception routes and page state BEFORE the lease
	// is released. runScan's deferred stop already removed the router;
	// ResetPage additionally returns the tab to about:blank so repeated
	// scans of the same domain (or a different one) start from identical,
	// domain-free page conditions.
	driver.ResetPage()

	return result
}

// rodScanDriver adapts a borrowed Rod page + its HijackRequests router to the
// framework-neutral scanDriver interface. One driver (and therefore one
// router) exists per Process call.
type rodScanDriver struct {
	wp     *WorkerPool
	page   *rod.Page
	router *rod.HijackRouter

	stopOnce sync.Once
}

func newRodScanDriver(wp *WorkerPool, page *rod.Page, pageCtx context.Context) *rodScanDriver {
	return &rodScanDriver{
		wp:   wp,
		page: page.Context(pageCtx),
	}
}

// Prepare resets to blank and suppresses webdriver detection. Errors are
// best-effort (the historical code ignored both).
func (d *rodScanDriver) Prepare(_ context.Context) error {
	_ = d.page.Navigate("about:blank")
	_, _ = d.page.Eval(suppressJS)
	return nil
}

// ArmInterception creates the scan-private catch-all router and wires its
// handler to the session. The returned stop is idempotent.
func (d *rodScanDriver) ArmInterception(_ context.Context, sess *scanSession) (func(), error) {
	router := d.page.HijackRequests()
	d.router = router

	err := router.Add("*", "", d.handleHijack(sess))
	if err != nil {
		_ = router.Stop()
		return nil, fmt.Errorf("hijack setup failed: %w", err)
	}

	go router.Run()

	stop := func() {
		d.stopOnce.Do(func() {
			if stopErr := router.Stop(); stopErr != nil {
				d.wp.log.Debug("hijack router stop error", zap.Error(stopErr))
			}
		})
	}
	return stop, nil
}

// StartNavigation opens the session's navigation gate and navigates. The
// gate is opened before the Navigate call so requests initiated by this
// navigation are the only ones counted.
func (d *rodScanDriver) StartNavigation(_ context.Context, rawURL string, sess *scanSession) <-chan error {
	navErrCh := make(chan error, 1)
	sess.MarkNavigationStart()
	go func() {
		navErrCh <- d.page.Navigate(rawURL)
	}()
	return navErrCh
}

func (d *rodScanDriver) StopLoading(_ context.Context) error {
	return d.page.StopLoading()
}

// ResetPage stops any remaining interception route and resets the page to
// about:blank using a detached short-timeout context so cleanup still runs
// when the scan's context was cancelled.
func (d *rodScanDriver) ResetPage() {
	if d.router != nil {
		d.stopOnce.Do(func() {
			if stopErr := d.router.Stop(); stopErr != nil {
				d.wp.log.Debug("hijack router stop during reset error", zap.Error(stopErr))
			}
		})
	}

	cleanupCtx, cancel := context.WithTimeout(context.Background(), resetPageTimeout)
	defer cancel()
	cleanPage := d.page.Context(cleanupCtx)
	_ = cleanPage.StopLoading()
	_ = cleanPage.Navigate("about:blank")
}

// handleHijack builds the Rod hijack handler for one scan session. It maps
// Rod requests into ScanEvent and applies the session's verdict to the
// paused CDP request.
func (d *rodScanDriver) handleHijack(sess *scanSession) func(*rod.Hijack) {
	return func(h *rod.Hijack) {
		// Per-scan interception switch: once this scan has early-exited or
		// finished, every further request continues without scoring.
		if !sess.InterceptionActive() {
			h.ContinueRequest(&proto.FetchContinueRequest{})
			return
		}

		reqType := string(h.Request.Type())
		reqURL := h.Request.URL().String()

		// Block non-API resource types at the network layer.
		for _, t := range blockedResourceTypes {
			if reqType == t {
				_ = h.Response.Fail(proto.NetworkErrorReasonAborted)
				return
			}
		}

		// Block analytics/tracking URLs.
		if ShouldBlockURL(reqURL) {
			_ = h.Response.Fail(proto.NetworkErrorReasonAborted)
			return
		}

		// Only score XHR and Fetch — continue all other types without scoring.
		if reqType != "XHR" && reqType != "Fetch" {
			h.ContinueRequest(&proto.FetchContinueRequest{})
			return
		}

		// Transparently load the response to access the body for Stage 2
		// scoring (the historical behaviour).
		if err := h.LoadResponse(http.DefaultClient, true); err != nil {
			// Network error fetching the resource: return without a CDP
			// decision; Rod fulfills with its default payload, as before.
			return
		}

		respBodyStr := h.Response.Body()
		respBodyBytes := []byte(respBodyStr)

		var contentType string
		var respHeaders map[string]string
		if payload := h.Response.Payload(); payload != nil {
			respHeaders = make(map[string]string, len(payload.ResponseHeaders))
			for _, hdr := range payload.ResponseHeaders {
				respHeaders[hdr.Name] = hdr.Value
				if strings.ToLower(hdr.Name) == "content-type" {
					contentType = hdr.Value
				}
			}
		}

		reqHeaders := make(map[string]string)
		for k, v := range h.Request.Headers() {
			reqHeaders[k] = fmt.Sprint(v)
		}

		ev := ScanEvent{
			URL:             reqURL,
			Method:          h.Request.Method(),
			ResourceType:    reqType,
			ContentType:     contentType,
			StatusCode:      h.Response.Payload().ResponseCode,
			ResponseBody:    respBodyBytes,
			RequestHeaders:  reqHeaders,
			ResponseHeaders: respHeaders,
			PostData:        h.Request.Body(),
		}

		outcome := sess.HandleEvent(ev)
		switch outcome.Action {
		case EventAbort:
			_ = h.Response.Fail(proto.NetworkErrorReasonAborted)
		case EventContinue:
			h.ContinueRequest(&proto.FetchContinueRequest{})
		case EventFulfill:
			// No CDP decision here: Rod's router dispatch fulfills
			// h.Response.payload with the transparently loaded response.
		}
	}
}

// pickBest drains hitCh and returns the candidate with the highest confidence.
//
// Deprecated: the scan state machine now keeps candidates in
// scanSession.Buffer() (a mutex-protected slice) and selects via
// scanSession.BestCandidate, which never drops candidates and does not depend
// on draining a channel at exit. This helper is retained for compatibility
// with the original worker internals and their tests.
func pickBest(hitCh chan *NetworkHit) *NetworkHit {
	var best *NetworkHit
	for {
		select {
		case h := <-hitCh:
			if best == nil || h.Confidence > best.Confidence {
				best = h
			}
		default:
			return best
		}
	}
}

// suppressJS hides navigator.webdriver before any page script runs.
const suppressJS = `
Object.defineProperty(navigator, 'webdriver', { get: () => undefined, configurable: true });
window.chrome = { runtime: {} };
`

// envIntPositive reads a positive int env var, returns def if missing/invalid/non-positive.
func envIntPositive(key string, def int) int {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return def
	}
	return n
}
