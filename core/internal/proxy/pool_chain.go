package proxy

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/alpkeskin/rota/core/internal/database"
	"github.com/alpkeskin/rota/core/internal/models"
	"github.com/alpkeskin/rota/core/pkg/logger"
	"h12.io/socks"
)

// chainFailureThreshold is the number of consecutive failures a proxy must
// accumulate within a chain before it is evicted from its pool (AUD-11).
const chainFailureThreshold = 3

// RetryExhaustedError is returned when every retry across the pool chain has
// been consumed. It carries the identity of the proxy used by the final
// attempt so callers can attribute the failure record (and any stats write) to
// the proxy that actually served the request rather than dropping it or
// blaming proxy id 0.
type RetryExhaustedError struct {
	ProxyID      int
	ProxyAddress string
	Attempts     int
	LastErr      error
}

func (e *RetryExhaustedError) Error() string {
	if e.LastErr != nil {
		return fmt.Sprintf("all %d attempts failed, last proxy %s: %v", e.Attempts, e.ProxyAddress, e.LastErr)
	}
	return fmt.Sprintf("all %d attempts failed", e.Attempts)
}

func (e *RetryExhaustedError) Unwrap() error { return e.LastErr }

// pickedProxy bundles a selection with the availability epoch it was made at.
type pickedProxy struct {
	proxy  *models.Proxy
	selIdx int
	epoch  uint64
}

// PoolChain holds an ordered list of pool selectors for a user:
// index 0 = main pool, index 1..N = fallback pools.
// It refreshes pool selectors periodically and provides the high-level
// SendWithRetry / ConnectWithRetry methods used by the proxy handler.
type PoolChain struct {
	selectors []*PoolSelector
	logger    *logger.Logger
	maxRetry  int // total upstream attempts across all pools

	// failCounts tracks consecutive failures per proxy id so a single transient
	// error doesn't evict an otherwise-healthy proxy (AUD-11).
	mu         sync.Mutex
	failCounts map[int]int
}

// NewPoolChain builds a PoolChain from an ordered list of ProxyPool objects.
func NewPoolChain(db *database.DB, pools []models.ProxyPool, maxRetry int, log *logger.Logger) *PoolChain {
	selectors := make([]*PoolSelector, 0, len(pools))
	for _, p := range pools {
		selectors = append(selectors, NewPoolSelector(db, p))
	}
	return &PoolChain{
		selectors:  selectors,
		logger:     log,
		maxRetry:   maxRetry,
		failCounts: make(map[int]int),
	}
}

// Close unregisters all selectors from the availability registry. Call it when
// the chain is discarded (user-chain eviction, server shutdown).
func (c *PoolChain) Close() {
	for _, sel := range c.selectors {
		sel.Close()
	}
}

// Refresh reloads all pool selectors (non-blocking goroutine).
func (c *PoolChain) Refresh(ctx context.Context) {
	var wg sync.WaitGroup
	for _, sel := range c.selectors {
		sel := sel
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := sel.Refresh(ctx); err != nil {
				c.logger.Warn("pool selector refresh failed", "pool_id", sel.poolID, "error", err)
			}
		}()
	}
	wg.Wait()
}

// pickProxy iterates through pool selectors until it finds an active proxy
// that hasn't been tried yet. The returned epoch lets the caller fence a late
// failure report if the proxy recovers before the attempt result lands.
func (c *PoolChain) pickProxy(ctx context.Context, tried map[int]bool) (pickedProxy, error) {
	for i, sel := range c.selectors {
		if !sel.HasActive() {
			continue
		}
		// Try up to len(proxies) times to find an untried one in this pool.
		for attempt := 0; attempt < 10; attempt++ {
			p, epoch, err := sel.SelectWithEpoch(ctx)
			if err != nil {
				break
			}
			if !tried[p.ID] {
				return pickedProxy{proxy: p, selIdx: i, epoch: epoch}, nil
			}
		}
	}
	return pickedProxy{}, fmt.Errorf("no untried proxies available across all pools")
}

// markFailed records a failure for the proxy and only removes it from its
// pool's in-memory list after chainFailureThreshold consecutive failures, so
// transient timeouts don't immediately evict a healthy proxy (AUD-11).
//
// The epoch is the availability generation observed at selection time. If the
// proxy has since transitioned (typically a health check recovered it), the
// failure is stale and must NOT re-evict it: the consecutive-failure counter is
// reset instead and the eviction is skipped.
func (c *PoolChain) markFailed(selIdx int, pick pickedProxy) {
	proxyID := pick.proxy.ID

	c.mu.Lock()
	c.failCounts[proxyID]++
	count := c.failCounts[proxyID]
	if count >= chainFailureThreshold {
		delete(c.failCounts, proxyID)
	}
	c.mu.Unlock()

	if selIdx < 0 || selIdx >= len(c.selectors) {
		return
	}
	sel := c.selectors[selIdx]

	// Hold the selector lock across the epoch check and the eviction so a
	// health-check recovery cannot interleave between the two and have its
	// verdict immediately overwritten (a check-then-act race). The chain lock
	// is never taken while holding this lock, so there is no lock-ordering
	// deadlock with the registry/refresh paths.
	sel.mu.Lock()
	currentEpoch := sel.epochs[proxyID]
	_, isMember := sel.findMemberLocked(proxyID)

	if !isMember {
		sel.mu.Unlock()
		// The proxy left the pool (refresh/removal); drop any residual failure
		// accounting so the map cannot accumulate ids for proxies no longer routed.
		c.mu.Lock()
		delete(c.failCounts, proxyID)
		c.mu.Unlock()
		return
	}
	if currentEpoch != pick.epoch {
		sel.mu.Unlock()
		// The proxy's availability changed after this attempt started. A
		// recovery bumped the epoch, so this failure report belongs to the old
		// incarnation — discard its accounting and leave the proxy in rotation.
		c.mu.Lock()
		delete(c.failCounts, proxyID)
		c.mu.Unlock()
		c.logger.Warn("pool chain: discarding stale failure after proxy transition",
			"proxy", pick.proxy.Address,
			"observed_epoch", pick.epoch,
			"current_epoch", currentEpoch,
		)
		return
	}

	if count >= chainFailureThreshold {
		// Evict atomically with the epoch validation. MarkUnavailable re-checks
		// membership and bumps the epoch, fencing any other in-flight attempts.
		sel.markUnavailableLocked(proxyID)
	}
	sel.mu.Unlock()
}

// markSucceeded resets the consecutive-failure counter for a proxy.
func (c *PoolChain) markSucceeded(proxyID int) {
	c.mu.Lock()
	delete(c.failCounts, proxyID)
	c.mu.Unlock()
}

// SendWithRetry attempts to forward an HTTP request through the chain.
// On each attempt it picks the next fresh proxy. If a pool has no active proxies
// it moves to the next pool automatically.
//
// On total failure it returns a *RetryExhaustedError carrying the last proxy
// actually attempted together with that proxy's id, so failure stats are
// attributed correctly (the id is also returned directly).
func (c *PoolChain) SendWithRetry(
	req *http.Request,
	ctx context.Context,
	rotationSettings *models.RotationSettings,
	log *logger.Logger,
) (*http.Response, int, error) {
	tried := make(map[int]bool)
	maxAttempts := c.maxRetry
	if maxAttempts <= 0 {
		maxAttempts = 5
	}

	var lastErr error
	var lastPick pickedProxy
	attempts := 0
	for attempt := 0; attempt < maxAttempts; attempt++ {
		pick, err := c.pickProxy(ctx, tried)
		if err != nil {
			break
		}
		selectedProxy := pick.proxy
		lastPick = pick
		attempts++
		tried[selectedProxy.ID] = true

		log.Info("pool chain: trying proxy",
			"attempt", attempt+1,
			"max", maxAttempts,
			"pool_idx", pick.selIdx,
			"proxy", selectedProxy.Address,
		)

		transport, err := CreateProxyTransport(selectedProxy)
		if err != nil {
			// Transport-build failure is a local/config error, not a proxy fault —
			// do not count it toward eviction (AUD-11).
			lastErr = err
			continue
		}

		timeout := 90
		if rotationSettings != nil && rotationSettings.Timeout > 0 {
			timeout = rotationSettings.Timeout
		}

		client := &http.Client{
			Transport: transport,
			Timeout:   time.Duration(timeout) * time.Second,
			CheckRedirect: func(req *http.Request, via []*http.Request) error {
				if rotationSettings != nil && !rotationSettings.FollowRedirect {
					return http.ErrUseLastResponse
				}
				if len(via) >= 10 {
					return fmt.Errorf("stopped after 10 redirects")
				}
				return nil
			},
		}

		cloned := req.Clone(ctx)
		cloned.RequestURI = ""

		resp, err := client.Do(cloned)
		if err != nil {
			// On a redirect-limit (or similar) error client.Do can return a non-nil
			// response whose body must still be closed to avoid leaking it (AUD-28).
			if resp != nil {
				resp.Body.Close()
			}
			lastErr = fmt.Errorf("proxy %s attempt %d: %w", selectedProxy.Address, attempt+1, err)
			log.Warn("pool chain: proxy failed", "proxy", selectedProxy.Address, "err", err)
			c.markFailed(pick.selIdx, pick)
			continue
		}

		c.markSucceeded(selectedProxy.ID)
		log.Info("pool chain: success",
			"proxy", selectedProxy.Address,
			"status", resp.StatusCode,
		)
		return resp, selectedProxy.ID, nil
	}

	if lastPick.proxy == nil {
		// No proxy could be selected at all: nothing to attribute to.
		return nil, 0, fmt.Errorf("no proxy available: %w", lastErr)
	}
	return nil, lastPick.proxy.ID, &RetryExhaustedError{
		ProxyID:      lastPick.proxy.ID,
		ProxyAddress: lastPick.proxy.Address,
		Attempts:     attempts,
		LastErr:      lastErr,
	}
}

// ConnectWithRetry establishes a TCP tunnel (HTTPS CONNECT) through the chain.
// Like SendWithRetry it attributes an exhausted retry to the last proxy that
// was actually dialed.
func (c *PoolChain) ConnectWithRetry(
	host string,
	ctx context.Context,
	rotationSettings *models.RotationSettings,
	log *logger.Logger,
) (net.Conn, int, error) {
	tried := make(map[int]bool)
	maxAttempts := c.maxRetry
	if maxAttempts <= 0 {
		maxAttempts = 5
	}

	var lastErr error
	var lastPick pickedProxy
	attempts := 0
	for attempt := 0; attempt < maxAttempts; attempt++ {
		pick, err := c.pickProxy(ctx, tried)
		if err != nil {
			break
		}
		selectedProxy := pick.proxy
		lastPick = pick
		attempts++
		tried[selectedProxy.ID] = true

		log.Info("pool chain CONNECT: trying proxy",
			"attempt", attempt+1,
			"proxy", selectedProxy.Address,
			"host", host,
		)

		// Reuse the existing connectViaProxy logic via a temporary handler
		conn, err := connectViaProxyStandalone(selectedProxy, host, rotationSettings)
		if err != nil {
			lastErr = fmt.Errorf("CONNECT proxy %s attempt %d: %w", selectedProxy.Address, attempt+1, err)
			log.Warn("pool chain CONNECT: failed", "proxy", selectedProxy.Address, "err", err)
			c.markFailed(pick.selIdx, pick)
			continue
		}

		c.markSucceeded(selectedProxy.ID)
		log.Info("pool chain CONNECT: success", "proxy", selectedProxy.Address, "host", host)
		return conn, selectedProxy.ID, nil
	}

	if lastPick.proxy == nil {
		return nil, 0, fmt.Errorf("no proxy available: %w", lastErr)
	}
	return nil, lastPick.proxy.ID, &RetryExhaustedError{
		ProxyID:      lastPick.proxy.ID,
		ProxyAddress: lastPick.proxy.Address,
		Attempts:     attempts,
		LastErr:      lastErr,
	}
}

// connectViaProxyStandalone is a standalone version of connectViaProxy (no handler receiver needed).
func connectViaProxyStandalone(p *models.Proxy, host string, settings *models.RotationSettings) (net.Conn, error) {
	timeout := 90 * time.Second
	if settings != nil && settings.Timeout > 0 {
		timeout = time.Duration(settings.Timeout) * time.Second
	}
	if timeout < 30*time.Second {
		timeout = 30 * time.Second
	}

	switch p.Protocol {
	case "socks5":
		return connectViaSocks5(p, host)
	case "socks4", "socks4a":
		return connectViaSocks4Standalone(p, host)
	case "http", "https":
		return connectViaHTTPStandalone(p, host, timeout)
	default:
		return nil, fmt.Errorf("unsupported protocol for CONNECT: %s", p.Protocol)
	}
}

// connectViaSocks4Standalone dials host through a SOCKS4/SOCKS4A proxy using the
// h12.io/socks package (the same dialer the HTTP transport path uses). Routing
// socks4 through the x/net SOCKS5 dialer speaks the wrong protocol (AUD-2).
func connectViaSocks4Standalone(p *models.Proxy, host string) (net.Conn, error) {
	// URI format understood by socks.Dial: socks4://[user@]host:port
	proxyURL := p.Protocol + "://" + p.Address
	if p.Username != nil && *p.Username != "" {
		proxyURL = fmt.Sprintf("%s://%s@%s", p.Protocol, *p.Username, p.Address)
	}
	conn, err := socks.Dial(proxyURL)("tcp", host)
	if err != nil {
		return nil, fmt.Errorf("socks4 dial %s via %s: %w", host, p.Address, err)
	}
	return conn, nil
}
