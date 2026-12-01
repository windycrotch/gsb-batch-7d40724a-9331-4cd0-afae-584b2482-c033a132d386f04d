package openapi

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
)

// connectionDocCacheKey is the key under which the per-connection document
// cache is stored in the SDK managed connection cache. Storing it there ties
// the cache lifetime to the connection: the SDK drops it whenever the
// connection cache is cleared (e.g. after a connection config update).
const connectionDocCacheKey = "openapi-doc-cache"

const (
	// docCacheSuccessTTL matches the SDK memoize default of 1 hour.
	docCacheSuccessTTL = time.Hour
	// docCacheFailureTTL keeps parse failures cached only briefly, so a file
	// the user has just fixed is picked up again quickly, while concurrent
	// queries for the same broken file still share a single parse attempt.
	docCacheFailureTTL = 30 * time.Second
)

// docLoader parses a single OpenAPI definition file.
type docLoader func(path string) (*openapi3.T, error)

// defaultDocLoader loads and parses the OpenAPI document from a local file.
func defaultDocLoader(path string) (*openapi3.T, error) {
	return openapi3.NewLoader().LoadFromFile(path)
}

// docCacheEntry holds the outcome of a single file parse. The done channel is
// closed once the parse completes; until then concurrent callers for the same
// file wait on it, so every file is parsed exactly once.
type docCacheEntry struct {
	done    chan struct{}
	doc     *openapi3.T
	err     error
	expires time.Time
}

// docCache caches parsed OpenAPI documents for a single connection, keyed by
// file path. It is safe for concurrent use.
type docCache struct {
	mu         sync.Mutex
	entries    map[string]*docCacheEntry
	load       docLoader
	now        func() time.Time
	successTTL time.Duration
	failureTTL time.Duration
}

func newDocCache() *docCache {
	return &docCache{
		entries:    make(map[string]*docCacheEntry),
		load:       defaultDocLoader,
		now:        time.Now,
		successTTL: docCacheSuccessTTL,
		failureTTL: docCacheFailureTTL,
	}
}

// get returns the parsed document for path, parsing it at most once per cache
// lifetime. Concurrent callers for the same path wait for the in-flight parse
// instead of starting their own, and results are never shared across
// different paths. Parse failures are cached (with a short TTL) and returned
// to every caller, so a broken file is not re-parsed by a storm of concurrent
// queries but is retried once it may have been fixed.
func (c *docCache) get(path string) (*openapi3.T, error) {
	c.mu.Lock()
	if e, ok := c.entries[path]; ok && (e.expires.IsZero() || c.now().Before(e.expires)) {
		// An entry exists and is either still being parsed (expires is zero)
		// or has not yet expired - wait for/reuse it.
		c.mu.Unlock()
		<-e.done
		return e.doc, e.err
	}
	// No usable entry - this caller performs the parse while other callers
	// for the same path wait on the entry's done channel.
	e := &docCacheEntry{done: make(chan struct{})}
	c.entries[path] = e
	c.mu.Unlock()

	doc, err := c.load(path)

	c.mu.Lock()
	if err != nil {
		e.err = fmt.Errorf("failed to load file %s: %w", path, err)
		e.expires = c.now().Add(c.failureTTL)
	} else {
		e.doc = doc
		e.expires = c.now().Add(c.successTTL)
	}
	c.mu.Unlock()
	close(e.done)

	return e.doc, e.err
}

// docCacheInstanceLock serialises the get-or-create of the per-connection
// docCache, so concurrent first queries for a connection cannot create two
// caches (which would parse the same file twice).
var docCacheInstanceLock sync.Mutex

// docCacheForConnection returns the document cache for the query's
// connection, creating and storing it in the SDK connection cache on first
// use. The cache is therefore isolated per connection and, within it, per
// file path.
func docCacheForConnection(ctx context.Context, d *plugin.QueryData) *docCache {
	docCacheInstanceLock.Lock()
	defer docCacheInstanceLock.Unlock()

	if d.ConnectionCache != nil {
		if v, ok := d.ConnectionCache.Get(ctx, connectionDocCacheKey); ok {
			if c, ok := v.(*docCache); ok {
				return c
			}
		}
	}

	c := newDocCache()
	if d.ConnectionCache != nil {
		if err := d.ConnectionCache.Set(ctx, connectionDocCacheKey, c); err != nil {
			plugin.Logger(ctx).Warn("docCacheForConnection", "msg", "failed to store document cache in connection cache", "error", err)
		}
	}
	return c
}
