package openapi

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/hashicorp/go-hclog"
	connection_manager "github.com/turbot/steampipe-plugin-sdk/v6/connection"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin/context_key"
)

// testCtx returns a context carrying a logger, as the SDK would provide in
// production (plugin.Logger panics without one).
func testCtx() context.Context {
	return context.WithValue(context.Background(), context_key.Logger, hclog.NewNullLogger())
}

// newTestConnection builds a connection with its own SDK connection cache.
func newTestConnection(t *testing.T, name string, cfg *openAPIConfig) (*plugin.Connection, *connection_manager.ConnectionCache) {
	t.Helper()
	cache, err := connection_manager.NewConnectionCache(name, 100000)
	if err != nil {
		t.Fatalf("failed to create connection cache: %v", err)
	}
	conn := &plugin.Connection{Name: name}
	if cfg != nil {
		conn.SetConfig(*cfg)
	}
	return conn, cache
}

// fakeDoc builds a minimal parsed document with the given title.
func fakeDoc(title string) *openapi3.T {
	return &openapi3.T{OpenAPI: "3.0.0", Info: &openapi3.Info{Title: title}}
}

func TestDocCacheParsesFileOnceUnderConcurrency(t *testing.T) {
	var calls int64
	c := newDocCache()
	c.load = func(path string) (*openapi3.T, error) {
		atomic.AddInt64(&calls, 1)
		// slow the parse down so concurrent callers overlap
		time.Sleep(20 * time.Millisecond)
		return fakeDoc("doc-" + path), nil
	}

	const goroutines = 32
	var wg sync.WaitGroup
	docs := make([]*openapi3.T, goroutines)
	errs := make([]error, goroutines)
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			docs[i], errs[i] = c.get("a.yaml")
		}(i)
	}
	wg.Wait()

	if calls != 1 {
		t.Fatalf("expected the file to be parsed exactly once, got %d parses", calls)
	}
	for i := range docs {
		if errs[i] != nil {
			t.Fatalf("unexpected error from get: %v", errs[i])
		}
		if docs[i] == nil || docs[i].Info.Title != "doc-a.yaml" {
			t.Fatalf("goroutine %d got unexpected doc: %+v", i, docs[i])
		}
	}
}

func TestDocCacheDoesNotMixUpFiles(t *testing.T) {
	c := newDocCache()
	c.load = func(path string) (*openapi3.T, error) {
		time.Sleep(10 * time.Millisecond)
		return fakeDoc("doc-" + path), nil
	}

	const goroutines = 16
	var wg sync.WaitGroup
	errCh := make(chan error, goroutines*2)
	for i := 0; i < goroutines; i++ {
		for _, path := range []string{"a.yaml", "b.yaml"} {
			wg.Add(1)
			go func(path string) {
				defer wg.Done()
				doc, err := c.get(path)
				if err != nil {
					errCh <- err
					return
				}
				// the result for one file must never leak into another file
				if want := "doc-" + path; doc.Info.Title != want {
					errCh <- fmt.Errorf("get(%s) returned doc for %s", path, doc.Info.Title)
				}
			}(path)
		}
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestDocCacheSharesFailureAndRetriesAfterTTL(t *testing.T) {
	var calls int64
	loadErr := errors.New("boom")
	now := time.Now()
	c := newDocCache()
	c.now = func() time.Time { return now }
	c.load = func(path string) (*openapi3.T, error) {
		atomic.AddInt64(&calls, 1)
		time.Sleep(10 * time.Millisecond)
		return nil, loadErr
	}

	// concurrent queries for the same broken file share a single parse attempt
	const goroutines = 16
	var wg sync.WaitGroup
	errs := make([]error, goroutines)
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, errs[i] = c.get("bad.yaml")
		}(i)
	}
	wg.Wait()

	if calls != 1 {
		t.Fatalf("expected the broken file to be parsed exactly once, got %d parses", calls)
	}
	for i, err := range errs {
		if err == nil {
			t.Fatalf("goroutine %d expected an error, got nil", i)
		}
	}

	// within the failure TTL the cached failure is reused
	if _, err := c.get("bad.yaml"); err == nil {
		t.Fatal("expected cached failure to be returned")
	}
	if calls != 1 {
		t.Fatalf("expected no re-parse within failure TTL, got %d parses", calls)
	}

	// after the failure TTL the file is retried (it may have been fixed)
	now = now.Add(docCacheFailureTTL + time.Second)
	if _, err := c.get("bad.yaml"); err == nil {
		t.Fatal("expected error after TTL expiry")
	}
	if calls != 2 {
		t.Fatalf("expected re-parse after failure TTL, got %d parses", calls)
	}
}

func TestDocCacheSuccessDoesNotExpireBeforeTTL(t *testing.T) {
	var calls int64
	now := time.Now()
	c := newDocCache()
	c.now = func() time.Time { return now }
	c.load = func(path string) (*openapi3.T, error) {
		atomic.AddInt64(&calls, 1)
		return fakeDoc("doc"), nil
	}

	if _, err := c.get("a.yaml"); err != nil {
		t.Fatal(err)
	}
	now = now.Add(docCacheFailureTTL * 10)
	if _, err := c.get("a.yaml"); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("successful parse must outlive the failure TTL, got %d parses", calls)
	}
}

func TestDocCacheForConnectionIsolation(t *testing.T) {
	ctx := testCtx()
	connA, cacheA := newTestConnection(t, "conn-a", nil)
	connB, cacheB := newTestConnection(t, "conn-b", nil)
	dA := &plugin.QueryData{Connection: connA, ConnectionCache: cacheA}
	dB := &plugin.QueryData{Connection: connB, ConnectionCache: cacheB}

	c1 := docCacheForConnection(ctx, dA)
	c2 := docCacheForConnection(ctx, dA)
	if c1 != c2 {
		t.Fatal("expected the same cache instance for repeated calls on one connection")
	}
	if c3 := docCacheForConnection(ctx, dB); c3 == c1 {
		t.Fatal("expected different cache instances for different connections")
	}
}
