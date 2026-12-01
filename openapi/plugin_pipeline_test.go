package openapi

import (
	"context"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/turbot/steampipe-plugin-sdk/v6/grpc/proto"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
)

// rowCapture collects items streamed by a list function.
type rowCapture struct {
	mu    sync.Mutex
	items []interface{}
}

func (r *rowCapture) stream(_ context.Context, items ...interface{}) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.items = append(r.items, items...)
}

func (r *rowCapture) all() []interface{} {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]interface{}{}, r.items...)
}

// newTestQueryData builds a QueryData with its own connection cache, as the
// SDK would in production. If pathQual is non-empty an equals qual for the
// path column is set.
func newTestQueryData(t *testing.T, connName string, cfg *openAPIConfig, pathQual string) (*plugin.QueryData, *rowCapture) {
	t.Helper()
	conn, cache := newTestConnection(t, connName, cfg)
	rows := &rowCapture{}
	quals := plugin.KeyColumnEqualsQualMap{}
	if pathQual != "" {
		quals["path"] = &proto.QualValue{Value: &proto.QualValue_StringValue{StringValue: pathQual}}
	}
	d := &plugin.QueryData{
		Connection:      conn,
		ConnectionCache: cache,
		EqualsQuals:     quals,
		StreamListItem:  rows.stream,
	}
	return d, rows
}

// stubRowsRemaining replaces the limit/cancellation check for the duration of
// a test. Tests construct QueryData by hand, which has no query status, so the
// real d.RowsRemaining would panic.
func stubRowsRemaining(t *testing.T, f func(ctx context.Context, d *plugin.QueryData) int64) {
	t.Helper()
	orig := rowsRemaining
	rowsRemaining = f
	t.Cleanup(func() { rowsRemaining = orig })
}

// neverExhausted reports that rows may always be streamed.
func neverExhausted(context.Context, *plugin.QueryData) int64 { return 1 }

// tableLists maps every table name to its list function.
var tableLists = map[string]plugin.HydrateFunc{
	"openapi_component_header":          listOpenAPIComponentHeaders,
	"openapi_component_parameter":       listOpenAPIComponentParameters,
	"openapi_component_request_body":    listOpenAPIComponentRequestBodies,
	"openapi_component_response":        listOpenAPIComponentResponses,
	"openapi_component_schema":          listOpenAPIComponentSchemas,
	"openapi_component_security_scheme": listOpenAPIComponentSecuritySchemes,
	"openapi_info":                      listOpenAPIInfo,
	"openapi_path":                      listOpenAPIPaths,
	"openapi_path_request_body":         listOpenAPIPathRequestBodies,
	"openapi_path_response":             listOpenAPIPathResponses,
	"openapi_server":                    listOpenAPIServers,
}

// fieldString reads a string field from a streamed row struct.
func fieldString(t *testing.T, item interface{}, name string) string {
	t.Helper()
	f := reflect.ValueOf(item).FieldByName(name)
	if !f.IsValid() {
		t.Fatalf("row type %T has no field %s", item, name)
	}
	return f.String()
}

// listConfigPaths returns a config scanning the testdata directory.
func listConfigPaths(paths ...string) *openAPIConfig {
	return &openAPIConfig{Paths: paths}
}

func TestListOpenAPIFilesDeduplicatesMatches(t *testing.T) {
	stubRowsRemaining(t, neverExhausted)
	// petstore.yaml is matched by all three path entries
	cfg := listConfigPaths("testdata/*.yaml", "testdata/petstore.yaml", "testdata")
	d, rows := newTestQueryData(t, "dedup", cfg, "")

	if _, err := listOpenAPIFiles(testCtx(), d, nil); err != nil {
		t.Fatalf("listOpenAPIFiles returned error: %v", err)
	}

	counts := map[string]int{}
	for _, item := range rows.all() {
		fp, ok := item.(filePath)
		if !ok {
			t.Fatalf("expected filePath item, got %T", item)
		}
		abs, err := filepath.Abs(fp.Path)
		if err != nil {
			t.Fatal(err)
		}
		counts[filepath.Clean(abs)]++
	}

	wantFiles := []string{"petstore.yaml", "inventory.yaml", "invalid.yaml", "no_components.yaml"}
	if len(counts) != len(wantFiles) {
		t.Fatalf("expected %d distinct files, got %d: %v", len(wantFiles), len(counts), counts)
	}
	for _, name := range wantFiles {
		abs, err := filepath.Abs(filepath.Join("testdata", name))
		if err != nil {
			t.Fatal(err)
		}
		if counts[filepath.Clean(abs)] != 1 {
			t.Fatalf("expected %s to be streamed exactly once, got %d (all: %v)", name, counts[filepath.Clean(abs)], counts)
		}
	}
}

func TestDuplicateMatchProducesRowsOnce(t *testing.T) {
	stubRowsRemaining(t, neverExhausted)
	// overlapping patterns match petstore.yaml three times
	cfg := listConfigPaths("testdata/*.yaml", "testdata/pets*.yaml", "testdata/petstore.yaml")
	d, rows := newTestQueryData(t, "dup-rows", cfg, "")

	runPipeline(t, d, rows, listOpenAPIInfo)

	perFile := map[string]int{}
	for _, item := range rows.all() {
		if info, ok := item.(openAPIInfo); ok {
			abs, err := filepath.Abs(info.Path)
			if err != nil {
				t.Fatal(err)
			}
			perFile[filepath.Clean(abs)]++
		}
	}
	abs, err := filepath.Abs(filepath.Join("testdata", "petstore.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if got := perFile[filepath.Clean(abs)]; got != 1 {
		t.Fatalf("expected exactly one info row for petstore.yaml, got %d (all: %v)", got, perFile)
	}
}

func TestListOpenAPIFilesQualPathSkipsConfig(t *testing.T) {
	stubRowsRemaining(t, neverExhausted)
	// no paths configured at all - if the config were consulted this would error
	d, rows := newTestQueryData(t, "qual", &openAPIConfig{}, "testdata/invalid.yaml")

	if _, err := listOpenAPIFiles(testCtx(), d, nil); err != nil {
		t.Fatalf("listOpenAPIFiles returned error: %v", err)
	}
	items := rows.all()
	if len(items) != 1 {
		t.Fatalf("expected exactly one file, got %d", len(items))
	}
	if got := items[0].(filePath).Path; got != "testdata/invalid.yaml" {
		t.Fatalf("expected the qual path to be streamed verbatim, got %s", got)
	}
}

func TestListOpenAPIFilesRequiresPaths(t *testing.T) {
	stubRowsRemaining(t, neverExhausted)
	d, _ := newTestQueryData(t, "no-paths", &openAPIConfig{}, "")

	if _, err := listOpenAPIFiles(testCtx(), d, nil); err == nil || !strings.Contains(err.Error(), "paths must be configured") {
		t.Fatalf("expected 'paths must be configured' error, got %v", err)
	}
}

// runPipeline streams the files for the query and then runs the table list
// function for each file, mimicking the SDK parent/child hydrate flow.
func runPipeline(t *testing.T, d *plugin.QueryData, rows *rowCapture, list plugin.HydrateFunc) {
	t.Helper()
	ctx := testCtx()
	if _, err := listOpenAPIFiles(ctx, d, nil); err != nil {
		t.Fatalf("listOpenAPIFiles returned error: %v", err)
	}
	var files []filePath
	for _, item := range rows.all() {
		if fp, ok := item.(filePath); ok {
			files = append(files, fp)
		}
	}
	if len(files) == 0 {
		t.Fatal("no files were streamed")
	}
	for _, fp := range files {
		if _, err := list(ctx, d, &plugin.HydrateData{Item: fp}); err != nil {
			t.Fatalf("list function returned error for %s: %v", fp.Path, err)
		}
	}
}

func TestBadFileDoesNotFailBatch(t *testing.T) {
	stubRowsRemaining(t, neverExhausted)
	cfg := listConfigPaths("testdata/petstore.yaml", "testdata/invalid.yaml", "testdata/inventory.yaml")
	d, rows := newTestQueryData(t, "bad-file", cfg, "")

	runPipeline(t, d, rows, listOpenAPIInfo)

	var good, failed []openAPIInfo
	for _, item := range rows.all() {
		info, ok := item.(openAPIInfo)
		if !ok {
			continue
		}
		if info.ParseError != "" {
			failed = append(failed, info)
		} else {
			good = append(good, info)
		}
	}

	// the two valid files still produce their rows
	if len(good) != 2 {
		t.Fatalf("expected 2 rows from valid files, got %d", len(good))
	}
	titles := map[string]bool{}
	for _, info := range good {
		titles[info.Title] = true
	}
	if !titles["Pet Store API"] || !titles["Inventory API"] {
		t.Fatalf("expected rows for both valid files, got %v", titles)
	}

	// the broken file produces exactly one recognisable failure row
	if len(failed) != 1 {
		t.Fatalf("expected exactly 1 failure row, got %d", len(failed))
	}
	f := failed[0]
	if !strings.HasSuffix(filepath.Clean(f.Path), filepath.Join("testdata", "invalid.yaml")) && !strings.HasSuffix(f.Path, "invalid.yaml") {
		t.Fatalf("failure row must carry the file path, got %q", f.Path)
	}
	if f.Title != "" || f.SpecificationVersion != "" {
		t.Fatalf("failure row must leave other columns empty, got %+v", f)
	}
}

func TestAllTablesEmitFailureRowForBadFile(t *testing.T) {
	stubRowsRemaining(t, neverExhausted)
	for table, list := range tableLists {
		t.Run(table, func(t *testing.T) {
			d, rows := newTestQueryData(t, "bad-"+table, listConfigPaths("testdata/invalid.yaml"), "")
			if _, err := list(testCtx(), d, &plugin.HydrateData{Item: filePath{Path: "testdata/invalid.yaml"}}); err != nil {
				t.Fatalf("list returned error: %v", err)
			}
			items := rows.all()
			if len(items) != 1 {
				t.Fatalf("expected exactly one failure row, got %d", len(items))
			}
			if got := fieldString(t, items[0], "ParseError"); got == "" {
				t.Fatal("failure row must set parse_error")
			}
			if got := fieldString(t, items[0], "Path"); got != "testdata/invalid.yaml" {
				t.Fatalf("failure row must carry the file path, got %q", got)
			}
		})
	}
}

func TestValidFileProducesRowsWithoutParseError(t *testing.T) {
	stubRowsRemaining(t, neverExhausted)
	for table, list := range tableLists {
		t.Run(table, func(t *testing.T) {
			d, rows := newTestQueryData(t, "ok-"+table, listConfigPaths("testdata/petstore.yaml"), "")
			if _, err := list(testCtx(), d, &plugin.HydrateData{Item: filePath{Path: "testdata/petstore.yaml"}}); err != nil {
				t.Fatalf("list returned error: %v", err)
			}
			items := rows.all()
			if len(items) == 0 {
				t.Fatal("expected rows for the valid file")
			}
			for _, item := range items {
				if got := fieldString(t, item, "ParseError"); got != "" {
					t.Fatalf("rows for a valid file must not set parse_error, got %q", got)
				}
			}
		})
	}
}

func TestFileWithoutObjectYieldsNoRowsAndNoFailure(t *testing.T) {
	stubRowsRemaining(t, neverExhausted)
	// a valid file that defines no components must produce zero rows (and no
	// failure row), which is distinguishable from a parse failure
	d, rows := newTestQueryData(t, "empty-components", listConfigPaths("testdata/no_components.yaml"), "")
	if _, err := listOpenAPIComponentSchemas(testCtx(), d, &plugin.HydrateData{Item: filePath{Path: "testdata/no_components.yaml"}}); err != nil {
		t.Fatalf("list returned error: %v", err)
	}
	if n := len(rows.all()); n != 0 {
		t.Fatalf("expected no rows for a valid file without schemas, got %d", n)
	}

	// ... while the info table still returns its single normal row
	d2, rows2 := newTestQueryData(t, "empty-components-info", listConfigPaths("testdata/no_components.yaml"), "")
	if _, err := listOpenAPIInfo(testCtx(), d2, &plugin.HydrateData{Item: filePath{Path: "testdata/no_components.yaml"}}); err != nil {
		t.Fatalf("list returned error: %v", err)
	}
	items := rows2.all()
	if len(items) != 1 {
		t.Fatalf("expected one info row, got %d", len(items))
	}
	info := items[0].(openAPIInfo)
	if info.ParseError != "" || info.Title != "Minimal API" {
		t.Fatalf("expected a normal info row, got %+v", info)
	}
}

func TestQualBadFileReturnsOnlyItsFailureRow(t *testing.T) {
	stubRowsRemaining(t, neverExhausted)
	// the config points at valid files, but the qual pins the query to the
	// broken file - only that file may be scanned
	cfg := listConfigPaths("testdata/petstore.yaml", "testdata/inventory.yaml")
	d, rows := newTestQueryData(t, "qual-bad", cfg, "testdata/invalid.yaml")

	runPipeline(t, d, rows, listOpenAPIInfo)

	var infos []openAPIInfo
	for _, item := range rows.all() {
		if info, ok := item.(openAPIInfo); ok {
			infos = append(infos, info)
		}
	}
	if len(infos) != 1 {
		t.Fatalf("expected exactly one row, got %d", len(infos))
	}
	if infos[0].Path != "testdata/invalid.yaml" || infos[0].ParseError == "" {
		t.Fatalf("expected a single failure row for the qual file, got %+v", infos[0])
	}
}

func TestConcurrentQueriesParseFileOnce(t *testing.T) {
	stubRowsRemaining(t, neverExhausted)
	cfg := listConfigPaths("testdata/petstore.yaml")
	d, _ := newTestQueryData(t, "concurrent", cfg, "")
	ctx := testCtx()

	// instrument the connection's document cache with a counting loader
	var calls int64
	cache := docCacheForConnection(ctx, d)
	realLoader := cache.load
	cache.load = func(path string) (*openapi3.T, error) {
		atomic.AddInt64(&calls, 1)
		// slow the parse down so the concurrent queries overlap
		time.Sleep(20 * time.Millisecond)
		return realLoader(path)
	}

	const queries = 8
	var wg sync.WaitGroup
	results := make([][]interface{}, queries)
	errs := make([]error, queries)
	for i := 0; i < queries; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			// each concurrent query gets its own QueryData but shares the connection
			qd, rows := newTestQueryData(t, "concurrent", cfg, "")
			qd.ConnectionCache = d.ConnectionCache
			_, err := listOpenAPIInfo(ctx, qd, &plugin.HydrateData{Item: filePath{Path: "testdata/petstore.yaml"}})
			errs[i] = err
			results[i] = rows.all()
		}(i)
	}
	wg.Wait()

	if calls != 1 {
		t.Fatalf("expected the file to be parsed exactly once across %d concurrent queries, got %d parses", queries, calls)
	}
	for i := range results {
		if errs[i] != nil {
			t.Fatalf("query %d returned error: %v", i, errs[i])
		}
		if len(results[i]) != 1 {
			t.Fatalf("query %d expected 1 row, got %d", i, len(results[i]))
		}
		info := results[i][0].(openAPIInfo)
		if info.Title != "Pet Store API" || info.ParseError != "" {
			t.Fatalf("query %d got unexpected row: %+v", i, info)
		}
	}
}

func TestCancellationStopsRows(t *testing.T) {
	// no rowsRemaining stub: with a cancelled context the real check
	// short-circuits to 0 before any row is streamed
	ctx, cancel := context.WithCancel(testCtx())
	cancel()

	cfg := listConfigPaths("testdata/petstore.yaml", "testdata/inventory.yaml")
	d, rows := newTestQueryData(t, "cancelled", cfg, "")

	if _, err := listOpenAPIFiles(ctx, d, nil); err != nil {
		t.Fatalf("listOpenAPIFiles returned error: %v", err)
	}
	if n := len(rows.all()); n != 0 {
		t.Fatalf("expected no files to be streamed after cancellation, got %d", n)
	}

	d2, rows2 := newTestQueryData(t, "cancelled-2", cfg, "")
	if _, err := listOpenAPIPaths(ctx, d2, &plugin.HydrateData{Item: filePath{Path: "testdata/petstore.yaml"}}); err != nil {
		t.Fatalf("listOpenAPIPaths returned error: %v", err)
	}
	if n := len(rows2.all()); n != 0 {
		t.Fatalf("expected no rows to be streamed after cancellation, got %d", n)
	}
}

func TestRowLimitStopsRows(t *testing.T) {
	// allow exactly two rows to be streamed, then report the limit as reached
	var checks int64
	stubRowsRemaining(t, func(context.Context, *plugin.QueryData) int64 {
		if atomic.AddInt64(&checks, 1) <= 2 {
			return 1
		}
		return 0
	})

	d, rows := newTestQueryData(t, "limited", listConfigPaths("testdata/petstore.yaml"), "")
	if _, err := listOpenAPIPaths(testCtx(), d, &plugin.HydrateData{Item: filePath{Path: "testdata/petstore.yaml"}}); err != nil {
		t.Fatalf("listOpenAPIPaths returned error: %v", err)
	}

	items := rows.all()
	if len(items) != 2 {
		t.Fatalf("expected streaming to stop after 2 rows, got %d", len(items))
	}
	// rows produced before the limit must be complete
	for _, item := range items {
		p := item.(openAPIPath)
		if p.ApiPath == "" || p.Method == "" || p.Operation == nil {
			t.Fatalf("row streamed before the limit is incomplete: %+v", p)
		}
	}
}
