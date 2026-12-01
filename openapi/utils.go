package openapi

import (
	"context"
	"errors"
	"path/filepath"

	"github.com/getkin/kin-openapi/openapi3"
	filehelpers "github.com/turbot/go-kit/files"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
)

var OperationTypes = []string{"connect", "delete", "get", "head", "options", "patch", "post", "put", "trace"}

type filePath struct {
	Path string
}

// rowsRemaining reports how many more rows may be streamed for the query; the
// query is done when it returns 0 (row limit reached or context cancelled).
// It is a variable so tests driving the list functions with a hand-built
// plugin.QueryData can substitute a fake limit/cancellation check.
var rowsRemaining = func(ctx context.Context, d *plugin.QueryData) int64 {
	return d.RowsRemaining(ctx)
}

func listOpenAPIFiles(ctx context.Context, d *plugin.QueryData, _ *plugin.HydrateData) (interface{}, error) {
	// #1 - Path via qual

	// If the path was requested through qualifier then match it exactly. Globs
	// are not supported in this context since the output value for the column
	// will never match the requested value. Only this file is scanned - the
	// configured paths are not touched.
	quals := d.EqualsQuals
	if quals["path"] != nil {
		d.StreamListItem(ctx, filePath{Path: quals["path"].GetStringValue()})
		return nil, nil
	}

	// #2 - paths in config

	// Glob paths in config
	// Fail if no paths are specified
	openAPIConfig := GetConfig(d.Connection)
	if openAPIConfig.Paths == nil {
		return nil, errors.New("paths must be configured")
	}

	// Multiple glob patterns may match the same file. Track the files that
	// have already been streamed so that each file is parsed and returned
	// only once per query.
	seen := make(map[string]struct{})
	for _, i := range openAPIConfig.Paths {

		// List the files in the given source directory
		files, err := resolveSourceFiles(ctx, d, i)
		if err != nil {
			return nil, err
		}

		for _, f := range files {

			// Ignore directories
			if filehelpers.DirectoryExists(f) {
				continue
			}

			// Normalise to an absolute, cleaned path for the duplicate check
			// so the same file matched through different globs (or path
			// separators) is only streamed once
			key, err := filepath.Abs(f)
			if err != nil {
				key = f
			}
			key = filepath.Clean(key)
			if _, ok := seen[key]; ok {
				continue
			}
			seen[key] = struct{}{}

			// Stop if the query was cancelled or the row limit was reached
			if rowsRemaining(ctx, d) == 0 {
				return nil, nil
			}
			d.StreamListItem(ctx, filePath{Path: f})
		}
	}

	return nil, nil
}

// getDoc returns the parsed contents of the specified file. The parse result
// (including failures) is cached per connection and per file path, so a file
// is parsed at most once even when queries run concurrently, and results are
// never shared between different files or connections.
func getDoc(ctx context.Context, d *plugin.QueryData, path string) (*openapi3.T, error) {
	return docCacheForConnection(ctx, d).get(path)
}
