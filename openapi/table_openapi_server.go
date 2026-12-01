package openapi

import (
	"context"

	"github.com/turbot/steampipe-plugin-sdk/v6/grpc/proto"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin/transform"

	"github.com/getkin/kin-openapi/openapi3"
)

//// TABLE DEFINITION

func tableOpenAPIServer(ctx context.Context) *plugin.Table {
	return &plugin.Table{
		Name:        "openapi_server",
		Description: "Server object specified in OpenAPI specification file.",
		List: &plugin.ListConfig{
			ParentHydrate: listOpenAPIFiles,
			Hydrate:       listOpenAPIServers,
			KeyColumns:    plugin.OptionalColumns([]string{"path"}),
		},
		Columns: []*plugin.Column{
			{Name: "url", Description: "A URL to the target host.", Type: proto.ColumnType_STRING, Transform: transform.FromField("URL")},
			{Name: "description", Description: "An optional string describing the host designated by the URL.", Type: proto.ColumnType_STRING},
			{Name: "variables", Description: "A map between a variable name and its value, used for substitution in the server's URL template.", Type: proto.ColumnType_JSON},
			{Name: "path", Description: "Path to the file.", Type: proto.ColumnType_STRING},
			{Name: "parse_error", Description: "The reason the file failed to parse. Null for files that were parsed successfully - an empty result set for a parsed file means the file does not define this object.", Type: proto.ColumnType_STRING},
		},
	}
}

type openAPIServer struct {
	Path string
	openapi3.Server
	// ParseError is set (and all other fields left empty) when the file could
	// not be parsed, so a broken file shows up as a single recognisable row
	// instead of failing the whole query.
	ParseError string
}

//// LIST FUNCTION

func listOpenAPIServers(ctx context.Context, d *plugin.QueryData, h *plugin.HydrateData) (interface{}, error) {
	// The path comes from a parent hydrate, defaulting to the config paths or
	// available by the optional key column
	path := h.Item.(filePath).Path

	// Get the parsed contents
	doc, err := getDoc(ctx, d, path)
	if err != nil {
		// Do not fail the whole query for a single broken file - stream a
		// recognisable failure row (path and parse_error set, everything else
		// null) so remaining files still produce their rows.
		plugin.Logger(ctx).Warn("openapi_server.listOpenAPIServers", "parse_error", err, "path", path)
		d.StreamListItem(ctx, openAPIServer{Path: path, ParseError: err.Error()})
		return nil, nil
	}

	// For each server, scan its arguments
	for _, server := range doc.Servers {
		// Context may get cancelled due to manual cancellation or if the limit has been reached
		if rowsRemaining(ctx, d) == 0 {
			return nil, nil
		}

		d.StreamListItem(ctx, openAPIServer{Path: path, Server: *server})
	}

	return nil, nil
}
