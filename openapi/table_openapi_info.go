package openapi

import (
	"context"

	"github.com/turbot/steampipe-plugin-sdk/v6/grpc/proto"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"

	"github.com/getkin/kin-openapi/openapi3"
)

//// TABLE DEFINITION

func tableOpenAPIInfo(ctx context.Context) *plugin.Table {
	return &plugin.Table{
		Name:        "openapi_info",
		Description: "Info object specified in OpenAPI specification file.",
		List: &plugin.ListConfig{
			ParentHydrate: listOpenAPIFiles,
			Hydrate:       listOpenAPIInfo,
			KeyColumns:    plugin.OptionalColumns([]string{"path"}),
		},
		Columns: []*plugin.Column{
			{Name: "title", Description: "The title of the API.", Type: proto.ColumnType_STRING},
			{Name: "description", Description: "A description of the API.", Type: proto.ColumnType_STRING},
			{Name: "version", Description: "The version of the OpenAPI document.", Type: proto.ColumnType_STRING},
			{Name: "terms_of_service", Description: "A URL to the Terms of Service for the API.", Type: proto.ColumnType_STRING},
			{Name: "contact", Description: "The contact information for the exposed API.", Type: proto.ColumnType_JSON},
			{Name: "license", Description: "The license information for the exposed API.", Type: proto.ColumnType_JSON},
			{Name: "specification_version", Description: "The version of the OpenAPI specification.", Type: proto.ColumnType_STRING},
			{Name: "path", Description: "Path to the file.", Type: proto.ColumnType_STRING},
			{Name: "parse_error", Description: "The reason the file failed to parse. Null for files that were parsed successfully - an empty result set for a parsed file means the file does not define this object.", Type: proto.ColumnType_STRING},
		},
	}
}

type openAPIInfo struct {
	Path                 string
	SpecificationVersion string
	openapi3.Info
	// ParseError is set (and all other fields left empty) when the file could
	// not be parsed, so a broken file shows up as a single recognisable row
	// instead of failing the whole query.
	ParseError string
}

//// LIST FUNCTION

func listOpenAPIInfo(ctx context.Context, d *plugin.QueryData, h *plugin.HydrateData) (interface{}, error) {
	// The path comes from a parent hydrate, defaulting to the config paths or
	// available by the optional key column
	path := h.Item.(filePath).Path

	// Get the parsed contents
	doc, err := getDoc(ctx, d, path)
	if err != nil {
		// Do not fail the whole query for a single broken file - stream a
		// recognisable failure row (path and parse_error set, everything else
		// null) so remaining files still produce their rows.
		plugin.Logger(ctx).Warn("openapi_info.listOpenAPIInfo", "parse_error", err, "path", path)
		d.StreamListItem(ctx, openAPIInfo{Path: path, ParseError: err.Error()})
		return nil, nil
	}

	// Context may get cancelled due to manual cancellation or if the limit has been reached
	if rowsRemaining(ctx, d) == 0 {
		return nil, nil
	}

	d.StreamListItem(ctx, openAPIInfo{Path: path, SpecificationVersion: doc.OpenAPI, Info: *doc.Info})

	return nil, nil
}
