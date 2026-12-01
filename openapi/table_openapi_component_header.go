package openapi

import (
	"context"

	"github.com/turbot/steampipe-plugin-sdk/v6/grpc/proto"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin/transform"

	"github.com/getkin/kin-openapi/openapi3"
)

//// TABLE DEFINITION

func tableOpenAPIComponentHeader(ctx context.Context) *plugin.Table {
	return &plugin.Table{
		Name:        "openapi_component_header",
		Description: "Components headers object.",
		List: &plugin.ListConfig{
			ParentHydrate: listOpenAPIFiles,
			Hydrate:       listOpenAPIComponentHeaders,
			KeyColumns:    plugin.OptionalColumns([]string{"path"}),
		},
		Columns: []*plugin.Column{
			{Name: "key", Description: "The key used to refer or search the header.", Type: proto.ColumnType_STRING},
			{Name: "name", Description: "The name of the header.", Type: proto.ColumnType_STRING},
			{Name: "location", Description: "The location of the header. Possible values are query, header, path or cookie.", Type: proto.ColumnType_STRING, Transform: transform.FromField("In").NullIfZero()},
			{Name: "description", Description: "A brief description of the header.", Type: proto.ColumnType_STRING},
			{Name: "style", Description: "Describes how the header value will be serialized depending on the type of the header value. Default values (based on value of in): for query - form; for path - simple; for header - simple; for cookie - form.", Type: proto.ColumnType_STRING},
			{Name: "deprecated", Description: "True, if the header is deprecated.", Type: proto.ColumnType_BOOL},
			{Name: "explode", Description: "If true, header values of type array or object generate separate headers for each value of the array or key-value pair of the map.", Type: proto.ColumnType_BOOL},
			{Name: "allow_empty_value", Description: "If true, the header allows an empty value to be set.", Type: proto.ColumnType_BOOL},
			{Name: "allow_reserved", Description: "Determines whether the header value SHOULD allow reserved characters, as defined by RFC3986 (e.g. :/?#[]@!$&'()*+,;=) to be included without percent-encoding. This property only applies to headers with an in value of query. The default value is false.", Type: proto.ColumnType_BOOL},
			{Name: "required", Description: "True, if the header is required.", Type: proto.ColumnType_BOOL},
			{Name: "schema", Description: "The schema of the header.", Type: proto.ColumnType_JSON, Transform: transform.FromField("Schema.Value")},
			{Name: "schema_ref", Description: "The schema reference of the header.", Type: proto.ColumnType_STRING, Transform: transform.FromField("Schema.Ref").Transform(transform.NullIfZeroValue)},
			{Name: "path", Description: "Path to the file.", Type: proto.ColumnType_STRING},
			{Name: "parse_error", Description: "The reason the file failed to parse. Null for files that were parsed successfully - an empty result set for a parsed file means the file does not define this object.", Type: proto.ColumnType_STRING},
		},
	}
}

type openAPIComponentHeader struct {
	Path string
	Key  string
	openapi3.Header
	// ParseError is set (and all other fields left empty) when the file could
	// not be parsed, so a broken file shows up as a single recognisable row
	// instead of failing the whole query.
	ParseError string
}

//// LIST FUNCTION

func listOpenAPIComponentHeaders(ctx context.Context, d *plugin.QueryData, h *plugin.HydrateData) (interface{}, error) {
	// The path comes from a parent hydrate, defaulting to the config paths or
	// available by the optional key column
	path := h.Item.(filePath).Path

	// Get the parsed contents
	doc, err := getDoc(ctx, d, path)
	if err != nil {
		// Do not fail the whole query for a single broken file - stream a
		// recognisable failure row (path and parse_error set, everything else
		// null) so remaining files still produce their rows.
		plugin.Logger(ctx).Warn("openapi_component_header.listOpenAPIComponentHeaders", "parse_error", err, "path", path)
		d.StreamListItem(ctx, openAPIComponentHeader{Path: path, ParseError: err.Error()})
		return nil, nil
	}

	// Return nil, if no headers object defined
	if doc.Components == nil || doc.Components.Headers == nil {
		return nil, nil
	}

	// For each header, scan its arguments
	for k, v := range doc.Components.Headers {
		// Context may get cancelled due to manual cancellation or if the limit has been reached
		if rowsRemaining(ctx, d) == 0 {
			return nil, nil
		}

		d.StreamListItem(ctx, openAPIComponentHeader{Path: path, Key: k, Header: *v.Value})
	}

	return nil, nil
}
