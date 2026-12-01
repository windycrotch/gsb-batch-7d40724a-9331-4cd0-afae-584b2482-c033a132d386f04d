package openapi

import (
	"context"

	"github.com/turbot/steampipe-plugin-sdk/v6/grpc/proto"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin/transform"

	"github.com/getkin/kin-openapi/openapi3"
)

//// TABLE DEFINITION

func tableOpenAPIComponentParameter(ctx context.Context) *plugin.Table {
	return &plugin.Table{
		Name:        "openapi_component_parameter",
		Description: "Components parameter object.",
		List: &plugin.ListConfig{
			ParentHydrate: listOpenAPIFiles,
			Hydrate:       listOpenAPIComponentParameters,
			KeyColumns:    plugin.OptionalColumns([]string{"path"}),
		},
		Columns: []*plugin.Column{
			{Name: "key", Description: "The key used to refer or search the parameter.", Type: proto.ColumnType_STRING},
			{Name: "name", Description: "The name of the parameter.", Type: proto.ColumnType_STRING},
			{Name: "location", Description: "The location of the parameter. Possible values are query, header, path or cookie.", Type: proto.ColumnType_STRING, Transform: transform.FromField("In")},
			{Name: "description", Description: "A brief description of the parameter.", Type: proto.ColumnType_STRING},
			{Name: "style", Description: "Describes how the parameter value will be serialized depending on the type of the parameter value. Default values (based on value of in): for query - form; for path - simple; for header - simple; for cookie - form.", Type: proto.ColumnType_STRING},
			{Name: "deprecated", Description: "True, if the parameter is deprecated.", Type: proto.ColumnType_BOOL},
			{Name: "explode", Description: "If true, parameter values of type array or object generate separate parameters for each value of the array or key-value pair of the map.", Type: proto.ColumnType_BOOL},
			{Name: "allow_empty_value", Description: "If true, an empty value can be set to the parameter.", Type: proto.ColumnType_BOOL},
			{Name: "allow_reserved", Description: "Determines whether the parameter value should allow reserved characters, as defined by RFC3986 (e.g. :/?#[]@!$&'()*+,;=) to be included without percent-encoding. This property only applies to parameters with an in value of query. The default value is false.", Type: proto.ColumnType_BOOL},
			{Name: "required", Description: "True, if the parameter is required.", Type: proto.ColumnType_BOOL},
			{Name: "schema", Description: "The schema of the parameter.", Type: proto.ColumnType_JSON, Transform: transform.FromField("Schema.Value")},
			{Name: "schema_ref", Description: "The schema reference of the parameter.", Type: proto.ColumnType_STRING, Transform: transform.FromField("Schema.Ref").Transform(transform.NullIfZeroValue)},
			{Name: "path", Description: "Path to the file.", Type: proto.ColumnType_STRING},
			{Name: "parse_error", Description: "The reason the file failed to parse. Null for files that were parsed successfully - an empty result set for a parsed file means the file does not define this object.", Type: proto.ColumnType_STRING},
		},
	}
}

type openAPIComponentParameter struct {
	Path string
	Key  string
	openapi3.Parameter
	// ParseError is set (and all other fields left empty) when the file could
	// not be parsed, so a broken file shows up as a single recognisable row
	// instead of failing the whole query.
	ParseError string
}

//// LIST FUNCTION

func listOpenAPIComponentParameters(ctx context.Context, d *plugin.QueryData, h *plugin.HydrateData) (interface{}, error) {
	// The path comes from a parent hydrate, defaulting to the config paths or
	// available by the optional key column
	path := h.Item.(filePath).Path

	// Get the parsed contents
	doc, err := getDoc(ctx, d, path)
	if err != nil {
		// Do not fail the whole query for a single broken file - stream a
		// recognisable failure row (path and parse_error set, everything else
		// null) so remaining files still produce their rows.
		plugin.Logger(ctx).Warn("openapi_component_parameter.listOpenAPIComponentParameters", "parse_error", err, "path", path)
		d.StreamListItem(ctx, openAPIComponentParameter{Path: path, ParseError: err.Error()})
		return nil, nil
	}

	// Return nil, if no parameters object defined
	if doc.Components == nil || doc.Components.Parameters == nil {
		return nil, nil
	}

	// For each parameter, scan its arguments
	for k, v := range doc.Components.Parameters {
		// Context may get cancelled due to manual cancellation or if the limit has been reached
		if rowsRemaining(ctx, d) == 0 {
			return nil, nil
		}

		d.StreamListItem(ctx, openAPIComponentParameter{Path: path, Key: k, Parameter: *v.Value})
	}

	return nil, nil
}
