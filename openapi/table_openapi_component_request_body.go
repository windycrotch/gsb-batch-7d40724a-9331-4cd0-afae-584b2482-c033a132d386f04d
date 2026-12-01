package openapi

import (
	"context"

	"github.com/turbot/steampipe-plugin-sdk/v6/grpc/proto"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"

	"github.com/getkin/kin-openapi/openapi3"
)

//// TABLE DEFINITION

func tableOpenAPIComponentRequestBody(ctx context.Context) *plugin.Table {
	return &plugin.Table{
		Name:        "openapi_component_request_body",
		Description: "Components request body object.",
		List: &plugin.ListConfig{
			ParentHydrate: listOpenAPIFiles,
			Hydrate:       listOpenAPIComponentRequestBodies,
			KeyColumns:    plugin.OptionalColumns([]string{"path"}),
		},
		Columns: []*plugin.Column{
			{Name: "key", Description: "The key used to refer or search the request body.", Type: proto.ColumnType_STRING},
			{Name: "description", Description: "A brief description of the request body.", Type: proto.ColumnType_STRING},
			{Name: "required", Description: "True, if the request body is required.", Type: proto.ColumnType_BOOL},
			{Name: "content", Description: "The content of the request body.", Type: proto.ColumnType_JSON},
			{Name: "path", Description: "Path to the file.", Type: proto.ColumnType_STRING},
			{Name: "parse_error", Description: "The reason the file failed to parse. Null for files that were parsed successfully - an empty result set for a parsed file means the file does not define this object.", Type: proto.ColumnType_STRING},
		},
	}
}

type openAPIComponentRequestBody struct {
	Path    string
	Key     string
	Content []map[string]interface{}
	Raw     openapi3.RequestBody
	// ParseError is set (and all other fields left empty) when the file could
	// not be parsed, so a broken file shows up as a single recognisable row
	// instead of failing the whole query.
	ParseError string
}

//// LIST FUNCTION

func listOpenAPIComponentRequestBodies(ctx context.Context, d *plugin.QueryData, h *plugin.HydrateData) (interface{}, error) {
	// The path comes from a parent hydrate, defaulting to the config paths or
	// available by the optional key column
	path := h.Item.(filePath).Path

	doc, err := getDoc(ctx, d, path)
	if err != nil {
		// Do not fail the whole query for a single broken file - stream a
		// recognisable failure row (path and parse_error set, everything else
		// null) so remaining files still produce their rows.
		plugin.Logger(ctx).Warn("openapi_component_request_body.listOpenAPIComponentRequestBodies", "parse_error", err, "path", path)
		d.StreamListItem(ctx, openAPIComponentRequestBody{Path: path, ParseError: err.Error()})
		return nil, nil
	}

	// Return nil, if no request bodies object defined
	if doc.Components == nil || doc.Components.RequestBodies == nil {
		return nil, nil
	}

	// For each request body, scan its arguments
	for k, v := range doc.Components.RequestBodies {
		// Context may get cancelled due to manual cancellation or if the limit has been reached
		if rowsRemaining(ctx, d) == 0 {
			return nil, nil
		}

		requestBodyObject := openAPIComponentRequestBody{
			Path: path,
			Key:  k,
		}

		for header, content := range v.Value.Content {
			requestBodyObject.Content = append(requestBodyObject.Content, map[string]interface{}{
				"contentType": header,
				"examples":    content.Examples,
				"schema":      content.Schema,
				"schemaType":  content.Schema.Value.Type,
				"encoding":    content.Encoding,
			})
		}
		requestBodyObject.Raw = *v.Value
		d.StreamListItem(ctx, requestBodyObject)
	}

	return nil, nil
}
