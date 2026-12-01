package openapi

import (
	"context"
	p "path"
	"strings"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/turbot/steampipe-plugin-sdk/v6/grpc/proto"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin/transform"
)

//// TABLE DEFINITION

func tableOpenAPIPathResponse(ctx context.Context) *plugin.Table {
	return &plugin.Table{
		Name:        "openapi_path_response",
		Description: "Path response object.",
		List: &plugin.ListConfig{
			ParentHydrate: listOpenAPIFiles,
			Hydrate:       listOpenAPIPathResponses,
			KeyColumns:    plugin.OptionalColumns([]string{"path"}),
		},
		Columns: []*plugin.Column{
			{Name: "api_path", Description: "The key of the response object definition.", Type: proto.ColumnType_STRING},
			{Name: "api_method", Description: "Specifies the HTTP method.", Type: proto.ColumnType_STRING},
			{Name: "response_status", Description: "The key of the response object definition.", Type: proto.ColumnType_STRING},
			{Name: "response_ref", Description: "The reference to the components response object.", Type: proto.ColumnType_STRING},
			{Name: "content", Description: "A map containing descriptions of potential response payloads.", Type: proto.ColumnType_JSON},
			{Name: "headers", Description: "Maps a header name to its definition.", Type: proto.ColumnType_JSON, Transform: transform.FromField("Raw.Headers")},
			{Name: "links", Description: "A map of operations links that can be followed from the response.", Type: proto.ColumnType_JSON, Transform: transform.FromField("Raw.Links")},
			{Name: "description", Description: "A description of the response.", Type: proto.ColumnType_STRING},
			{Name: "path", Description: "Path to the file.", Type: proto.ColumnType_STRING},
			{Name: "parse_error", Description: "The reason the file failed to parse. Null for files that were parsed successfully - an empty result set for a parsed file means the file does not define this object.", Type: proto.ColumnType_STRING},
		},
	}
}

type openAPIPathResponse struct {
	Path           string
	ApiPath        string
	ApiMethod      string
	ResponseStatus string
	ResponseRef    string
	Content        []map[string]interface{}
	Description    string
	Raw            openapi3.Response
	// ParseError is set (and all other fields left empty) when the file could
	// not be parsed, so a broken file shows up as a single recognisable row
	// instead of failing the whole query.
	ParseError string
}

//// LIST FUNCTION

func listOpenAPIPathResponses(ctx context.Context, d *plugin.QueryData, h *plugin.HydrateData) (interface{}, error) {
	// The path comes from a parent hydrate, defaulting to the config paths or
	// available by the optional key column
	path := h.Item.(filePath).Path

	// Get the parsed contents
	doc, err := getDoc(ctx, d, path)
	if err != nil {
		// Do not fail the whole query for a single broken file - stream a
		// recognisable failure row (path and parse_error set, everything else
		// null) so remaining files still produce their rows.
		plugin.Logger(ctx).Warn("openapi_path_response.listOpenAPIPathResponses", "parse_error", err, "path", path)
		d.StreamListItem(ctx, openAPIPathResponse{Path: path, ParseError: err.Error()})
		return nil, nil
	}

	// For each path, scan its response object arguments
	for apiPath, item := range doc.Paths {
		for _, op := range OperationTypes {
			operation := getOperationInfoByType(op, item)

			// Skip if no method defined
			if operation == nil {
				continue
			}

			for responseStatus, response := range operation.Responses {
				// Context may get cancelled due to manual cancellation or if the limit has been reached
				if rowsRemaining(ctx, d) == 0 {
					return nil, nil
				}

				responseObject := openAPIPathResponse{
					Path:           path,
					ApiPath:        p.Join(apiPath, op),
					ApiMethod:      strings.ToUpper(op),
					ResponseStatus: responseStatus,
					Description:    *response.Value.Description,
					ResponseRef:    response.Ref,
				}

				for header, content := range response.Value.Content {
					var schema interface{}
					if content.Schema.Ref != "" {
						schema = content.Schema.Ref
					} else {
						schema = content.Schema
					}
					responseObject.Content = append(responseObject.Content, map[string]interface{}{
						"contentType": header,
						"examples":    content.Examples,
						"schema":      schema,
						"schemaType":  content.Schema.Value.Type,
					})
				}
				responseObject.Raw = *response.Value

				d.StreamListItem(ctx, responseObject)
			}
		}
	}

	return nil, nil
}
