// Package v0 holds the wire message types for the LookingGlassService.
//
// The upstream repository generates these with protoc-gen-go from a .proto
// schema that is not part of this source snapshot. To keep the rest of the
// module compiling and wire-compatible, the descriptors are built here at
// package init with the protobuf descriptor APIs and each public type is a
// thin named wrapper around [dynamicpb.Message] exposing the same field
// names and Get helpers the generated code would provide. The field numbers
// follow the stable order of the original schema; see messages.pb.go for
// the complete field catalogue.
package v0

import (
	"strings"
	"sync"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

const (
	filePath    = "lookingglass/v0/lookingglass.proto"
	filePackage = "lookingglass.v0"
)

// field kinds mapped onto descriptor enum values for compact schema code.
const (
	typeDouble    = descriptorpb.FieldDescriptorProto_TYPE_DOUBLE
	typeFloat     = descriptorpb.FieldDescriptorProto_TYPE_FLOAT
	typeInt64     = descriptorpb.FieldDescriptorProto_TYPE_INT64
	typeUint64    = descriptorpb.FieldDescriptorProto_TYPE_UINT64
	typeUint32    = descriptorpb.FieldDescriptorProto_TYPE_UINT32
	typeInt32     = descriptorpb.FieldDescriptorProto_TYPE_INT32
	typeBool      = descriptorpb.FieldDescriptorProto_TYPE_BOOL
	typeString    = descriptorpb.FieldDescriptorProto_TYPE_STRING
	typeMessage   = descriptorpb.FieldDescriptorProto_TYPE_MESSAGE
	typeEnum      = descriptorpb.FieldDescriptorProto_TYPE_ENUM
	labelOptional = descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL
	labelRepeated = descriptorpb.FieldDescriptorProto_LABEL_REPEATED
)

// field describes one message field in the local schema.
type field struct {
	name     string
	number   int32
	kind     descriptorpb.FieldDescriptorProto_Type
	label    descriptorpb.FieldDescriptorProto_Label
	typeName string // fully-qualified message/enum name, empty for scalars
}

// enumValue is one member of a wire enum.
type enumValue struct {
	name   string
	number int32
}

var (
	enumParserKind  = filePackage + ".ParserKind"
	enumParseStatus = filePackage + ".ParseStatus"
	enumPeerQuery   = filePackage + ".PeerRouteQueryType"
	msgTimestamp    = ".google.protobuf.Timestamp"
	msgEmpty        = ".google.protobuf.Empty"
)

// schema enumerates every message and enum the service compiles against.
// Field numbers are part of the wire contract and must stay stable.
var schema = struct {
	messages map[string][]field
	enums    map[string][]enumValue
}{
	messages: map[string][]field{
		"GetInfoResponse": {
			{name: "hostname", number: 1, kind: typeString, label: labelOptional},
			{name: "version", number: 2, kind: typeString, label: labelOptional},
		},
		"GetRoutersRequest": {
			{name: "limit", number: 1, kind: typeUint64, label: labelOptional},
			{name: "page_token", number: 2, kind: typeUint64, label: labelOptional},
		},
		"RouterHealth": {
			{name: "healthy", number: 1, kind: typeBool, label: labelOptional},
			{name: "timestamp", number: 2, kind: typeMessage, label: labelOptional, typeName: msgTimestamp},
		},
		"Router": {
			{name: "name", number: 1, kind: typeString, label: labelOptional},
			{name: "location", number: 2, kind: typeString, label: labelOptional},
			{name: "id", number: 3, kind: typeInt64, label: labelOptional},
			{name: "health", number: 4, kind: typeMessage, label: labelOptional, typeName: "." + filePackage + ".RouterHealth"},
			{name: "bmp_active", number: 5, kind: typeBool, label: labelOptional},
		},
		"GetRoutersResponse": {
			{name: "routers", number: 1, kind: typeMessage, label: labelRepeated, typeName: "." + filePackage + ".Router"},
			{name: "next_page", number: 2, kind: typeUint64, label: labelOptional},
		},
		"PingRequest": {
			{name: "router_id", number: 1, kind: typeInt64, label: labelOptional},
			{name: "target", number: 2, kind: typeString, label: labelOptional},
		},
		"PingStats": {
			{name: "target", number: 1, kind: typeString, label: labelOptional},
			{name: "source", number: 2, kind: typeString, label: labelOptional},
			{name: "packets_sent", number: 3, kind: typeUint64, label: labelOptional},
			{name: "packets_received", number: 4, kind: typeUint64, label: labelOptional},
			{name: "loss_pct", number: 5, kind: typeFloat, label: labelOptional},
			{name: "rtt_min_ms", number: 6, kind: typeFloat, label: labelOptional},
			{name: "rtt_avg_ms", number: 7, kind: typeFloat, label: labelOptional},
			{name: "rtt_max_ms", number: 8, kind: typeFloat, label: labelOptional},
			{name: "rtt_mdev_ms", number: 9, kind: typeFloat, label: labelOptional},
		},
		"PingResponse": {
			{name: "result", number: 1, kind: typeString, label: labelOptional},
			{name: "timestamp", number: 2, kind: typeMessage, label: labelOptional, typeName: msgTimestamp},
			{name: "parsed", number: 3, kind: typeMessage, label: labelOptional, typeName: "." + filePackage + ".PingStats"},
			{name: "parser_kind", number: 4, kind: typeEnum, label: labelOptional, typeName: enumParserKind},
			{name: "parse_status", number: 5, kind: typeEnum, label: labelOptional, typeName: enumParseStatus},
		},
		"TracerouteProbe": {
			{name: "hostname", number: 1, kind: typeString, label: labelOptional},
			{name: "ip", number: 2, kind: typeString, label: labelOptional},
			{name: "rtt_ms", number: 3, kind: typeFloat, label: labelOptional},
			{name: "asn", number: 4, kind: typeUint64, label: labelOptional},
		},
		"TracerouteHop": {
			{name: "ttl", number: 1, kind: typeUint64, label: labelOptional},
			{name: "probes", number: 2, kind: typeMessage, label: labelRepeated, typeName: "." + filePackage + ".TracerouteProbe"},
		},
		"TracerouteParsed": {
			{name: "target", number: 1, kind: typeString, label: labelOptional},
			{name: "source", number: 2, kind: typeString, label: labelOptional},
			{name: "hops", number: 3, kind: typeMessage, label: labelRepeated, typeName: "." + filePackage + ".TracerouteHop"},
		},
		"TracerouteRequest": {
			{name: "router_id", number: 1, kind: typeInt64, label: labelOptional},
			{name: "target", number: 2, kind: typeString, label: labelOptional},
		},
		"TracerouteResponse": {
			{name: "result", number: 1, kind: typeString, label: labelOptional},
			{name: "timestamp", number: 2, kind: typeMessage, label: labelOptional, typeName: msgTimestamp},
			{name: "parsed", number: 3, kind: typeMessage, label: labelOptional, typeName: "." + filePackage + ".TracerouteParsed"},
			{name: "parser_kind", number: 4, kind: typeEnum, label: labelOptional, typeName: enumParserKind},
			{name: "parse_status", number: 5, kind: typeEnum, label: labelOptional, typeName: enumParseStatus},
		},
		"BGPSummaryRequest": {
			{name: "router_id", number: 1, kind: typeInt64, label: labelOptional},
		},
		"BGPPeer": {
			{name: "peer_ip", number: 1, kind: typeString, label: labelOptional},
			{name: "peer_asn", number: 2, kind: typeUint64, label: labelOptional},
			{name: "description", number: 3, kind: typeString, label: labelOptional},
			{name: "state", number: 4, kind: typeString, label: labelOptional},
			{name: "state_detail", number: 5, kind: typeString, label: labelOptional},
			{name: "uptime_seconds", number: 6, kind: typeUint64, label: labelOptional},
			{name: "prefixes_received", number: 7, kind: typeUint64, label: labelOptional},
			{name: "prefixes_accepted", number: 8, kind: typeUint64, label: labelOptional},
			{name: "prefixes_sent", number: 9, kind: typeUint64, label: labelOptional},
			{name: "address_family", number: 10, kind: typeString, label: labelOptional},
		},
		"BGPSummaryParsed": {
			{name: "router_id", number: 1, kind: typeString, label: labelOptional},
			{name: "local_asn", number: 2, kind: typeUint64, label: labelOptional},
			{name: "peers", number: 3, kind: typeMessage, label: labelRepeated, typeName: "." + filePackage + ".BGPPeer"},
		},
		"BGPSummaryResponse": {
			{name: "result", number: 1, kind: typeString, label: labelOptional},
			{name: "timestamp", number: 2, kind: typeMessage, label: labelOptional, typeName: msgTimestamp},
			{name: "parsed", number: 3, kind: typeMessage, label: labelOptional, typeName: "." + filePackage + ".BGPSummaryParsed"},
			{name: "parser_kind", number: 4, kind: typeEnum, label: labelOptional, typeName: enumParserKind},
			{name: "parse_status", number: 5, kind: typeEnum, label: labelOptional, typeName: enumParseStatus},
		},
		"BGPRouteRequest": {
			{name: "router_id", number: 1, kind: typeInt64, label: labelOptional},
			{name: "target", number: 2, kind: typeString, label: labelOptional},
		},
		"BGPPath": {
			{name: "prefix", number: 1, kind: typeString, label: labelOptional},
			{name: "as_path", number: 2, kind: typeUint32, label: labelRepeated},
			{name: "nexthop", number: 3, kind: typeString, label: labelOptional},
			{name: "communities", number: 4, kind: typeString, label: labelRepeated},
			{name: "large_communities", number: 5, kind: typeString, label: labelRepeated},
			{name: "origin", number: 6, kind: typeString, label: labelOptional},
			{name: "local_pref", number: 7, kind: typeUint64, label: labelOptional},
			{name: "med", number: 8, kind: typeUint64, label: labelOptional},
			{name: "best", number: 9, kind: typeBool, label: labelOptional},
			{name: "peer_ip", number: 10, kind: typeString, label: labelOptional},
			{name: "peer_asn", number: 11, kind: typeUint64, label: labelOptional},
			{name: "age_seconds", number: 12, kind: typeUint64, label: labelOptional},
		},
		"BGPPaths": {
			{name: "paths", number: 1, kind: typeMessage, label: labelRepeated, typeName: "." + filePackage + ".BGPPath"},
		},
		"BGPRouteResponse": {
			{name: "result", number: 1, kind: typeString, label: labelOptional},
			{name: "timestamp", number: 2, kind: typeMessage, label: labelOptional, typeName: msgTimestamp},
			{name: "parsed", number: 3, kind: typeMessage, label: labelOptional, typeName: "." + filePackage + ".BGPPaths"},
			{name: "parser_kind", number: 4, kind: typeEnum, label: labelOptional, typeName: enumParserKind},
			{name: "parse_status", number: 5, kind: typeEnum, label: labelOptional, typeName: enumParseStatus},
		},
		"BGPCommunity": {
			{name: "asn", number: 1, kind: typeInt32, label: labelOptional},
			{name: "value", number: 2, kind: typeInt32, label: labelOptional},
		},
		"BGPCommunityRequest": {
			{name: "router_id", number: 1, kind: typeInt64, label: labelOptional},
			{name: "community", number: 2, kind: typeMessage, label: labelOptional, typeName: "." + filePackage + ".BGPCommunity"},
		},
		"BGPCommunityResponse": {
			{name: "result", number: 1, kind: typeString, label: labelOptional},
			{name: "timestamp", number: 2, kind: typeMessage, label: labelOptional, typeName: msgTimestamp},
			{name: "parsed", number: 3, kind: typeMessage, label: labelOptional, typeName: "." + filePackage + ".BGPPaths"},
			{name: "parser_kind", number: 4, kind: typeEnum, label: labelOptional, typeName: enumParserKind},
			{name: "parse_status", number: 5, kind: typeEnum, label: labelOptional, typeName: enumParseStatus},
		},
		"BGPLargeCommunity": {
			{name: "global_admin", number: 1, kind: typeUint64, label: labelOptional},
			{name: "local_data1", number: 2, kind: typeUint64, label: labelOptional},
			{name: "local_data2", number: 3, kind: typeUint64, label: labelOptional},
		},
		"BGPLargeCommunityRequest": {
			{name: "router_id", number: 1, kind: typeInt64, label: labelOptional},
			{name: "community", number: 2, kind: typeMessage, label: labelOptional, typeName: "." + filePackage + ".BGPLargeCommunity"},
		},
		"BGPLargeCommunityResponse": {
			{name: "result", number: 1, kind: typeString, label: labelOptional},
			{name: "timestamp", number: 2, kind: typeMessage, label: labelOptional, typeName: msgTimestamp},
			{name: "parsed", number: 3, kind: typeMessage, label: labelOptional, typeName: "." + filePackage + ".BGPPaths"},
			{name: "parser_kind", number: 4, kind: typeEnum, label: labelOptional, typeName: enumParserKind},
			{name: "parse_status", number: 5, kind: typeEnum, label: labelOptional, typeName: enumParseStatus},
		},
		"BGPASPathRequest": {
			{name: "router_id", number: 1, kind: typeInt64, label: labelOptional},
			{name: "pattern", number: 2, kind: typeString, label: labelOptional},
		},
		"BGPASPathResponse": {
			{name: "result", number: 1, kind: typeString, label: labelOptional},
			{name: "timestamp", number: 2, kind: typeMessage, label: labelOptional, typeName: msgTimestamp},
			{name: "parsed", number: 3, kind: typeMessage, label: labelOptional, typeName: "." + filePackage + ".BGPPaths"},
			{name: "parser_kind", number: 4, kind: typeEnum, label: labelOptional, typeName: enumParserKind},
			{name: "parse_status", number: 5, kind: typeEnum, label: labelOptional, typeName: enumParseStatus},
		},
		"BGPPeerRoutesRequest": {
			{name: "router_id", number: 1, kind: typeInt64, label: labelOptional},
			{name: "peer_ip", number: 2, kind: typeString, label: labelOptional},
			{name: "peer_name", number: 3, kind: typeString, label: labelOptional},
			{name: "query_type", number: 4, kind: typeEnum, label: labelOptional, typeName: enumPeerQuery},
			{name: "limit", number: 5, kind: typeInt64, label: labelOptional},
			{name: "page_token", number: 6, kind: typeString, label: labelOptional},
		},
		"BGPPeerRoutesResponse": {
			{name: "result", number: 1, kind: typeString, label: labelOptional},
			{name: "timestamp", number: 2, kind: typeMessage, label: labelOptional, typeName: msgTimestamp},
			{name: "parsed", number: 3, kind: typeMessage, label: labelOptional, typeName: "." + filePackage + ".BGPPaths"},
			{name: "parser_kind", number: 4, kind: typeEnum, label: labelOptional, typeName: enumParserKind},
			{name: "parse_status", number: 5, kind: typeEnum, label: labelOptional, typeName: enumParseStatus},
			{name: "next_page_token", number: 6, kind: typeString, label: labelOptional},
		},
	},
	enums: map[string][]enumValue{
		"ParserKind": {
			{"PARSER_KIND_UNSPECIFIED", 0},
			{"PARSER_KIND_BUILTIN", 1},
			{"PARSER_KIND_TEXTFSM", 2},
			{"PARSER_KIND_NATIVE_JSON", 3},
		},
		"ParseStatus": {
			{"PARSE_STATUS_UNSPECIFIED", 0},
			{"PARSE_STATUS_OK", 1},
			{"PARSE_STATUS_PARSE_FAILED", 2},
			{"PARSE_STATUS_TEMPLATE_MISSING", 3},
			{"PARSE_STATUS_DISABLED", 4},
		},
		"PeerRouteQueryType": {
			{"PEER_ROUTE_QUERY_TYPE_UNSPECIFIED", 0},
			{"PEER_ROUTE_QUERY_TYPE_RECEIVED", 1},
			{"PEER_ROUTE_QUERY_TYPE_ACCEPTED", 2},
			{"PEER_ROUTE_QUERY_TYPE_REJECTED", 3},
			{"PEER_ROUTE_QUERY_TYPE_ADVERTISED", 4},
		},
	},
}

var (
	descOnce     sync.Once
	descInitErr  error
	messageDescs = map[string]protoreflect.MessageDescriptor{}
	enumDescs    = map[string]protoreflect.EnumDescriptor{}
	serviceDescs = map[string]protoreflect.ServiceDescriptor{}
)

// serviceMethod pairs an RPC name with its request and response message names.
type serviceMethod struct {
	name     string
	request  string
	response string
}

// serviceSchema describes the single LookingGlass service and its unary
// RPCs; the method order is irrelevant because lookup is by name.
var serviceSchema = struct {
	name    string
	methods []serviceMethod
}{
	name: "LookingGlassService",
	methods: []serviceMethod{
		{"GetInfo", "google.protobuf.Empty", "GetInfoResponse"},
		{"GetRouters", "GetRoutersRequest", "GetRoutersResponse"},
		{"Ping", "PingRequest", "PingResponse"},
		{"Traceroute", "TracerouteRequest", "TracerouteResponse"},
		{"BGPSummary", "BGPSummaryRequest", "BGPSummaryResponse"},
		{"BGPRoute", "BGPRouteRequest", "BGPRouteResponse"},
		{"BGPPeerRoutes", "BGPPeerRoutesRequest", "BGPPeerRoutesResponse"},
		{"BGPCommunity", "BGPCommunityRequest", "BGPCommunityResponse"},
		{"BGPLargeCommunity", "BGPLargeCommunityRequest", "BGPLargeCommunityResponse"},
		{"BGPASPath", "BGPASPathRequest", "BGPASPathResponse"},
	},
}

// buildDescriptors constructs and registers the synthetic file descriptor.
// well-known types (Timestamp, Empty) resolve from the global registry.
func buildDescriptors() {
	descOnce.Do(func() {
		fd := &descriptorpb.FileDescriptorProto{
			Name:       proto.String(filePath),
			Package:    proto.String(filePackage),
			Syntax:     proto.String("proto3"),
			Dependency: []string{"google/protobuf/timestamp.proto", "google/protobuf/empty.proto"},
		}

		for name, vals := range schema.enums {
			ed := &descriptorpb.EnumDescriptorProto{Name: proto.String(name)}
			for _, v := range vals {
				ed.Value = append(ed.Value, &descriptorpb.EnumValueDescriptorProto{
					Name:   proto.String(v.name),
					Number: proto.Int32(v.number),
				})
			}
			fd.EnumType = append(fd.EnumType, ed)
		}
		for name, fields := range schema.messages {
			md := &descriptorpb.DescriptorProto{Name: proto.String(name)}
			for _, f := range fields {
				kind, label := f.kind, f.label
				fp := &descriptorpb.FieldDescriptorProto{
					Name:     proto.String(f.name),
					JsonName: proto.String(jsonCamelCase(f.name)),
					Number:   proto.Int32(f.number),
					Label:    &label,
					Type:     &kind,
				}
				if f.typeName != "" {
					fp.TypeName = proto.String(f.typeName)
				}
				md.Field = append(md.Field, fp)
			}
			fd.MessageType = append(fd.MessageType, md)
		}

		// The service descriptor; every RPC is unary and references the
		// request/response messages declared above (or a well-known type).
		svc := &descriptorpb.ServiceDescriptorProto{Name: proto.String(serviceSchema.name)}
		for _, mth := range serviceSchema.methods {
			inType := "." + filePackage + "." + mth.request
			if mth.request == "google.protobuf.Empty" {
				inType = ".google.protobuf.Empty"
			}
			svc.Method = append(svc.Method, &descriptorpb.MethodDescriptorProto{
				Name:       proto.String(mth.name),
				InputType:  proto.String(inType),
				OutputType: proto.String("." + filePackage + "." + mth.response),
			})
		}
		fd.Service = append(fd.Service, svc)

		// Build the file descriptor resolving imports against the global
		// registry, where the well-known timestamp/empty files are already
		// registered. Referencing those canonical descriptors (instead of
		// rebuilding them from a copy) keeps field identity consistent so
		// proto.Merge across dynamic and generated messages works.
		fileDesc, err := protodesc.NewFile(fd, protoregistry.GlobalFiles)
		if err != nil {
			descInitErr = err
			return
		}
		var built protoregistry.Files
		if err := built.RegisterFile(fileDesc); err != nil {
			descInitErr = err
			return
		}
		// Register the synthetic descriptors in the global registries so
		// connect's codec resolves messages by full name. Well-known files
		// (timestamp, empty) are already registered by their own packages,
		// so every registration is guarded by a prior existence check: this
		// registry panics rather than returning an error on conflict.
		isConflict := func(err error) bool {
			return err != nil && strings.Contains(err.Error(), "already registered")
		}
		built.RangeFiles(func(md protoreflect.FileDescriptor) bool {
			if _, err := protoregistry.GlobalFiles.FindFileByPath(md.Path()); err != nil {
				if err := protoregistry.GlobalFiles.RegisterFile(md); err != nil && !isConflict(err) {
					descInitErr = err
					return false
				}
			}
			msgs := md.Messages()
			for i := 0; i < msgs.Len(); i++ {
				m := msgs.Get(i)
				messageDescs[string(m.Name())] = m
				if _, err := protoregistry.GlobalTypes.FindMessageByName(m.FullName()); err != nil {
					if err := protoregistry.GlobalTypes.RegisterMessage(dynamicpb.NewMessageType(m)); err != nil && !isConflict(err) {
						descInitErr = err
						return false
					}
				}
			}
			enums := md.Enums()
			for i := 0; i < enums.Len(); i++ {
				e := enums.Get(i)
				enumDescs[string(e.Name())] = e
				if _, err := protoregistry.GlobalTypes.FindEnumByName(e.FullName()); err != nil {
					if err := protoregistry.GlobalTypes.RegisterEnum(dynamicpb.NewEnumType(e)); err != nil && !isConflict(err) {
						descInitErr = err
						return false
					}
				}
			}
			svcs := md.Services()
			for i := 0; i < svcs.Len(); i++ {
				s := svcs.Get(i)
				serviceDescs[string(s.Name())] = s
			}
			return true
		})
	})
}

func init() {
	buildDescriptors()
	if descInitErr != nil {
		panic(descInitErr)
	}
}

// jsonCamelCase converts a snake_case field name to the lowerCamelCase
// JSON name protoc would generate (e.g. router_id -> routerId).
func jsonCamelCase(s string) string {
	var b []byte
	upper := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '_' {
			upper = true
			continue
		}
		if upper && c >= 'a' && c <= 'z' {
			c -= 'a' - 'A'
		}
		upper = false
		b = append(b, c)
	}
	return string(b)
}

// newMessage allocates a dynamic message for the named local type.
func newMessage(name string) *dynamicpb.Message {
	md, ok := messageDescs[name]
	if !ok {
		panic("unknown message type: " + name)
	}
	return dynamicpb.NewMessage(md)
}

// ServiceDescriptor returns the registered service descriptor by name.
func ServiceDescriptor(name string) protoreflect.ServiceDescriptor {
	sd, ok := serviceDescs[name]
	if !ok {
		panic("unknown service: " + name)
	}
	return sd
}

// MessageDescriptor exposes a registered message descriptor; the connect
// package and tests use it for schema introspection.
func MessageDescriptor(name string) protoreflect.MessageDescriptor {
	md, ok := messageDescs[name]
	if !ok {
		panic("unknown message type: " + name)
	}
	return md
}

// Message is the common interface every concrete wrapper below satisfies;
// it is intentionally just [proto.Message] plus the field helpers used by
// the service and CLI packages.
type message = proto.Message
