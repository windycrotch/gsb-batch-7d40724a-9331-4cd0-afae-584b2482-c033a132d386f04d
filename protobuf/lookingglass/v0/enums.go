package v0

import "google.golang.org/protobuf/reflect/protoreflect"

// The three wire enums. They are defined (not aliased) types over the
// protobuf enum number so String helpers and typed constants behave like
// generated code. Values are assignable wherever an EnumNumber is needed.
type (
	// ParserKind labels which parser produced a response payload.
	ParserKind protoreflect.EnumNumber
	// ParseStatus reports the outcome of one parser attempt.
	ParseStatus protoreflect.EnumNumber
	// PeerRouteQueryType selects the per-peer RIB view.
	PeerRouteQueryType protoreflect.EnumNumber
)

// ParserKind values.
const (
	ParserKind_PARSER_KIND_UNSPECIFIED ParserKind = 0
	ParserKind_PARSER_KIND_BUILTIN     ParserKind = 1
	ParserKind_PARSER_KIND_TEXTFSM     ParserKind = 2
	ParserKind_PARSER_KIND_NATIVE_JSON ParserKind = 3
)

// ParseStatus values.
const (
	ParseStatus_PARSE_STATUS_UNSPECIFIED      ParseStatus = 0
	ParseStatus_PARSE_STATUS_OK               ParseStatus = 1
	ParseStatus_PARSE_STATUS_PARSE_FAILED     ParseStatus = 2
	ParseStatus_PARSE_STATUS_TEMPLATE_MISSING ParseStatus = 3
	ParseStatus_PARSE_STATUS_DISABLED         ParseStatus = 4
)

// PeerRouteQueryType values.
const (
	PeerRouteQueryType_PEER_ROUTE_QUERY_TYPE_UNSPECIFIED PeerRouteQueryType = 0
	PeerRouteQueryType_PEER_ROUTE_QUERY_TYPE_RECEIVED    PeerRouteQueryType = 1
	PeerRouteQueryType_PEER_ROUTE_QUERY_TYPE_ACCEPTED    PeerRouteQueryType = 2
	PeerRouteQueryType_PEER_ROUTE_QUERY_TYPE_REJECTED    PeerRouteQueryType = 3
	PeerRouteQueryType_PEER_ROUTE_QUERY_TYPE_ADVERTISED  PeerRouteQueryType = 4
)

// String renders the enum using its registered descriptor name when
// available, falling back to the numeric form.
func enumString(descName, value string, n protoreflect.EnumNumber) string {
	if ed, ok := enumDescs[descName]; ok {
		if vd := ed.Values().ByNumber(n); vd != nil {
			return string(vd.Name())
		}
	}
	return value
}

// String implements fmt.Stringer for logging and CLI output.
func (k ParserKind) String() string {
	return enumString("ParserKind", string(protoreflect.EnumNumber(k)), protoreflect.EnumNumber(k))
}

// String implements fmt.Stringer.
func (s ParseStatus) String() string {
	return enumString("ParseStatus", string(protoreflect.EnumNumber(s)), protoreflect.EnumNumber(s))
}

// String implements fmt.Stringer.
func (q PeerRouteQueryType) String() string {
	return enumString("PeerRouteQueryType", string(protoreflect.EnumNumber(q)), protoreflect.EnumNumber(q))
}
