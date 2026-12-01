package v0

import (
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// loadBGPPaths decodes a nested BGPPaths payload, or nil when absent.
func (d dyn) loadBGPPaths() *BGPPaths {
	nd, ok := d.loadNested("parsed")
	if !ok {
		return nil
	}
	p := &BGPPaths{dyn: nd}
	p.Load()
	return p
}

// BGPSummaryRequest / Response.
type BGPSummaryRequest struct {
	dyn
	RouterId int64
}

func NewBGPSummaryRequest() *BGPSummaryRequest {
	return &BGPSummaryRequest{dyn: newDyn("BGPSummaryRequest")}
}
func (m *BGPSummaryRequest) flush() { m.setInt64("router_id", m.RouterId) }
func (m *BGPSummaryRequest) ProtoReflect() protoreflect.Message {
	m.bind("BGPSummaryRequest")
	m.flushIfDirty(m.flush)
	return m.raw()
}
func (m *BGPSummaryRequest) Reset()             { *m = *NewBGPSummaryRequest() }
func (m *BGPSummaryRequest) String() string     { return textString(m) }
func (m *BGPSummaryRequest) GetRouterId() int64 { return m.RouterId }
func (m *BGPSummaryRequest) Load()              { m.RouterId = m.getInt64("router_id") }

type BGPSummaryResponse struct {
	dyn
	Result      []byte
	Timestamp   *timestamppb.Timestamp
	ParserKind  ParserKind
	ParseStatus ParseStatus
	Parsed      *BGPSummaryParsed
}

func NewBGPSummaryResponse() *BGPSummaryResponse {
	return &BGPSummaryResponse{dyn: newDyn("BGPSummaryResponse")}
}
func (m *BGPSummaryResponse) flush() {
	m.bind("BGPSummaryResponse")
	m.setString("result", string(m.Result))
	m.setMsg("timestamp", m.Timestamp)
	m.setEnum("parser_kind", protoreflect.EnumNumber(m.ParserKind))
	m.setEnum("parse_status", protoreflect.EnumNumber(m.ParseStatus))
	if m.Parsed != nil {
		m.Parsed.flush()
		m.setMsg("parsed", m.Parsed)
	}
}
func (m *BGPSummaryResponse) ProtoReflect() protoreflect.Message {
	m.bind("BGPSummaryResponse")
	m.flushIfDirty(m.flush)
	return m.raw()
}
func (m *BGPSummaryResponse) Reset()                               { *m = *NewBGPSummaryResponse() }
func (m *BGPSummaryResponse) String() string                       { return textString(m) }
func (m *BGPSummaryResponse) GetResult() []byte                    { return m.Result }
func (m *BGPSummaryResponse) GetTimestamp() *timestamppb.Timestamp { return m.Timestamp }
func (m *BGPSummaryResponse) GetParserKind() ParserKind            { return m.ParserKind }
func (m *BGPSummaryResponse) GetParseStatus() ParseStatus          { return m.ParseStatus }
func (m *BGPSummaryResponse) GetParsed() *BGPSummaryParsed         { return m.Parsed }

func (m *BGPSummaryResponse) Load() {
	m.bind("BGPSummaryResponse")
	m.Result = []byte(m.getString("result"))
	m.Timestamp = m.loadTimestamp("timestamp")
	m.ParserKind = ParserKind(m.getEnum("parser_kind"))
	m.ParseStatus = ParseStatus(m.getEnum("parse_status"))
	nd, ok := m.loadNested("parsed")
	if !ok {
		m.Parsed = nil
		return
	}
	p := &BGPSummaryParsed{dyn: nd}
	p.Load()
	m.Parsed = p
}

// BGPRouteRequest / Response.
type BGPRouteRequest struct {
	dyn
	RouterId int64
	Target   string
}

func NewBGPRouteRequest() *BGPRouteRequest {
	return &BGPRouteRequest{dyn: newDyn("BGPRouteRequest")}
}
func (m *BGPRouteRequest) flush() {
	m.bind("BGPRouteRequest")
	m.setInt64("router_id", m.RouterId)
	m.setString("target", m.Target)
}
func (m *BGPRouteRequest) ProtoReflect() protoreflect.Message {
	m.bind("BGPRouteRequest")
	m.flushIfDirty(m.flush)
	return m.raw()
}
func (m *BGPRouteRequest) Reset()             { *m = *NewBGPRouteRequest() }
func (m *BGPRouteRequest) String() string     { return textString(m) }
func (m *BGPRouteRequest) GetRouterId() int64 { return m.RouterId }
func (m *BGPRouteRequest) GetTarget() string  { return m.Target }
func (m *BGPRouteRequest) Load() {
	m.bind("BGPRouteRequest")
	m.RouterId = m.getInt64("router_id")
	m.Target = m.getString("target")
}

type BGPRouteResponse struct {
	dyn
	Result      []byte
	Timestamp   *timestamppb.Timestamp
	ParserKind  ParserKind
	ParseStatus ParseStatus
	Parsed      *BGPPaths
}

func NewBGPRouteResponse() *BGPRouteResponse {
	return &BGPRouteResponse{dyn: newDyn("BGPRouteResponse")}
}
func (m *BGPRouteResponse) flush() {
	m.bind("BGPRouteResponse")
	m.setString("result", string(m.Result))
	m.setMsg("timestamp", m.Timestamp)
	m.setEnum("parser_kind", protoreflect.EnumNumber(m.ParserKind))
	m.setEnum("parse_status", protoreflect.EnumNumber(m.ParseStatus))
	if m.Parsed != nil {
		m.Parsed.flush()
		m.setMsg("parsed", m.Parsed)
	}
}
func (m *BGPRouteResponse) ProtoReflect() protoreflect.Message {
	m.bind("BGPRouteResponse")
	m.flushIfDirty(m.flush)
	return m.raw()
}
func (m *BGPRouteResponse) Reset()                               { *m = *NewBGPRouteResponse() }
func (m *BGPRouteResponse) String() string                       { return textString(m) }
func (m *BGPRouteResponse) GetResult() []byte                    { return m.Result }
func (m *BGPRouteResponse) GetTimestamp() *timestamppb.Timestamp { return m.Timestamp }
func (m *BGPRouteResponse) GetParserKind() ParserKind            { return m.ParserKind }
func (m *BGPRouteResponse) GetParseStatus() ParseStatus          { return m.ParseStatus }
func (m *BGPRouteResponse) GetParsed() *BGPPaths                 { return m.Parsed }
func (m *BGPRouteResponse) Load() {
	m.bind("BGPRouteResponse")
	m.Result = []byte(m.getString("result"))
	m.Timestamp = m.loadTimestamp("timestamp")
	m.ParserKind = ParserKind(m.getEnum("parser_kind"))
	m.ParseStatus = ParseStatus(m.getEnum("parse_status"))
	m.Parsed = m.loadBGPPaths()
}

// BGPCommunityRequest / Response.
type BGPCommunityRequest struct {
	dyn
	RouterId  int64
	Community *BGPCommunity
}

func NewBGPCommunityRequest() *BGPCommunityRequest {
	return &BGPCommunityRequest{dyn: newDyn("BGPCommunityRequest")}
}
func (m *BGPCommunityRequest) flush() {
	m.bind("BGPCommunityRequest")
	m.setInt64("router_id", m.RouterId)
	if m.Community != nil {
		m.Community.flush()
		m.setMsg("community", m.Community)
	}
}
func (m *BGPCommunityRequest) ProtoReflect() protoreflect.Message {
	m.bind("BGPCommunityRequest")
	m.flushIfDirty(m.flush)
	return m.raw()
}
func (m *BGPCommunityRequest) Reset()                      { *m = *NewBGPCommunityRequest() }
func (m *BGPCommunityRequest) String() string              { return textString(m) }
func (m *BGPCommunityRequest) GetRouterId() int64          { return m.RouterId }
func (m *BGPCommunityRequest) GetCommunity() *BGPCommunity { return m.Community }
func (m *BGPCommunityRequest) Load() {
	m.bind("BGPCommunityRequest")
	m.RouterId = m.getInt64("router_id")
	if nd, ok := m.loadNested("community"); ok {
		c := &BGPCommunity{dyn: nd}
		c.Load()
		m.Community = c
	} else {
		m.Community = nil
	}
}

type BGPCommunityResponse struct {
	dyn
	Result      []byte
	Timestamp   *timestamppb.Timestamp
	ParserKind  ParserKind
	ParseStatus ParseStatus
	Parsed      *BGPPaths
}

func NewBGPCommunityResponse() *BGPCommunityResponse {
	return &BGPCommunityResponse{dyn: newDyn("BGPCommunityResponse")}
}
func (m *BGPCommunityResponse) flush() {
	m.bind("BGPCommunityResponse")
	m.setString("result", string(m.Result))
	m.setMsg("timestamp", m.Timestamp)
	m.setEnum("parser_kind", protoreflect.EnumNumber(m.ParserKind))
	m.setEnum("parse_status", protoreflect.EnumNumber(m.ParseStatus))
	if m.Parsed != nil {
		m.Parsed.flush()
		m.setMsg("parsed", m.Parsed)
	}
}
func (m *BGPCommunityResponse) ProtoReflect() protoreflect.Message {
	m.bind("BGPCommunityResponse")
	m.flushIfDirty(m.flush)
	return m.raw()
}
func (m *BGPCommunityResponse) Reset()                               { *m = *NewBGPCommunityResponse() }
func (m *BGPCommunityResponse) String() string                       { return textString(m) }
func (m *BGPCommunityResponse) GetResult() []byte                    { return m.Result }
func (m *BGPCommunityResponse) GetTimestamp() *timestamppb.Timestamp { return m.Timestamp }
func (m *BGPCommunityResponse) GetParserKind() ParserKind            { return m.ParserKind }
func (m *BGPCommunityResponse) GetParseStatus() ParseStatus          { return m.ParseStatus }
func (m *BGPCommunityResponse) GetParsed() *BGPPaths                 { return m.Parsed }
func (m *BGPCommunityResponse) Load() {
	m.bind("BGPCommunityResponse")
	m.Result = []byte(m.getString("result"))
	m.Timestamp = m.loadTimestamp("timestamp")
	m.ParserKind = ParserKind(m.getEnum("parser_kind"))
	m.ParseStatus = ParseStatus(m.getEnum("parse_status"))
	m.Parsed = m.loadBGPPaths()
}

// BGPLargeCommunityRequest / Response.
type BGPLargeCommunityRequest struct {
	dyn
	RouterId  int64
	Community *BGPLargeCommunity
}

func NewBGPLargeCommunityRequest() *BGPLargeCommunityRequest {
	return &BGPLargeCommunityRequest{dyn: newDyn("BGPLargeCommunityRequest")}
}
func (m *BGPLargeCommunityRequest) flush() {
	m.bind("BGPLargeCommunityRequest")
	m.setInt64("router_id", m.RouterId)
	if m.Community != nil {
		m.Community.flush()
		m.setMsg("community", m.Community)
	}
}
func (m *BGPLargeCommunityRequest) ProtoReflect() protoreflect.Message {
	m.bind("BGPLargeCommunityRequest")
	m.flushIfDirty(m.flush)
	return m.raw()
}
func (m *BGPLargeCommunityRequest) Reset()                           { *m = *NewBGPLargeCommunityRequest() }
func (m *BGPLargeCommunityRequest) String() string                   { return textString(m) }
func (m *BGPLargeCommunityRequest) GetRouterId() int64               { return m.RouterId }
func (m *BGPLargeCommunityRequest) GetCommunity() *BGPLargeCommunity { return m.Community }
func (m *BGPLargeCommunityRequest) Load() {
	m.bind("BGPLargeCommunityRequest")
	m.RouterId = m.getInt64("router_id")
	if nd, ok := m.loadNested("community"); ok {
		c := &BGPLargeCommunity{dyn: nd}
		c.Load()
		m.Community = c
	} else {
		m.Community = nil
	}
}

type BGPLargeCommunityResponse struct {
	dyn
	Result      []byte
	Timestamp   *timestamppb.Timestamp
	ParserKind  ParserKind
	ParseStatus ParseStatus
	Parsed      *BGPPaths
}

func NewBGPLargeCommunityResponse() *BGPLargeCommunityResponse {
	return &BGPLargeCommunityResponse{dyn: newDyn("BGPLargeCommunityResponse")}
}
func (m *BGPLargeCommunityResponse) flush() {
	m.bind("BGPLargeCommunityResponse")
	m.setString("result", string(m.Result))
	m.setMsg("timestamp", m.Timestamp)
	m.setEnum("parser_kind", protoreflect.EnumNumber(m.ParserKind))
	m.setEnum("parse_status", protoreflect.EnumNumber(m.ParseStatus))
	if m.Parsed != nil {
		m.Parsed.flush()
		m.setMsg("parsed", m.Parsed)
	}
}
func (m *BGPLargeCommunityResponse) ProtoReflect() protoreflect.Message {
	m.bind("BGPLargeCommunityResponse")
	m.flushIfDirty(m.flush)
	return m.raw()
}
func (m *BGPLargeCommunityResponse) Reset()                               { *m = *NewBGPLargeCommunityResponse() }
func (m *BGPLargeCommunityResponse) String() string                       { return textString(m) }
func (m *BGPLargeCommunityResponse) GetResult() []byte                    { return m.Result }
func (m *BGPLargeCommunityResponse) GetTimestamp() *timestamppb.Timestamp { return m.Timestamp }
func (m *BGPLargeCommunityResponse) GetParserKind() ParserKind            { return m.ParserKind }
func (m *BGPLargeCommunityResponse) GetParseStatus() ParseStatus          { return m.ParseStatus }
func (m *BGPLargeCommunityResponse) GetParsed() *BGPPaths                 { return m.Parsed }
func (m *BGPLargeCommunityResponse) Load() {
	m.bind("BGPLargeCommunityResponse")
	m.Result = []byte(m.getString("result"))
	m.Timestamp = m.loadTimestamp("timestamp")
	m.ParserKind = ParserKind(m.getEnum("parser_kind"))
	m.ParseStatus = ParseStatus(m.getEnum("parse_status"))
	m.Parsed = m.loadBGPPaths()
}

// BGPASPathRequest / Response.
type BGPASPathRequest struct {
	dyn
	RouterId int64
	Pattern  string
}

func NewBGPASPathRequest() *BGPASPathRequest {
	return &BGPASPathRequest{dyn: newDyn("BGPASPathRequest")}
}
func (m *BGPASPathRequest) flush() {
	m.bind("BGPASPathRequest")
	m.setInt64("router_id", m.RouterId)
	m.setString("pattern", m.Pattern)
}
func (m *BGPASPathRequest) ProtoReflect() protoreflect.Message {
	m.bind("BGPASPathRequest")
	m.flushIfDirty(m.flush)
	return m.raw()
}
func (m *BGPASPathRequest) Reset()             { *m = *NewBGPASPathRequest() }
func (m *BGPASPathRequest) String() string     { return textString(m) }
func (m *BGPASPathRequest) GetRouterId() int64 { return m.RouterId }
func (m *BGPASPathRequest) GetPattern() string { return m.Pattern }
func (m *BGPASPathRequest) Load() {
	m.bind("BGPASPathRequest")
	m.RouterId = m.getInt64("router_id")
	m.Pattern = m.getString("pattern")
}

type BGPASPathResponse struct {
	dyn
	Result      []byte
	Timestamp   *timestamppb.Timestamp
	ParserKind  ParserKind
	ParseStatus ParseStatus
	Parsed      *BGPPaths
}

func NewBGPASPathResponse() *BGPASPathResponse {
	return &BGPASPathResponse{dyn: newDyn("BGPASPathResponse")}
}
func (m *BGPASPathResponse) flush() {
	m.bind("BGPASPathResponse")
	m.setString("result", string(m.Result))
	m.setMsg("timestamp", m.Timestamp)
	m.setEnum("parser_kind", protoreflect.EnumNumber(m.ParserKind))
	m.setEnum("parse_status", protoreflect.EnumNumber(m.ParseStatus))
	if m.Parsed != nil {
		m.Parsed.flush()
		m.setMsg("parsed", m.Parsed)
	}
}
func (m *BGPASPathResponse) ProtoReflect() protoreflect.Message {
	m.bind("BGPASPathResponse")
	m.flushIfDirty(m.flush)
	return m.raw()
}
func (m *BGPASPathResponse) Reset()                               { *m = *NewBGPASPathResponse() }
func (m *BGPASPathResponse) String() string                       { return textString(m) }
func (m *BGPASPathResponse) GetResult() []byte                    { return m.Result }
func (m *BGPASPathResponse) GetTimestamp() *timestamppb.Timestamp { return m.Timestamp }
func (m *BGPASPathResponse) GetParserKind() ParserKind            { return m.ParserKind }
func (m *BGPASPathResponse) GetParseStatus() ParseStatus          { return m.ParseStatus }
func (m *BGPASPathResponse) GetParsed() *BGPPaths                 { return m.Parsed }
func (m *BGPASPathResponse) Load() {
	m.bind("BGPASPathResponse")
	m.Result = []byte(m.getString("result"))
	m.Timestamp = m.loadTimestamp("timestamp")
	m.ParserKind = ParserKind(m.getEnum("parser_kind"))
	m.ParseStatus = ParseStatus(m.getEnum("parse_status"))
	m.Parsed = m.loadBGPPaths()
}

// BGPPeerRoutesRequest / Response.
type BGPPeerRoutesRequest struct {
	dyn
	RouterId  int64
	PeerIp    string
	PeerName  string
	QueryType PeerRouteQueryType
	Limit     int64
	PageToken string
}

func NewBGPPeerRoutesRequest() *BGPPeerRoutesRequest {
	return &BGPPeerRoutesRequest{dyn: newDyn("BGPPeerRoutesRequest")}
}
func (m *BGPPeerRoutesRequest) flush() {
	m.bind("BGPPeerRoutesRequest")
	m.setInt64("router_id", m.RouterId)
	m.setString("peer_ip", m.PeerIp)
	m.setString("peer_name", m.PeerName)
	m.setEnum("query_type", protoreflect.EnumNumber(m.QueryType))
	m.setInt64("limit", m.Limit)
	m.setString("page_token", m.PageToken)
}
func (m *BGPPeerRoutesRequest) ProtoReflect() protoreflect.Message {
	m.bind("BGPPeerRoutesRequest")
	m.flushIfDirty(m.flush)
	return m.raw()
}
func (m *BGPPeerRoutesRequest) Reset()                           { *m = *NewBGPPeerRoutesRequest() }
func (m *BGPPeerRoutesRequest) String() string                   { return textString(m) }
func (m *BGPPeerRoutesRequest) GetRouterId() int64               { return m.RouterId }
func (m *BGPPeerRoutesRequest) GetPeerIp() string                { return m.PeerIp }
func (m *BGPPeerRoutesRequest) GetPeerName() string              { return m.PeerName }
func (m *BGPPeerRoutesRequest) GetQueryType() PeerRouteQueryType { return m.QueryType }
func (m *BGPPeerRoutesRequest) GetLimit() int64                  { return m.Limit }
func (m *BGPPeerRoutesRequest) GetPageToken() string             { return m.PageToken }
func (m *BGPPeerRoutesRequest) Load() {
	m.bind("BGPPeerRoutesRequest")
	m.RouterId = m.getInt64("router_id")
	m.PeerIp = m.getString("peer_ip")
	m.PeerName = m.getString("peer_name")
	m.QueryType = PeerRouteQueryType(m.getEnum("query_type"))
	m.Limit = m.getInt64("limit")
	m.PageToken = m.getString("page_token")
}

type BGPPeerRoutesResponse struct {
	dyn
	Result        []byte
	Timestamp     *timestamppb.Timestamp
	ParserKind    ParserKind
	ParseStatus   ParseStatus
	Parsed        *BGPPaths
	NextPageToken string
}

func NewBGPPeerRoutesResponse() *BGPPeerRoutesResponse {
	return &BGPPeerRoutesResponse{dyn: newDyn("BGPPeerRoutesResponse")}
}
func (m *BGPPeerRoutesResponse) flush() {
	m.bind("BGPPeerRoutesResponse")
	m.setString("result", string(m.Result))
	m.setMsg("timestamp", m.Timestamp)
	m.setEnum("parser_kind", protoreflect.EnumNumber(m.ParserKind))
	m.setEnum("parse_status", protoreflect.EnumNumber(m.ParseStatus))
	if m.Parsed != nil {
		m.Parsed.flush()
		m.setMsg("parsed", m.Parsed)
	}
	m.setString("next_page_token", m.NextPageToken)
}
func (m *BGPPeerRoutesResponse) ProtoReflect() protoreflect.Message {
	m.bind("BGPPeerRoutesResponse")
	m.flushIfDirty(m.flush)
	return m.raw()
}
func (m *BGPPeerRoutesResponse) Reset()                               { *m = *NewBGPPeerRoutesResponse() }
func (m *BGPPeerRoutesResponse) String() string                       { return textString(m) }
func (m *BGPPeerRoutesResponse) GetResult() []byte                    { return m.Result }
func (m *BGPPeerRoutesResponse) GetTimestamp() *timestamppb.Timestamp { return m.Timestamp }
func (m *BGPPeerRoutesResponse) GetParserKind() ParserKind            { return m.ParserKind }
func (m *BGPPeerRoutesResponse) GetParseStatus() ParseStatus          { return m.ParseStatus }
func (m *BGPPeerRoutesResponse) GetParsed() *BGPPaths                 { return m.Parsed }
func (m *BGPPeerRoutesResponse) GetNextPageToken() string             { return m.NextPageToken }
func (m *BGPPeerRoutesResponse) Load() {
	m.bind("BGPPeerRoutesResponse")
	m.Result = []byte(m.getString("result"))
	m.Timestamp = m.loadTimestamp("timestamp")
	m.ParserKind = ParserKind(m.getEnum("parser_kind"))
	m.ParseStatus = ParseStatus(m.getEnum("parse_status"))
	m.Parsed = m.loadBGPPaths()
	m.NextPageToken = m.getString("next_page_token")
}
