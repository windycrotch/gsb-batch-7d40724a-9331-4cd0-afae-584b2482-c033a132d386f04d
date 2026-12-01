package v0

import (
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Every concrete message is a Go struct with the same exported fields the
// generated code would expose, plus an embedded dyn holding the wire
// descriptor. flush() copies Go fields into the dynamic message and
// ProtoReflect flushes first, so struct literals and proto marshalling both
// work.

// GetInfoResponse is the GetInfo reply.
type GetInfoResponse struct {
	dyn
	Hostname string
	Version  string
}

func NewGetInfoResponse() *GetInfoResponse {
	return &GetInfoResponse{dyn: newDyn("GetInfoResponse")}
}

func (m *GetInfoResponse) flush() {
	m.bind("GetInfoResponse")
	m.setString("hostname", m.Hostname)
	m.setString("version", m.Version)
}
func (m *GetInfoResponse) ProtoReflect() protoreflect.Message {
	m.bind("GetInfoResponse")
	m.flushIfDirty(m.flush)
	return m.raw()
}
func (m *GetInfoResponse) Reset()         { *m = *NewGetInfoResponse() }
func (m *GetInfoResponse) String() string { return textString(m) }

func (m *GetInfoResponse) GetHostname() string { return m.Hostname }
func (m *GetInfoResponse) GetVersion() string  { return m.Version }

// Load copies decoded dynamic fields back onto the Go struct.
func (m *GetInfoResponse) Load() {
	m.bind("GetInfoResponse")
	m.Hostname = m.getString("hostname")
	m.Version = m.getString("version")
}

// GetRoutersRequest pages the catalogue.
type GetRoutersRequest struct {
	dyn
	Limit     uint32
	PageToken uint32
}

func NewGetRoutersRequest() *GetRoutersRequest {
	return &GetRoutersRequest{dyn: newDyn("GetRoutersRequest")}
}
func (m *GetRoutersRequest) flush() {
	m.bind("GetRoutersRequest")
	m.setUint64("limit", uint64(m.Limit))
	m.setUint64("page_token", uint64(m.PageToken))
}
func (m *GetRoutersRequest) ProtoReflect() protoreflect.Message {
	m.bind("GetRoutersRequest")
	m.flushIfDirty(m.flush)
	return m.raw()
}
func (m *GetRoutersRequest) Reset()               { *m = *NewGetRoutersRequest() }
func (m *GetRoutersRequest) String() string       { return textString(m) }
func (m *GetRoutersRequest) GetLimit() uint32     { return m.Limit }
func (m *GetRoutersRequest) GetPageToken() uint32 { return m.PageToken }
func (m *GetRoutersRequest) Load() {
	m.bind("GetRoutersRequest")
	m.Limit = uint32(m.getUint64("limit"))
	m.PageToken = uint32(m.getUint64("page_token"))
}

// RouterHealth is one reachability verdict.
type RouterHealth struct {
	dyn
	Healthy   bool
	Timestamp *timestamppb.Timestamp
}

func NewRouterHealth() *RouterHealth {
	return &RouterHealth{dyn: newDyn("RouterHealth")}
}
func (m *RouterHealth) flush() {
	m.bind("RouterHealth")
	m.setBool("healthy", m.Healthy)
	m.setMsg("timestamp", m.Timestamp)
}
func (m *RouterHealth) ProtoReflect() protoreflect.Message {
	m.bind("RouterHealth")
	m.flushIfDirty(m.flush)
	return m.raw()
}
func (m *RouterHealth) Reset()           { *m = *NewRouterHealth() }
func (m *RouterHealth) String() string   { return textString(m) }
func (m *RouterHealth) GetHealthy() bool { return m.Healthy }
func (m *RouterHealth) GetTimestamp() *timestamppb.Timestamp {
	if m.Timestamp == nil {
		return timestamppb.New(zeroTime())
	}
	return m.Timestamp
}
func (m *RouterHealth) Load() {
	m.bind("RouterHealth")
	m.Healthy = m.getBool("healthy")
	m.Timestamp = m.loadTimestamp("timestamp")
}

// Router is one catalogue entry.
type Router struct {
	dyn
	Name      string
	Location  string
	Id        int64
	Health    *RouterHealth
	BmpActive bool
}

func NewRouter() *Router { return &Router{dyn: newDyn("Router")} }
func (m *Router) flush() {
	m.bind("Router")
	m.setString("name", m.Name)
	m.setString("location", m.Location)
	m.setInt64("id", m.Id)
	if m.Health != nil {
		m.Health.flush()
		m.setMsg("health", m.Health)
	}
	m.setBool("bmp_active", m.BmpActive)
}
func (m *Router) ProtoReflect() protoreflect.Message {
	m.bind("Router")
	m.flushIfDirty(m.flush)
	return m.raw()
}
func (m *Router) Reset()         { *m = *NewRouter() }
func (m *Router) String() string { return textString(m) }

func (m *Router) GetName() string     { return m.Name }
func (m *Router) GetLocation() string { return m.Location }
func (m *Router) GetId() int64        { return m.Id }
func (m *Router) GetBmpActive() bool  { return m.BmpActive }
func (m *Router) GetHealth() *RouterHealth {
	if m.Health == nil {
		return NewRouterHealth()
	}
	return m.Health
}

func (m *Router) Load() {
	m.bind("Router")
	m.Name = m.getString("name")
	m.Location = m.getString("location")
	m.Id = m.getInt64("id")
	m.BmpActive = m.getBool("bmp_active")
	if nd, ok := m.loadNested("health"); ok {
		h := &RouterHealth{dyn: nd}
		h.Load()
		m.Health = h
	} else {
		m.Health = nil
	}
}

// GetRoutersResponse is one catalogue page.
type GetRoutersResponse struct {
	dyn
	Routers  []*Router
	NextPage uint32
}

func NewGetRoutersResponse() *GetRoutersResponse {
	return &GetRoutersResponse{dyn: newDyn("GetRoutersResponse")}
}
func (m *GetRoutersResponse) flush() {
	m.bind("GetRoutersResponse")
	m.clearList("routers")
	for _, r := range m.Routers {
		r.flush()
		m.appendMsg("routers", r)
	}
	m.setUint64("next_page", uint64(m.NextPage))
}
func (m *GetRoutersResponse) ProtoReflect() protoreflect.Message {
	m.bind("GetRoutersResponse")
	m.flushIfDirty(m.flush)
	return m.raw()
}
func (m *GetRoutersResponse) Reset()                { *m = *NewGetRoutersResponse() }
func (m *GetRoutersResponse) String() string        { return textString(m) }
func (m *GetRoutersResponse) GetRouters() []*Router { return m.Routers }
func (m *GetRoutersResponse) GetNextPage() uint32   { return m.NextPage }

func (m *GetRoutersResponse) Load() {
	m.bind("GetRoutersResponse")
	m.NextPage = uint32(m.getUint64("next_page"))
	m.Routers = nil
	for _, dm := range m.loadListMessages("routers") {
		r := &Router{dyn: wrapDynamic(dm)}
		r.Load()
		m.Routers = append(m.Routers, r)
	}
}
