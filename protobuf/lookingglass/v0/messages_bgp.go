package v0

import (
	"google.golang.org/protobuf/reflect/protoreflect"
)

// BGPPath is one route path record.
type BGPPath struct {
	dyn
	Prefix           string
	AsPath           []uint32
	Nexthop          string
	Communities      []string
	LargeCommunities []string
	Origin           string
	LocalPref        uint32
	Med              uint32
	Best             bool
	PeerIp           string
	PeerAsn          uint32
	AgeSeconds       uint64
}

func NewBGPPath() *BGPPath { return &BGPPath{dyn: newDyn("BGPPath")} }
func (m *BGPPath) flush() {
	m.bind("BGPPath")
	m.setString("prefix", m.Prefix)
	m.clearList("as_path")
	for _, a := range m.AsPath {
		m.appendUint32("as_path", a)
	}
	m.setString("nexthop", m.Nexthop)
	m.clearList("communities")
	for _, c := range m.Communities {
		m.appendString("communities", c)
	}
	m.clearList("large_communities")
	for _, c := range m.LargeCommunities {
		m.appendString("large_communities", c)
	}
	m.setString("origin", m.Origin)
	m.setUint64("local_pref", uint64(m.LocalPref))
	m.setUint64("med", uint64(m.Med))
	m.setBool("best", m.Best)
	m.setString("peer_ip", m.PeerIp)
	m.setUint64("peer_asn", uint64(m.PeerAsn))
	m.setUint64("age_seconds", m.AgeSeconds)
}
func (m *BGPPath) ProtoReflect() protoreflect.Message {
	m.bind("BGPPath")
	m.flushIfDirty(m.flush)
	return m.raw()
}
func (m *BGPPath) Reset()         { *m = *NewBGPPath() }
func (m *BGPPath) String() string { return textString(m) }

func (m *BGPPath) GetPrefix() string             { return m.Prefix }
func (m *BGPPath) GetAsPath() []uint32           { return m.AsPath }
func (m *BGPPath) GetNexthop() string            { return m.Nexthop }
func (m *BGPPath) GetCommunities() []string      { return m.Communities }
func (m *BGPPath) GetLargeCommunities() []string { return m.LargeCommunities }
func (m *BGPPath) GetOrigin() string             { return m.Origin }
func (m *BGPPath) GetLocalPref() uint32          { return m.LocalPref }
func (m *BGPPath) GetMed() uint32                { return m.Med }
func (m *BGPPath) GetBest() bool                 { return m.Best }
func (m *BGPPath) GetPeerIp() string             { return m.PeerIp }
func (m *BGPPath) GetPeerAsn() uint32            { return m.PeerAsn }
func (m *BGPPath) GetAgeSeconds() uint64         { return m.AgeSeconds }

func (m *BGPPath) Load() {
	m.bind("BGPPath")
	m.Prefix = m.getString("prefix")
	m.AsPath = m.repeatedUint32("as_path")
	m.Nexthop = m.getString("nexthop")
	m.Communities = m.repeatedStrings("communities")
	m.LargeCommunities = m.repeatedStrings("large_communities")
	m.Origin = m.getString("origin")
	m.LocalPref = uint32(m.getUint64("local_pref"))
	m.Med = uint32(m.getUint64("med"))
	m.Best = m.getBool("best")
	m.PeerIp = m.getString("peer_ip")
	m.PeerAsn = uint32(m.getUint64("peer_asn"))
	m.AgeSeconds = m.getUint64("age_seconds")
}

// BGPPaths wraps a list of paths.
type BGPPaths struct {
	dyn
	Paths []*BGPPath
}

func NewBGPPaths() *BGPPaths { return &BGPPaths{dyn: newDyn("BGPPaths")} }
func (m *BGPPaths) flush() {
	m.bind("BGPPaths")
	m.clearList("paths")
	for _, p := range m.Paths {
		p.flush()
		m.appendMsg("paths", p)
	}
}
func (m *BGPPaths) ProtoReflect() protoreflect.Message {
	m.bind("BGPPaths")
	m.flushIfDirty(m.flush)
	return m.raw()
}
func (m *BGPPaths) Reset()               { *m = *NewBGPPaths() }
func (m *BGPPaths) String() string       { return textString(m) }
func (m *BGPPaths) GetPaths() []*BGPPath { return m.Paths }

func (m *BGPPaths) Load() {
	m.bind("BGPPaths")
	m.Paths = nil
	for _, dm := range m.loadListMessages("paths") {
		p := &BGPPath{dyn: wrapDynamic(dm)}
		p.Load()
		m.Paths = append(m.Paths, p)
	}
}

// BGPPeer is one BGP neighbour summary entry.
type BGPPeer struct {
	dyn
	PeerIp           string
	PeerAsn          uint32
	Description      string
	State            string
	StateDetail      string
	UptimeSeconds    uint64
	PrefixesReceived uint64
	PrefixesAccepted uint64
	PrefixesSent     uint64
	AddressFamily    string
}

func NewBGPPeer() *BGPPeer { return &BGPPeer{dyn: newDyn("BGPPeer")} }
func (m *BGPPeer) flush() {
	m.bind("BGPPeer")
	m.setString("peer_ip", m.PeerIp)
	m.setUint64("peer_asn", uint64(m.PeerAsn))
	m.setString("description", m.Description)
	m.setString("state", m.State)
	m.setString("state_detail", m.StateDetail)
	m.setUint64("uptime_seconds", m.UptimeSeconds)
	m.setUint64("prefixes_received", m.PrefixesReceived)
	m.setUint64("prefixes_accepted", m.PrefixesAccepted)
	m.setUint64("prefixes_sent", m.PrefixesSent)
	m.setString("address_family", m.AddressFamily)
}
func (m *BGPPeer) ProtoReflect() protoreflect.Message {
	m.bind("BGPPeer")
	m.flushIfDirty(m.flush)
	return m.raw()
}
func (m *BGPPeer) Reset()         { *m = *NewBGPPeer() }
func (m *BGPPeer) String() string { return textString(m) }

func (m *BGPPeer) GetPeerIp() string           { return m.PeerIp }
func (m *BGPPeer) GetPeerAsn() uint32          { return m.PeerAsn }
func (m *BGPPeer) GetDescription() string      { return m.Description }
func (m *BGPPeer) GetState() string            { return m.State }
func (m *BGPPeer) GetStateDetail() string      { return m.StateDetail }
func (m *BGPPeer) GetUptimeSeconds() uint64    { return m.UptimeSeconds }
func (m *BGPPeer) GetPrefixesReceived() uint64 { return m.PrefixesReceived }
func (m *BGPPeer) GetPrefixesAccepted() uint64 { return m.PrefixesAccepted }
func (m *BGPPeer) GetPrefixesSent() uint64     { return m.PrefixesSent }
func (m *BGPPeer) GetAddressFamily() string    { return m.AddressFamily }

func (m *BGPPeer) Load() {
	m.bind("BGPPeer")
	m.PeerIp = m.getString("peer_ip")
	m.PeerAsn = uint32(m.getUint64("peer_asn"))
	m.Description = m.getString("description")
	m.State = m.getString("state")
	m.StateDetail = m.getString("state_detail")
	m.UptimeSeconds = m.getUint64("uptime_seconds")
	m.PrefixesReceived = m.getUint64("prefixes_received")
	m.PrefixesAccepted = m.getUint64("prefixes_accepted")
	m.PrefixesSent = m.getUint64("prefixes_sent")
	m.AddressFamily = m.getString("address_family")
}

// BGPSummaryParsed is the parsed neighbour table.
type BGPSummaryParsed struct {
	dyn
	RouterId string
	LocalAsn uint32
	Peers    []*BGPPeer
}

func NewBGPSummaryParsed() *BGPSummaryParsed {
	return &BGPSummaryParsed{dyn: newDyn("BGPSummaryParsed")}
}
func (m *BGPSummaryParsed) flush() {
	m.bind("BGPSummaryParsed")
	m.setString("router_id", m.RouterId)
	m.setUint64("local_asn", uint64(m.LocalAsn))
	m.clearList("peers")
	for _, p := range m.Peers {
		p.flush()
		m.appendMsg("peers", p)
	}
}
func (m *BGPSummaryParsed) ProtoReflect() protoreflect.Message {
	m.bind("BGPSummaryParsed")
	m.flushIfDirty(m.flush)
	return m.raw()
}
func (m *BGPSummaryParsed) Reset()               { *m = *NewBGPSummaryParsed() }
func (m *BGPSummaryParsed) String() string       { return textString(m) }
func (m *BGPSummaryParsed) GetRouterId() string  { return m.RouterId }
func (m *BGPSummaryParsed) GetLocalAsn() uint32  { return m.LocalAsn }
func (m *BGPSummaryParsed) GetPeers() []*BGPPeer { return m.Peers }

func (m *BGPSummaryParsed) Load() {
	m.bind("BGPSummaryParsed")
	m.RouterId = m.getString("router_id")
	m.LocalAsn = uint32(m.getUint64("local_asn"))
	m.Peers = nil
	for _, dm := range m.loadListMessages("peers") {
		p := &BGPPeer{dyn: wrapDynamic(dm)}
		p.Load()
		m.Peers = append(m.Peers, p)
	}
}

// BGPCommunity identifies a standard community.
type BGPCommunity struct {
	dyn
	Asn   int32
	Value int32
}

func NewBGPCommunity() *BGPCommunity { return &BGPCommunity{dyn: newDyn("BGPCommunity")} }
func (m *BGPCommunity) flush() {
	m.bind("BGPCommunity")
	m.setInt32("asn", m.Asn)
	m.setInt32("value", m.Value)
}
func (m *BGPCommunity) ProtoReflect() protoreflect.Message {
	m.bind("BGPCommunity")
	m.flushIfDirty(m.flush)
	return m.raw()
}
func (m *BGPCommunity) Reset()          { *m = *NewBGPCommunity() }
func (m *BGPCommunity) String() string  { return textString(m) }
func (m *BGPCommunity) GetAsn() int32   { return m.Asn }
func (m *BGPCommunity) GetValue() int32 { return m.Value }
func (m *BGPCommunity) Load() {
	m.bind("BGPCommunity")
	m.Asn = m.getInt32("asn")
	m.Value = m.getInt32("value")
}

// BGPLargeCommunity identifies an RFC 8092 large community.
type BGPLargeCommunity struct {
	dyn
	GlobalAdmin uint32
	LocalData1  uint32
	LocalData2  uint32
}

func NewBGPLargeCommunity() *BGPLargeCommunity {
	return &BGPLargeCommunity{dyn: newDyn("BGPLargeCommunity")}
}
func (m *BGPLargeCommunity) flush() {
	m.bind("BGPLargeCommunity")
	m.setUint64("global_admin", uint64(m.GlobalAdmin))
	m.setUint64("local_data1", uint64(m.LocalData1))
	m.setUint64("local_data2", uint64(m.LocalData2))
}
func (m *BGPLargeCommunity) ProtoReflect() protoreflect.Message {
	m.bind("BGPLargeCommunity")
	m.flushIfDirty(m.flush)
	return m.raw()
}
func (m *BGPLargeCommunity) Reset()         { *m = *NewBGPLargeCommunity() }
func (m *BGPLargeCommunity) String() string { return textString(m) }

func (m *BGPLargeCommunity) GetGlobalAdmin() uint32 { return m.GlobalAdmin }
func (m *BGPLargeCommunity) GetLocalData1() uint32  { return m.LocalData1 }
func (m *BGPLargeCommunity) GetLocalData2() uint32  { return m.LocalData2 }
func (m *BGPLargeCommunity) Load() {
	m.bind("BGPLargeCommunity")
	m.GlobalAdmin = uint32(m.getUint64("global_admin"))
	m.LocalData1 = uint32(m.getUint64("local_data1"))
	m.LocalData2 = uint32(m.getUint64("local_data2"))
}
