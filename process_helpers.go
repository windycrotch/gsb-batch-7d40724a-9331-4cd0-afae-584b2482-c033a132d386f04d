/*
File:    process_helpers.go
Version: 1.25.0
Last Updated: 30-Nov-2026 10:00 CET

Description:
  Synchronization pools, string builders, and high-performance global
  utilities for the sdproxy DNS processing pipeline.

Changes:
  1.25.0 - [OPTIMIZE/PERF] Avoided intermediate heap allocation in `buildClientID`,
           tightened `cleanUpstreamHost` and `extractIPFromPTR`, and simplified
           `PreserveEDNS0`.
  1.24.0 - [SECURITY/FIX] Hardened `PreserveEDNS0` to emit sanitized `dns.OPT`.
  1.23.1 - [CLEANUP] Direct `uint32` signature on `SetNegativeSOA`.
  1.23.0 - [FEAT] Added `formatProtoEndpoint`, `qtypeName`, and `logQuerySimple`.
  1.22.0 - [SECURITY/FIX] Added `bypassPolicies` and `bypassLocal` to `buildSFKey`.
  1.21.0 - [FEAT] Added `appendClientEDNS` for EDNS0 MAC & ECS log enrichment.
  1.20.0 - [FEAT] Added ECS log enrichment.
  1.19.0 - [PERF] Zero-Sprintf `RcodeStr`.
  1.18.0 - [SECURITY/FIX] Fixed IPv6 nibble indexing in `extractIPFromPTR`.
  1.17.0 - [SECURITY/FIX] Added `RecursionDesired` to `buildSFKey`.
*/

package main

import (
	"errors"
	"log"
	"net"
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/miekg/dns"
	"golang.org/x/sync/singleflight"
)

var ErrSilentDrop = errors.New("silent_drop")

var clientIDPool = sync.Pool{New: func() any { return new(strings.Builder) }}

var sfGroup singleflight.Group

type sfResult struct {
	msg  *dns.Msg
	addr string
}

var coalescedTotal atomic.Int64

const revalSemCap = 32

var revalSem = make(chan struct{}, revalSemCap)

var msgPool = sync.Pool{New: func() any { return new(dns.Msg) }}

func formatProtoEndpoint(proto, port, path string) string {
	if port == "" && path == "" {
		return proto
	}
	sb := clientIDPool.Get().(*strings.Builder)
	sb.Reset()
	sb.WriteString(proto)
	if port != "" {
		sb.WriteByte(':')
		sb.WriteString(port)
	}
	if path != "" {
		if path[0] != '/' {
			sb.WriteByte('/')
		}
		sb.WriteString(path)
	}
	s := sb.String()
	clientIDPool.Put(sb)
	return s
}

func qtypeName(qtype uint16) string {
	if s, ok := dns.TypeToString[qtype]; ok {
		return s
	}
	return "TYPE" + itoa64(int64(qtype))
}

func logQuerySimple(protoEndpoint, clientIP, qName, qTypeStr, rcodeStr, policyUsed string, cacheHit bool) {
	if !logQueries {
		return
	}
	cacheStr := "MISS"
	if cacheHit {
		cacheStr = "HIT"
	}
	if policyUsed == "" {
		policyUsed = "default"
	}
	log.Printf("[DNS] [%s] %s -> %s %s | %s | Policy: %s | Cache: %s",
		protoEndpoint, clientIP, qName, qTypeStr, rcodeStr, policyUsed, cacheStr)
}

func buildClientID(ip, name string, addr netip.Addr) string {
	if name == "" && !logASNDetails {
		return ip
	}

	sb := clientIDPool.Get().(*strings.Builder)
	sb.Reset()
	sb.WriteString(ip)
	if name != "" {
		sb.WriteString(" (")
		sb.WriteString(name)
		sb.WriteByte(')')
	}

	if logASNDetails {
		asn, asnName, asnCountry := LookupASNDetails(addr)
		if asn != "" {
			sb.WriteString(" [")
			sb.WriteString(asn)
			if asnName != "" {
				sb.WriteByte(' ')
				sb.WriteString(asnName)
			}
			if asnCountry != "" {
				sb.WriteString(", ")
				sb.WriteString(asnCountry)
			}
			sb.WriteByte(']')
		} else if addr.IsValid() && !addr.IsPrivate() && !addr.IsLoopback() && !addr.IsLinkLocalUnicast() {
			sb.WriteString(" [UNKNOWN-ASN]")
		}
	}

	s := sb.String()
	clientIDPool.Put(sb)
	return s
}

func appendClientEDNS(clientID string, ecsAddr netip.Addr, ecsPrefix netip.Prefix, ednsMAC string) string {
	if !ecsAddr.IsValid() && ednsMAC == "" {
		return clientID
	}
	sb := clientIDPool.Get().(*strings.Builder)
	sb.Reset()
	sb.WriteString(clientID)
	if ecsAddr.IsValid() {
		sb.WriteString(" [ECS: ")
		sb.WriteString(ecsAddr.String())
		if ecsPrefix.IsValid() {
			sb.WriteByte('/')
			sb.WriteString(itoa64(int64(ecsPrefix.Bits())))
		}
		sb.WriteByte(']')
	}
	if ednsMAC != "" {
		sb.WriteString(" [MAC: ")
		sb.WriteString(ednsMAC)
		sb.WriteByte(']')
	}
	s := sb.String()
	clientIDPool.Put(sb)
	return s
}

func buildSFKey(name string, qtype, qclass, routeIdx uint16, doBit, cdBit, bypassGlobal, bypassPolicies, bypassLocal, recursionDesired bool, clientName, clientGroup, ecs string) string {
	var sb strings.Builder
	sb.Grow(len(name) + 10 + len(clientName) + len(clientGroup) + len(ecs))

	sb.WriteString(name)
	sb.WriteByte(0)
	sb.WriteByte(byte(qtype >> 8))
	sb.WriteByte(byte(qtype))
	sb.WriteByte(byte(qclass >> 8))
	sb.WriteByte(byte(qclass))
	sb.WriteByte(byte(routeIdx >> 8))
	sb.WriteByte(byte(routeIdx))

	var flags byte
	if doBit {
		flags |= 1
	}
	if cdBit {
		flags |= 2
	}
	if bypassGlobal {
		flags |= 4
	}
	if recursionDesired {
		flags |= 8
	}
	if bypassPolicies {
		flags |= 16
	}
	if bypassLocal {
		flags |= 32
	}
	sb.WriteByte(flags)
	sb.WriteByte(0)
	sb.WriteString(clientName)
	sb.WriteByte(0)
	// Partition in-flight work by the resolved client group as well, so a
	// miss for group A can never be coalesced onto a miss for group B even
	// when both select the same upstream route.
	sb.WriteString(clientGroup)
	sb.WriteByte(0)
	sb.WriteString(ecs)
	return sb.String()
}

func cleanUpstreamHost(s string) string {
	if s == "" {
		return ""
	}
	echMarker := ""
	if strings.Contains(s, "+ECH://") {
		echMarker = "[ECH] "
	}
	if idx := strings.Index(s, "://"); idx >= 0 {
		s = s[idx+3:]
	}
	hostPart, ipPart, hasIP := strings.Cut(s, " (")
	if slashIdx := strings.IndexByte(hostPart, '/'); slashIdx >= 0 {
		hostPart = hostPart[:slashIdx]
	}
	if hasIP {
		ipPart = strings.TrimSuffix(ipPart, ")")
		if host, _, err := net.SplitHostPort(ipPart); err == nil {
			ipPart = host
		}
		return echMarker + hostPart + " (" + ipPart + ")"
	}
	if host, _, err := net.SplitHostPort(hostPart); err == nil {
		hostPart = host
	}
	return echMarker + hostPart
}

func parseHexNibble(b byte) byte {
	switch {
	case b >= '0' && b <= '9':
		return b - '0'
	case b >= 'a' && b <= 'f':
		return b - 'a' + 10
	case b >= 'A' && b <= 'F':
		return b - 'A' + 10
	}
	return 16
}

func extractIPFromPTR(name string) string {
	if strings.HasSuffix(name, ".in-addr.arpa") {
		p := name[:len(name)-13]
		var b [4]byte
		var octet, val int
		var hasVal bool

		for i := 0; i < len(p); i++ {
			c := p[i]
			if c == '.' {
				if !hasVal || octet >= 3 {
					return ""
				}
				b[3-octet] = byte(val)
				octet++
				val, hasVal = 0, false
			} else if c >= '0' && c <= '9' {
				val = val*10 + int(c-'0')
				if val > 255 {
					return ""
				}
				hasVal = true
			} else {
				return ""
			}
		}
		if !hasVal || octet != 3 {
			return ""
		}
		b[0] = byte(val)
		return netip.AddrFrom4(b).String()
	}

	if strings.HasSuffix(name, ".ip6.arpa") {
		p := name[:len(name)-9]
		if len(p) != 63 {
			return ""
		}
		var b [16]byte
		for i := 0; i < 16; i++ {
			hi := parseHexNibble(p[62-(i*4)])
			lo := parseHexNibble(p[60-(i*4)])
			if hi > 15 || lo > 15 {
				return ""
			}
			b[i] = (hi << 4) | lo
		}
		return netip.AddrFrom16(b).String()
	}
	return ""
}

func SetNegativeSOA(msg *dns.Msg, name string, ttl uint32) {
	msg.Ns = []dns.RR{&dns.SOA{
		Hdr: dns.RR_Header{Name: name, Rrtype: dns.TypeSOA, Class: dns.ClassINET, Ttl: ttl},
		Ns:  "ns.sdproxy.", Mbox: "hostmaster.sdproxy.",
		Serial: 1, Refresh: 3600, Retry: 600, Expire: 86400, Minttl: ttl,
	}}
}

func PreserveEDNS0(req, resp *dns.Msg) {
	if req == nil || resp == nil {
		return
	}
	if opt := req.IsEdns0(); opt != nil {
		respOpt := &dns.OPT{Hdr: dns.RR_Header{Name: ".", Rrtype: dns.TypeOPT}}
		respOpt.SetUDPSize(min(max(opt.UDPSize(), 512), 1232))
		if opt.Do() {
			respOpt.SetDo()
		}
		resp.Extra = append(resp.Extra, respOpt)
	}
}

func RcodeStr(rcode int) string {
	if str, ok := dns.RcodeToString[rcode]; ok {
		return str
	}
	return "RCODE:" + itoa64(int64(rcode))
}

func ParsePrefixUnmapped(s string) (netip.Prefix, error) {
	prefix, err := netip.ParsePrefix(s)
	if err != nil {
		return prefix, err
	}
	if prefix.Addr().Is4In6() {
		prefix = netip.PrefixFrom(prefix.Addr().Unmap(), max(prefix.Bits()-96, 0))
	}
	return prefix, nil
}
