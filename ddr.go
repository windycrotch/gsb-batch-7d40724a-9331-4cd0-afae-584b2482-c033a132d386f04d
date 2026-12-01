/*
File:    ddr.go
Version: 1.16.0
Last Updated: 30-Nov-2026 14:46 CET
Description:
  Discovery of Designated Resolvers (DDR) — RFC 9462 / RFC 9461.
  Synthesizes local `_dns.resolver.arpa` SVCB and resolver-hostname A/AAAA/HTTPS replies.

Changes:
  1.16.0 - [OPTIMIZE/DEDUP] Extracted `dohDDRService()` to deduplicate DoH ALPN
           and path templates, and simplified `localAddrIP` via `remoteIPFromAddr`.
  1.15.0 - [OPTIMIZE/DEDUP] Unified DDR response finalization and `populateSVCBValues`.
  1.14.0 - [SECURITY/FIX] Enforced `ipVersionSupport` in `ddrAddrs` and `handleDDR`.
  1.13.0 - [FIX] Applied `applyRcodeOnlyWireTTL` to all DDR responses.
  1.12.0 - [FEAT] Applied `applyRcodeOnlyWireTTL` on DDR `NODATA` responses.
  1.11.0 - [SECURITY/FIX] Enforced `enforceUDPDefenses` and `IncrReturnCode`.
  1.10.0 - [FEAT] Added `clientIP`, `protoEndpoint`, and Simple Logging support.
  1.9.0  - [SECURITY/FIX] Added RFC 2308 negative SOA on DDR NODATA.
  1.8.0  - [TIER 2] Collapsed DoH/DoT/DoQ SVCB builders into `ddrServices()`.
  1.7.0  - [REFACTOR] Applied `PreserveEDNS0` and `RcodeStr`.
*/

package main

import (
	"log"
	"net"
	"net/netip"

	"github.com/miekg/dns"
)

type ddrService struct {
	alpn    []string
	port    uint16
	dohPath string
}

func dohDDRService() ddrService {
	return ddrService{
		alpn:    []string{"h2", "h3", "http/1.1"},
		port:    ddrDoHPort,
		dohPath: "/dns-query{?dns}",
	}
}

func ddrServices() []ddrService {
	var out []ddrService
	if ddrDoHPort > 0 {
		out = append(out, dohDDRService())
	}
	if ddrDoTPort > 0 {
		out = append(out, ddrService{alpn: []string{"dot"}, port: ddrDoTPort})
	}
	if ddrDoQPort > 0 {
		out = append(out, ddrService{alpn: []string{"doq"}, port: ddrDoQPort})
	}
	return out
}

func populateSVCBValues(svcb *dns.SVCB, svc ddrService, ipv4s, ipv6s []net.IP) {
	svcb.Value = append(svcb.Value, &dns.SVCBAlpn{Alpn: svc.alpn}, &dns.SVCBPort{Port: svc.port})
	if svc.dohPath != "" {
		svcb.Value = append(svcb.Value, &dns.SVCBDoHPath{Template: svc.dohPath})
	}
	if len(ddrECHConfig) > 0 {
		svcb.Value = append(svcb.Value, &dns.SVCBECHConfig{ECH: ddrECHConfig})
	}
	if len(ipv4s) > 0 {
		svcb.Value = append(svcb.Value, &dns.SVCBIPv4Hint{Hint: ipv4s})
	}
	if len(ipv6s) > 0 {
		svcb.Value = append(svcb.Value, &dns.SVCBIPv6Hint{Hint: ipv6s})
	}
}

func handleDDR(w dns.ResponseWriter, r *dns.Msg, q dns.Question, qNameTrimmed, clientIP, clientID, protocol, protoEndpoint string) bool {
	if !cfg.Server.DDR.Enabled {
		return false
	}

	isArpa := qNameTrimmed == "_dns.resolver.arpa" && q.Qtype == dns.TypeSVCB
	if !isArpa && !ddrHostnames[qNameTrimmed] {
		return false
	}

	ipv4s, ipv6s := ddrAddrs(w)
	resp := msgPool.Get().(*dns.Msg)
	*resp = dns.Msg{}
	resp.SetReply(r)
	resp.Authoritative = true

	label := "DDR NODATA"
	if isArpa {
		label = "DDR DISCOVERY"
		services := ddrServices()
		resp.Answer = make([]dns.RR, 0, len(services))
		target := "."
		if len(ddrHostnamesList) > 0 {
			target = dns.Fqdn(ddrHostnamesList[0])
		}
		for i, svc := range services {
			rec := &dns.SVCB{
				Hdr:      dns.RR_Header{Name: q.Name, Rrtype: dns.TypeSVCB, Class: dns.ClassINET, Ttl: syntheticTTL},
				Priority: uint16(i + 1),
				Target:   target,
			}
			populateSVCBValues(rec, svc, ipv4s, ipv6s)
			resp.Answer = append(resp.Answer, rec)
		}
	} else {
		switch q.Qtype {
		case dns.TypeA:
			label = "DDR A"
			if ipVersionSupport != "ipv6" {
				for _, ip := range ipv4s {
					if v4 := ip.To4(); v4 != nil {
						resp.Answer = append(resp.Answer, &dns.A{
							Hdr: dns.RR_Header{Name: q.Name, Rrtype: dns.TypeA, Class: dns.ClassINET, Ttl: syntheticTTL},
							A:   v4,
						})
					}
				}
			}
		case dns.TypeAAAA:
			label = "DDR AAAA"
			if ipVersionSupport != "ipv4" {
				for _, ip := range ipv6s {
					if ip.To4() == nil {
						resp.Answer = append(resp.Answer, &dns.AAAA{
							Hdr:  dns.RR_Header{Name: q.Name, Rrtype: dns.TypeAAAA, Class: dns.ClassINET, Ttl: syntheticTTL},
							AAAA: ip.To16(),
						})
					}
				}
			}
		case dns.TypeHTTPS:
			if ddrDoHPort > 0 {
				label = "DDR HTTPS"
				svcb := &dns.HTTPS{SVCB: dns.SVCB{
					Hdr:      dns.RR_Header{Name: q.Name, Rrtype: dns.TypeHTTPS, Class: dns.ClassINET, Ttl: syntheticTTL},
					Priority: 1,
					Target:   ".",
				}}
				populateSVCBValues(&svcb.SVCB, dohDDRService(), ipv4s, ipv6s)
				resp.Answer = []dns.RR{svcb}
			}
		}
	}

	emptyAns := len(resp.Answer) == 0
	if emptyAns {
		SetNegativeSOA(resp, q.Name, syntheticTTL)
	}
	applyRcodeOnlyWireTTL(resp)

	rcode := resp.Rcode
	IncrReturnCode(rcode, false)
	enforceUDPDefenses(r, resp, protocol, netip.Addr{}, nil)
	_ = w.WriteMsg(resp)
	msgPool.Put(resp)

	if logQueries && logSimple {
		rcStr := RcodeStr(rcode)
		if label == "DDR NODATA" || emptyAns {
			rcStr = "NOERROR (NODATA)"
		}
		logQuerySimple(protoEndpoint, clientIP, q.Name, qtypeName(q.Qtype), rcStr, "DDR", false)
	} else if logDDR {
		if isArpa {
			log.Printf("[DDR] [%s] %s -> _dns.resolver.arpa SVCB | DDR DISCOVERY | NOERROR", protocol, clientID)
		} else {
			log.Printf("[DDR] [%s] %s -> %s %s | %s | %s",
				protocol, clientID, q.Name, qtypeName(q.Qtype), label, RcodeStr(rcode))
		}
	}
	return true
}

func localAddrIP(w dns.ResponseWriter) net.IP {
	if w == nil {
		return nil
	}
	addr := w.LocalAddr()
	if addr == nil {
		return nil
	}
	var ip net.IP
	switch a := addr.(type) {
	case *net.UDPAddr:
		ip = a.IP
	case *net.TCPAddr:
		ip = a.IP
	case *net.IPAddr:
		ip = a.IP
	default:
		ip = net.ParseIP(remoteIPFromAddr(addr))
	}
	if ip == nil || ip.IsUnspecified() {
		return nil
	}
	return ip
}

func ddrAddrs(w dns.ResponseWriter) (ipv4s, ipv6s []net.IP) {
	if ipVersionSupport != "ipv6" {
		ipv4s = ddrIPv4
	}
	if ipVersionSupport != "ipv4" {
		ipv6s = ddrIPv6
	}
	if (ipVersionSupport == "ipv6" || len(ipv4s) > 0) && (ipVersionSupport == "ipv4" || len(ipv6s) > 0) {
		return
	}
	local := localAddrIP(w)
	if local == nil {
		return
	}
	if ipVersionSupport != "ipv6" && len(ipv4s) == 0 {
		if v4 := local.To4(); v4 != nil {
			ipv4s = []net.IP{v4}
		}
	}
	if ipVersionSupport != "ipv4" && len(ipv6s) == 0 && local.To4() == nil {
		ipv6s = []net.IP{local}
	}
	return
}
