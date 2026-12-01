/*
File:    process_local.go
Version: 1.19.0
Last Updated: 30-Nov-2026 09:42 CET

Description:
  Intercepts queries for locally known hosts or DHCP leases and serves local
  A, AAAA, PTR, and NODATA responses without upstream forwarding.

Changes:
  1.19.0 - [OPTIMIZE/DEDUP] Merged duplicate local-identity `NODATA` builders,
           unified wire-TTL/cache/UDP-defense dispatch into `sendLocalResp`, and
           switched null-IP detection to `hasNullIPAnswer`.
  1.18.0 - [FIX] Switched local-identity caching to `CacheSetLocal` (`routeLocalTag`).
  1.17.0 - [FIX] Applied `applyRcodeOnlyWireTTL` on positive local responses.
  1.16.0 - [FEAT] Applied `applyRcodeOnlyWireTTL` on local identity `NODATA`.
  1.15.0 - [FIX] Added `IncrReturnCode` calls on local `NODATA` and `PTR`.
  1.14.0 - [SECURITY/FIX] Enforced `enforceUDPDefenses` and used `originalQNameTrimmed`.
  1.13.0 - [FEAT] Added `protoEndpoint` and Simple Logging Mode support.
  1.12.0 - [SECURITY/FIX] Resolved msgPool leak when `spoofedAlias` is non-empty.
  1.11.1 - [SECURITY/FIX] Prevented `NODATA` hijack on active `spoofedAlias`.
  1.11.0 - [LOGGING/FIX] Included `matchInfo` within `NODATA` responses.
*/

package main

import (
	"fmt"
	"log"
	"net/netip"

	"github.com/miekg/dns"
)

func handleLocalIdentity(w dns.ResponseWriter, r *dns.Msg, q dns.Question, qNameTrimmed, clientID, clientIP, protocol, protoEndpoint, routeName, routeOriginType string, bypassLocal bool, cacheKey DNSCacheKey, parentalForcedTTL uint32, originalQName, spoofedAlias string) bool {
	if bypassLocal {
		return false
	}

	sendLocalResp := func(resp *dns.Msg, isNullIP, capTTL bool) {
		applyRcodeOnlyWireTTL(resp)
		if cacheLocalIdentity {
			CacheSetLocal(cacheKey, resp)
		}
		if capTTL && parentalForcedTTL > 0 {
			CapResponseTTL(resp, parentalForcedTTL)
		}
		IncrReturnCode(resp.Rcode, isNullIP)
		enforceUDPDefenses(r, resp, protocol, netip.Addr{}, nil)
		_ = w.WriteMsg(resp)
		msgPool.Put(resp)
	}

	logLocalStatus := func(statusBase, match, rcodeSuffix string) {
		matchInfo := ""
		if match != "" && match != qNameTrimmed {
			matchInfo = " (matched " + match + ")"
		}
		if spoofedAlias != "" {
			statusBase = fmt.Sprintf("SPOOFED ALIAS (%s) | %s", spoofedAlias, statusBase)
		}
		log.Printf("[DNS] [%s] %s -> %s %s | ROUTE: %s (%s) | %s%s | %s",
			protocol, clientID, originalQName, qtypeName(q.Qtype),
			routeName, routeOriginType, statusBase, matchInfo, rcodeSuffix)
	}

	serveLocalNODATA := func(resp *dns.Msg, match string) bool {
		SetNegativeSOA(resp, q.Name, syntheticTTL)
		sendLocalResp(resp, false, false)
		if logQueries {
			if logSimple {
				logQuerySimple(protoEndpoint, clientIP, originalQName, qtypeName(q.Qtype), "NOERROR (NODATA)", "Local Identity", false)
			} else {
				logLocalStatus("LOCAL", match, "NOERROR (NODATA)")
			}
		}
		return true
	}

	switch q.Qtype {
	case dns.TypeA, dns.TypeAAAA:
		addrs, match := LookupIPsByNameLower(qNameTrimmed)
		if len(addrs) == 0 {
			return false
		}
		resp := msgPool.Get().(*dns.Msg)
		*resp = dns.Msg{}
		resp.SetReply(r)
		resp.Authoritative = true
		resp.Answer = make([]dns.RR, 0, len(addrs))

		for _, addr := range addrs {
			switch {
			case addr.Is4() && q.Qtype == dns.TypeA:
				resp.Answer = append(resp.Answer, &dns.A{
					Hdr: dns.RR_Header{Name: q.Name, Rrtype: dns.TypeA, Class: dns.ClassINET, Ttl: syntheticTTL},
					A:   addr.AsSlice(),
				})
			case addr.Is6() && !addr.Is4In6() && q.Qtype == dns.TypeAAAA:
				resp.Answer = append(resp.Answer, &dns.AAAA{
					Hdr:  dns.RR_Header{Name: q.Name, Rrtype: dns.TypeAAAA, Class: dns.ClassINET, Ttl: syntheticTTL},
					AAAA: addr.AsSlice(),
				})
			}
		}

		if len(resp.Answer) == 0 {
			if spoofedAlias != "" {
				msgPool.Put(resp)
				return false
			}
			return serveLocalNODATA(resp, match)
		}

		isNullIP := hasNullIPAnswer(resp)
		if isNullIP {
			IncrPolicyBlock()
			RecordBlockEvent(clientIP, lowerTrimDot(originalQName), "Local Hosts (NULL-IP)")
		}
		sendLocalResp(resp, isNullIP, true)

		if logQueries {
			if logSimple {
				rcStr, polStr := "NOERROR", "Local Identity"
				if isNullIP {
					rcStr, polStr = "NOERROR (NULL-IP)", "Local Identity Block"
				}
				logQuerySimple(protoEndpoint, clientIP, originalQName, qtypeName(q.Qtype), rcStr, polStr, false)
			} else if isNullIP {
				logLocalStatus("LOCAL BLOCK", match, "NOERROR (NULL-IP)")
			} else {
				logLocalStatus("LOCAL", match, "NOERROR")
			}
		}
		return true

	case dns.TypePTR:
		names := LookupNamesByARPA(qNameTrimmed)
		if len(names) == 0 {
			return false
		}
		resp := msgPool.Get().(*dns.Msg)
		*resp = dns.Msg{}
		resp.SetReply(r)
		resp.Authoritative = true
		resp.Answer = make([]dns.RR, len(names))
		for i, name := range names {
			resp.Answer[i] = &dns.PTR{
				Hdr: dns.RR_Header{Name: q.Name, Rrtype: dns.TypePTR, Class: dns.ClassINET, Ttl: syntheticTTL},
				Ptr: dns.Fqdn(name),
			}
		}

		sendLocalResp(resp, false, true)
		if logQueries {
			if logSimple {
				logQuerySimple(protoEndpoint, clientIP, originalQName, "PTR", "NOERROR", "Local Identity", false)
			} else {
				log.Printf("[DNS] [%s] %s -> %s PTR | ROUTE: %s (%s) | LOCAL | NOERROR",
					protocol, clientID, originalQName, routeName, routeOriginType)
			}
		}
		return true

	default:
		if spoofedAlias != "" {
			return false
		}
		addrs, match := LookupIPsByNameLower(qNameTrimmed)
		if len(addrs) == 0 {
			return false
		}
		resp := msgPool.Get().(*dns.Msg)
		*resp = dns.Msg{}
		resp.SetReply(r)
		resp.Authoritative = true
		return serveLocalNODATA(resp, match)
	}
}
