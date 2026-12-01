/*
File:    process_spoof.go
Version: 1.44.0
Last Updated: 30-Nov-2026 10:00 CET

Description:
  Spoofed Records (RRs) processor for sdproxy.
  Intercepts explicit A, AAAA, and CNAME queries matching global or
  per-group overrides (both exact domains and `/pattern/` regexes).

Changes:
  1.44.0 - [OPTIMIZE/DEDUP] Consolidated spoofed CNAME, NODATA, and A/AAAA
           response builders/dispatchers into `newSpoofReply` / `sendSpoofReply`
           and replaced repeated question-slice copies with `setQuestionName`.
  1.43.0 - [SECURITY/FIX] Unwrapped `*spoofResponseWriter` (`baseW`) on direct
           terminal replies and recognized `w.originalQname` in `WriteMsg`.
  1.42.0 - [SECURITY/FIX] Derived `soaTTL` via `extractAuthorityTTL(res.Ns)`.
  1.41.0 - [SECURITY/FIX] Preserved configured RCODE/negative TTL floors on SOA.
  1.40.0 - [SECURITY/FIX] Capped negative SOA wire TTLs by `minAliasTTL`.
  1.39.0 - [SECURITY/FIX] Clamped terminal record TTLs to `minAliasTTL`.
  1.38.0 - [FIX] Applied `applyRcodeOnlyWireTTL` to positive spoofed responses.
  1.37.0 - [SECURITY/FIX] Added cross-hop cycle tracking across Step 1.6 iterations.
  1.36.0 - [FEAT] Applied `applyRcodeOnlyWireTTL` on RCODE-only responses.
  1.35.0 - [REFACTOR/PERF] Switched `WriteMsg` to `walkBailiwickChain`.
*/

package main

import (
	"log"
	"net/netip"
	"strings"

	"github.com/miekg/dns"
)

type spoofResponseWriter struct {
	dns.ResponseWriter
	originalQname string
	cnameTarget   string
	protocol      string
	maxUDPSize    int
	qtype         uint16
}

func (w *spoofResponseWriter) WriteMsg(res *dns.Msg) error {
	targetFqdn := strings.ToLower(dns.Fqdn(w.cnameTarget))
	origFqdn := strings.ToLower(dns.Fqdn(w.originalQname))

	var chainStack [64]string
	chainNames, minAliasTTL, _ := walkBailiwickChain(res.Answer, targetFqdn, 16, &chainStack)

	var finals, cnames []dns.RR
	hasTerminal := false

	for _, rr := range res.Answer {
		rt := rr.Header().Rrtype
		ownerLower := strings.ToLower(rr.Header().Name)
		if ownerLower != origFqdn && !isValidBailiwickName(chainNames, ownerLower) {
			continue
		}
		switch {
		case rt == dns.TypeCNAME:
			cnames = append(cnames, dns.Copy(rr))
		case rt == dns.TypeDNAME || rt == dns.TypeRRSIG:
			continue
		case rt == w.qtype || w.qtype == dns.TypeANY:
			cloned := dns.Copy(rr)
			cloned.Header().Name = w.originalQname
			if minAliasTTL != ^uint32(0) && minAliasTTL > 0 && cloned.Header().Ttl > minAliasTTL {
				cloned.Header().Ttl = minAliasTTL
			}
			finals = append(finals, cloned)
			hasTerminal = true
		}
	}

	res.AuthenticatedData = false

	if hasTerminal {
		res.Answer = finals
		res.Ns = nil
	} else if len(cnames) > 0 && w.qtype != dns.TypeRRSIG {
		for i, rr := range cnames {
			if cname, ok := rr.(*dns.CNAME); ok && strings.EqualFold(dns.Fqdn(cname.Header().Name), targetFqdn) {
				cname.Header().Name = w.originalQname
				cnames[i] = cname
				break
			}
		}
		res.Answer = cnames
		res.Ns = nil
	} else {
		res.Answer = nil
	}

	setQuestionName(res, w.originalQname)

	if len(res.Extra) > 0 {
		var keptExtra []dns.RR
		for _, rr := range res.Extra {
			if rr.Header().Rrtype == dns.TypeOPT {
				keptExtra = append(keptExtra, rr)
			}
		}
		res.Extra = keptExtra
	}

	if len(res.Answer) == 0 && !res.Truncated {
		soaTTL, hasSOATTL := extractAuthorityTTL(res.Ns)
		if !hasSOATTL || soaTTL == 0 {
			soaTTL = syntheticTTL
		}
		if res.Rcode == dns.RcodeNameError || res.Rcode == dns.RcodeSuccess {
			SetNegativeSOA(res, w.originalQname, soaTTL)
			applyRcodeOnlyWireTTL(res)
			capTTL := ^uint32(0)
			if minAliasTTL != ^uint32(0) && minAliasTTL > 0 {
				capTTL = minAliasTTL
			}
			if hasSOATTL && soaTTL > 0 && soaTTL < capTTL {
				minFloor, _ := rcodeTTLBounds(res.Rcode)
				if !isHardRcodeTTLOverride(res.Rcode) && soaTTL >= minFloor {
					capTTL = soaTTL
				}
			}
			if capTTL != ^uint32(0) {
				for _, rr := range res.Ns {
					if rr.Header().Ttl > capTTL {
						rr.Header().Ttl = capTTL
					}
					if soa, ok := rr.(*dns.SOA); ok && soa.Minttl > capTTL {
						soa.Minttl = capTTL
					}
				}
			}
		} else {
			res.Ns = nil
		}
	}

	if w.protocol == "UDP" && !res.Truncated && w.maxUDPSize > 0 && res.Len() > w.maxUDPSize {
		res.Truncated = true
		res.Authoritative = false
		res.Answer = nil
		res.Ns = nil
	}

	return w.ResponseWriter.WriteMsg(res)
}

func lookupSpoofRecord(domain, clientGroup string, bypassGlobal bool) (spoofRecord, bool) {
	if clientGroup != "" {
		if gm := groupRRs[clientGroup]; gm != nil {
			if rec, ok := gm[domain]; ok {
				return rec, true
			}
		}
		for i := range groupRRRegexes[clientGroup] {
			if groupRRRegexes[clientGroup][i].re.MatchString(domain) {
				return groupRRRegexes[clientGroup][i].rec, true
			}
		}
	}

	if !bypassGlobal {
		if rec, ok := globalRRs[domain]; ok {
			return rec, true
		}
		for i := range globalRRRegexes {
			if globalRRRegexes[i].re.MatchString(domain) {
				return globalRRRegexes[i].rec, true
			}
		}
	}
	return spoofRecord{}, false
}

func handleSpoofedRecords(w *dns.ResponseWriter, r *dns.Msg, q *dns.Question, qNameTrimmed *string, clientGroup, clientIP, clientID, protocol, protoEndpoint string, bypassGlobal bool) (bool, string) {
	record, found := lookupSpoofRecord(*qNameTrimmed, clientGroup, bypassGlobal)
	if !found || (record.CNAME == "" && len(record.IPs) == 0) {
		return false, ""
	}

	baseW := *w
	originalQname := q.Name
	var lastAlias string
	var visited [10]string
	visitedCount := 0

	if srw, ok := (*w).(*spoofResponseWriter); ok && srw.originalQname != "" {
		baseW = srw.ResponseWriter
		originalQname = srw.originalQname
		if origClean := lowerTrimDot(srw.originalQname); origClean != "" {
			visited[visitedCount] = origClean
			visitedCount++
		}
		if srw.cnameTarget != "" && (visitedCount == 0 || visited[visitedCount-1] != srw.cnameTarget) {
			visited[visitedCount] = srw.cnameTarget
			visitedCount++
		}
	}

	newSpoofReply := func() *dns.Msg {
		resp := msgPool.Get().(*dns.Msg)
		*resp = dns.Msg{}
		resp.SetReply(r)
		resp.Authoritative = true
		setQuestionName(resp, originalQname)
		return resp
	}

	sendSpoofReply := func(resp *dns.Msg, isNullIP bool) {
		applyRcodeOnlyWireTTL(resp)
		IncrReturnCode(resp.Rcode, isNullIP)
		if resp.Rcode == dns.RcodeNameError {
			IncrNXDomain(lowerTrimDot(originalQname))
		}
		enforceUDPDefenses(r, resp, protocol, netip.Addr{}, nil)
		_ = baseW.WriteMsg(resp)
		msgPool.Put(resp)
	}

	for hop := 0; hop < 8 && record.CNAME != ""; hop++ {
		targetClean := lowerTrimDot(record.CNAME)
		if targetClean == "" || strings.EqualFold(*qNameTrimmed, targetClean) || !isValidQNAME(targetClean, dns.TypeA) {
			break
		}
		cycle := false
		for i := 0; i < visitedCount; i++ {
			if visited[i] == targetClean {
				cycle = true
				break
			}
		}
		if cycle {
			break
		}
		if visitedCount < len(visited) {
			visited[visitedCount] = *qNameTrimmed
			visitedCount++
		}

		if q.Qtype == dns.TypeCNAME {
			resp := newSpoofReply()
			resp.Answer = []dns.RR{&dns.CNAME{
				Hdr:    dns.RR_Header{Name: originalQname, Rrtype: dns.TypeCNAME, Class: dns.ClassINET, Ttl: syntheticTTL},
				Target: dns.Fqdn(targetClean),
			}}
			sendSpoofReply(resp, false)
			if logQueries {
				if logSimple {
					logQuerySimple(protoEndpoint, clientIP, originalQname, "CNAME", "NOERROR", "RRs CNAME ("+targetClean+")", false)
				} else {
					log.Printf("[DNS] [%s] %s -> %s CNAME | [SPOOFED CNAME] | NOERROR", protocol, clientID, originalQname)
				}
			}
			return true, ""
		}

		q.Name = dns.Fqdn(targetClean)
		*qNameTrimmed = targetClean
		lastAlias = targetClean

		nextRec, nextFound := lookupSpoofRecord(targetClean, clientGroup, bypassGlobal)
		if !nextFound || (nextRec.CNAME == "" && len(nextRec.IPs) == 0) {
			record = spoofRecord{}
			break
		}
		record = nextRec
	}

	if lastAlias != "" {
		qSlice := make([]dns.Question, len(r.Question))
		copy(qSlice, r.Question)
		qSlice[0] = *q
		r.Question = qSlice

		if len(record.IPs) == 0 {
			if srw, ok := (*w).(*spoofResponseWriter); ok {
				srw.cnameTarget = lastAlias
				return false, lastAlias
			}
			maxUDP := 512
			if opt := r.IsEdns0(); opt != nil && int(opt.UDPSize()) >= 512 {
				maxUDP = min(int(opt.UDPSize()), 1232)
			}
			*w = &spoofResponseWriter{
				ResponseWriter: baseW,
				originalQname:  originalQname,
				cnameTarget:    lastAlias,
				protocol:       protocol,
				maxUDPSize:     maxUDP,
				qtype:          q.Qtype,
			}
			return false, lastAlias
		}
	}

	if len(record.IPs) == 0 {
		return false, lastAlias
	}

	if q.Qtype != dns.TypeA && q.Qtype != dns.TypeAAAA {
		IncrPolicyBlock()
		resp := newSpoofReply()
		SetNegativeSOA(resp, originalQname, syntheticTTL)
		sendSpoofReply(resp, false)
		if logQueries {
			if logSimple {
				logQuerySimple(protoEndpoint, clientIP, originalQname, qtypeName(q.Qtype), "NOERROR (NODATA)", "RRs", false)
			} else {
				log.Printf("[DNS] [%s] %s -> %s %s | [SPOOFED] Unsupported Type | NODATA", protocol, clientID, originalQname, qtypeName(q.Qtype))
			}
		}
		return true, ""
	}

	resp := newSpoofReply()
	isNullIP := false
	for _, ip := range record.IPs {
		if q.Qtype == dns.TypeA && ip.Is4() {
			isNullIP = isNullIP || ip.IsUnspecified()
			resp.Answer = append(resp.Answer, &dns.A{
				Hdr: dns.RR_Header{Name: originalQname, Rrtype: dns.TypeA, Class: dns.ClassINET, Ttl: syntheticTTL},
				A:   ip.AsSlice(),
			})
		} else if q.Qtype == dns.TypeAAAA && ip.Is6() {
			isNullIP = isNullIP || ip.IsUnspecified()
			resp.Answer = append(resp.Answer, &dns.AAAA{
				Hdr:  dns.RR_Header{Name: originalQname, Rrtype: dns.TypeAAAA, Class: dns.ClassINET, Ttl: syntheticTTL},
				AAAA: ip.AsSlice(),
			})
		}
	}

	hasAnswers := len(resp.Answer) > 0
	if !hasAnswers {
		SetNegativeSOA(resp, originalQname, syntheticTTL)
	}
	if isNullIP {
		IncrPolicyBlock()
		RecordBlockEvent(clientIP, lowerTrimDot(originalQname), "RRs (NULL-IP)")
	}
	sendSpoofReply(resp, isNullIP)

	if logQueries {
		if logSimple {
			rcStr := "NOERROR"
			if !hasAnswers {
				rcStr = "NOERROR (NODATA)"
			} else if isNullIP {
				rcStr = "NOERROR (NULL-IP)"
			}
			logQuerySimple(protoEndpoint, clientIP, originalQname, qtypeName(q.Qtype), rcStr, "RRs IP", false)
		} else {
			rcStr := "NOERROR"
			if isNullIP {
				rcStr = "NOERROR (NULL-IP)"
			}
			log.Printf("[DNS] [%s] %s -> %s %s | [SPOOFED IP] | %s", protocol, clientID, originalQname, qtypeName(q.Qtype), rcStr)
		}
	}

	return true, ""
}
