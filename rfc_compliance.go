/*
File:    rfc_compliance.go
Version: 1.21.0
Last Updated: 01-Dec-2026 14:32 CET
Description:
  RFC Compliance & CNAME/DNAME Indirection validation engine for sdproxy.
  Enforces structural invariants across NS, MX, SRV, SOA, PTR, CNAME, and DNAME.

Changes:
  1.21.0 - [FIX/OPTIMIZE] Checked `fullMsgRcode` in `probeDomainNSIndirection`,
           `probeTargetHasCNAME`, and `inspectMsgRFCCompliance` so `SERVFAIL` /
           `REFUSED` / Extended RCODE errors are cached with `rfcFailTTL` (60s)
           instead of `rfcNegTTL` (15m); fixed `PTR` cross-apex false positives
           under `strict: true` when probing out-of-packet PTR targets; guarded
           nil RRs; and deduplicated NS/MX/SRV/SOA/PTR indirection checks via
           `checkIndirection`, `SetWithZone`, `clampProbeTTL`, and
           `checkProbeCandidates` (~75 lines removed).
  1.20.0 - [OPTIMIZE/DEDUP] Wired `walkProbeAncestors`, `raceDomainProbes`,
           `isProtectedZoneBoundary`, and `expandDNAMEAliases`.
  1.19.0 - [OPTIMIZE/DEDUP] Unified `InitRFCCompliance` via `parseFeatureAction`
           and delegated probe/verdict helpers onto `probeTargetParams` and `queryCtx`.
  1.18.0 - [SECURITY/CONCURRENCY] Isolated sub-probes inside `probeDomainNSIndirection`
           SingleFlight and tracked transient probe failures (`matchedTag: "fail"`).
  1.17.0 - [SECURITY/FIX] Used `isSynth` from `CacheGet` and added nil `group` guards.
  1.16.0 - [SECURITY/FIX] Checked `exceeded` returned by `walkBailiwickChain`.
  1.15.0 - [REFACTOR/PERF] Switched to shared `probeVerdictCache` and `walkBailiwickChain`.
  1.14.0 - [PERF/FIX] Guarded `CacheSetSynth` with `!cacheHit`.
  1.13.0 - [PERF/FIX] Added `allowNetworkProbe` to `probeTargetHasCNAME`.
  1.12.0 - [FIX] Recorded `IncrPolicyBlock()` and `RecordBlockEvent()` in `LOG` mode.
*/

package main

import (
	"context"
	"log"
	"net/netip"
	"slices"
	"strings"
	"time"

	"github.com/miekg/dns"
	"golang.org/x/sync/singleflight"
)

const (
	rfcMinTTL          = 300 * time.Second
	rfcMaxTTL          = 3600 * time.Second
	rfcNegTTL          = 900 * time.Second
	rfcFailTTL         = 60 * time.Second
	rfcProbeBudget     = 1500 * time.Millisecond
	rfcMaxTargetProbes = 4
)

var (
	rfcAction     string
	rfcActionCode int
	rfcStrict     bool

	rfcCheckNS    bool
	rfcCheckMX    bool
	rfcCheckSRV   bool
	rfcCheckSOA   bool
	rfcCheckPTR   bool
	rfcCheckCNAME bool

	rfcCache   *probeVerdictCache
	rfcSFGroup singleflight.Group
)

func InitRFCCompliance() {
	var ok bool
	ok, rfcAction, rfcActionCode = parseFeatureAction(cfg.Server.RFCCompliance.Action, "RFC-COMPLIANCE", "server.rfc_compliance.action", false)
	if !ok {
		hasRFCCompliance = false
		return
	}

	rfcStrict = cfg.Server.RFCCompliance.Strict
	rfcCheckNS, rfcCheckMX, rfcCheckSRV, rfcCheckSOA, rfcCheckPTR, rfcCheckCNAME = false, false, false, false, false, false

	flagByName := map[string]*bool{
		"NS": &rfcCheckNS, "MX": &rfcCheckMX, "SRV": &rfcCheckSRV,
		"SOA": &rfcCheckSOA, "PTR": &rfcCheckPTR, "CNAME": &rfcCheckCNAME,
	}
	allOrder := []string{"NS", "MX", "SRV", "SOA", "PTR", "CNAME"}

	var activeChecks []string
	if len(cfg.Server.RFCCompliance.Checks) == 0 {
		for _, k := range []string{"NS", "MX", "SRV", "SOA", "CNAME"} {
			*flagByName[k] = true
			activeChecks = append(activeChecks, k)
		}
	} else {
		seen := make(map[string]bool, 6)
		for _, raw := range cfg.Server.RFCCompliance.Checks {
			for _, tok := range strings.Split(raw, ",") {
				c := strings.ToUpper(strings.TrimSpace(tok))
				if c == "ALL" || c == "*" {
					for _, k := range allOrder {
						*flagByName[k], seen[k] = true, true
					}
					activeChecks = allOrder
					continue
				}
				if fp, exists := flagByName[c]; exists && !seen[c] {
					*fp, seen[c] = true, true
					activeChecks = append(activeChecks, c)
				}
			}
		}
	}

	if len(activeChecks) == 0 {
		hasRFCCompliance = false
		rfcAction = "DISABLED"
		return
	}

	rfcCache = newProbeVerdictCache()
	hasRFCCompliance = true

	if logSystem {
		log.Printf("[RFC-COMPLIANCE] Active (Action: %s, Strict Cross-Apex: %v, Checks: %s)",
			rfcAction, rfcStrict, strings.Join(activeChecks, ", "))
	}
}

func getRFCCache(key probeCacheKey, now int64) (probeCacheEntry, bool) {
	return rfcCache.Get(key, now)
}

func setRFCCache(key probeCacheKey, entry probeCacheEntry, now int64) {
	rfcCache.Set(key, entry, now)
}

func sameDomainApex(a, b string) bool {
	ca, cb := lowerTrimDot(a), lowerTrimDot(b)
	if ca == "" || cb == "" {
		return false
	}
	if ca == cb {
		return true
	}
	apexA, _ := extractETLDPlusOne(ca)
	apexB, _ := extractETLDPlusOne(cb)
	return apexA != "" && apexA == apexB
}

func isIndirectionActionable(refName, cnameTarget string) bool {
	return !rfcStrict || !sameDomainApex(refName, cnameTarget)
}

func isIPLiteralHost(h string) bool {
	clean := lowerTrimDot(h)
	if clean == "" {
		return false
	}
	_, err := netip.ParseAddr(clean)
	return err == nil
}

func expandDNAMEAliases(validNames []string, ownerClean, dTarg string, cnames *map[string]string) {
	for _, vn := range validNames {
		vnClean := strings.TrimSuffix(vn, ".")
		if hasDotSuffix(vnClean, ownerClean) {
			if synthTarget := lowerTrimDot(vnClean[:len(vnClean)-len(ownerClean)] + dTarg); len(synthTarget) <= 253 {
				if *cnames == nil {
					*cnames = make(map[string]string, 4)
				}
				if _, exists := (*cnames)[vnClean]; !exists {
					(*cnames)[vnClean] = synthTarget
				}
			}
		}
	}
}

func resolveCNAMEChainTarget(cnames map[string]string, dnames [][2]string, startOwner, refOwner string) (target string, found bool, hasLoop bool) {
	step := func(name string) (string, bool) {
		if next, ok := cnames[name]; ok && next != "" {
			return next, true
		}
		for _, dn := range dnames {
			if hasDotSuffix(name, dn[0]) {
				if synth := lowerTrimDot(name[:len(name)-len(dn[0])] + dn[1]); len(synth) <= 253 && synth != "" {
					return synth, true
				}
			}
		}
		return "", false
	}

	cur, ok := step(startOwner)
	if !ok {
		return "", false, false
	}
	var visited [10]string
	visited[0] = startOwner
	visitedCount := 1
	last := cur

	for range 8 {
		if slices.Contains(visited[:visitedCount], cur) {
			return cur, true, true
		}
		if visitedCount < len(visited) {
			visited[visitedCount] = cur
			visitedCount++
		}
		if rfcStrict && (!sameDomainApex(refOwner, cur) || !sameDomainApex(startOwner, cur)) {
			last = cur
		}
		next, exists := step(cur)
		if !exists {
			break
		}
		if !rfcStrict {
			last = next
		}
		cur = next
	}
	return last, true, false
}

func probeTargetHasCNAME(parentCtx context.Context, p probeTargetParams, target string, allowNetworkProbe bool) (hasCNAME bool, cnameTarget string, probeOK bool) {
	cleanTarget := lowerTrimDot(target)
	if cleanTarget == "" || len(cleanTarget) > 253 {
		return false, "", true
	}

	now := time.Now().UnixNano()
	ck := probeCacheKey{routeIdx: p.routeIdx, kind: 2, domain: cleanTarget}
	if entry, ok := getRFCCache(ck, now); ok {
		return entry.positive, entry.secondary, entry.matchedTag != "fail"
	}
	if parentCtx.Err() != nil {
		return false, "", false
	}

	fqdn := dns.Fqdn(cleanTarget)
	extractAlias := func(msg *dns.Msg) (bool, string, time.Duration, bool) {
		if msg == nil {
			return false, "", rfcFailTTL, false
		}
		if rc := fullMsgRcode(msg); rc != dns.RcodeSuccess && rc != dns.RcodeNameError {
			return false, "", rfcFailTTL, false
		}
		var chainBuf [64]string
		validNames, _, exceeded := walkBailiwickChain(msg.Answer, fqdn, 8, &chainBuf)
		if exceeded {
			return false, "", rfcFailTTL, false
		}

		minTTL := uint32(3600)
		var cnameMap map[string]string
		var dnameList [][2]string

		for _, rr := range msg.Answer {
			if rr == nil || !isValidBailiwickName(validNames, strings.ToLower(rr.Header().Name)) {
				continue
			}
			switch r := rr.(type) {
			case *dns.CNAME:
				if cnameMap == nil {
					cnameMap = make(map[string]string, 4)
				}
				cnameMap[lowerTrimDot(r.Hdr.Name)] = lowerTrimDot(r.Target)
				if r.Hdr.Ttl > 0 && r.Hdr.Ttl < minTTL {
					minTTL = r.Hdr.Ttl
				}
			case *dns.DNAME:
				dnameList = append(dnameList, [2]string{lowerTrimDot(r.Hdr.Name), lowerTrimDot(r.Target)})
				if r.Hdr.Ttl > 0 && r.Hdr.Ttl < minTTL {
					minTTL = r.Hdr.Ttl
				}
			}
		}

		if resolved, ok, _ := resolveCNAMEChainTarget(cnameMap, dnameList, cleanTarget, cleanTarget); ok {
			return true, resolved, clampProbeTTL(minTTL, rfcMinTTL, rfcMaxTTL), true
		}
		return false, "", rfcNegTTL, true
	}

	buildCacheEntry := func(msg *dns.Msg) (probeCacheEntry, bool) {
		isAlias, aliasTarg, ttl, valid := extractAlias(msg)
		tag := ""
		if !valid {
			tag = "fail"
		}
		return probeCacheEntry{
			positive:   isAlias,
			matchedTag: tag,
			secondary:  aliasTarg,
			expireNano: time.Now().Add(ttl).UnixNano(),
		}, valid
	}

	checkMainCache := func(storeNow int64) (probeCacheEntry, bool, bool) {
		var cached probeCacheEntry
		var valid bool
		for _, qtype := range [3]uint16{dns.TypeA, dns.TypeAAAA, dns.TypeCNAME} {
			if p.tryMainCache(cleanTarget, qtype, func(pooled *dns.Msg) bool {
				cached, valid = buildCacheEntry(pooled)
				setRFCCache(ck, cached, storeNow)
				return true
			}) {
				return cached, valid, true
			}
		}
		return probeCacheEntry{}, false, false
	}

	if !allowNetworkProbe || p.group == nil {
		if entry, valid, hit := checkMainCache(now); hit {
			return entry.positive, entry.secondary, valid
		}
		return false, "", false
	}

	sfKey := "t|" + itoa64(int64(p.routeIdx)) + "|" + cleanTarget
	resCh := rfcSFGroup.DoChan(sfKey, func() (any, error) {
		nowInner := time.Now().UnixNano()
		if entry, ok := getRFCCache(ck, nowInner); ok {
			return entry, nil
		}
		if entry, _, hit := checkMainCache(nowInner); hit {
			return entry, nil
		}

		ctx, cancel := context.WithTimeout(WithBypassUpstreamThrottle(context.Background()), rfcProbeBudget)
		resp, ok := p.exchangeProbe(ctx, fqdn, dns.TypeA)
		cancel()

		var entry probeCacheEntry
		if !ok {
			entry = probeCacheEntry{
				positive:   false,
				matchedTag: "fail",
				expireNano: time.Now().Add(rfcFailTTL).UnixNano(),
			}
		} else {
			entry, _ = buildCacheEntry(resp)
		}
		setRFCCache(ck, entry, time.Now().UnixNano())
		return entry, nil
	})

	select {
	case <-parentCtx.Done():
		return false, "", false
	case r := <-resCh:
		if res, ok := r.Val.(probeCacheEntry); ok {
			return res.positive, res.secondary, res.matchedTag != "fail"
		}
		return false, "", false
	}
}

func (qc *queryCtx) inspectMsgRFCCompliance(msg *dns.Msg, allowNetworkProbe bool) (violated bool, reason, ownerZone string) {
	if msg == nil {
		return false, "", ""
	}
	if rc := fullMsgRcode(msg); rc != dns.RcodeSuccess && rc != dns.RcodeNameError {
		return false, "", ""
	}

	var qDomainClean string
	var chainStack [64]string
	validNames, exceeded := chainBufInit(&chainStack, msg, qc.qNameTrimmed, &qDomainClean)
	if exceeded {
		if rfcCheckCNAME {
			return true, "RFC 1034 CNAME/DNAME Chain Exceeded (" + qDomainClean + ")", ""
		}
		return false, "", ""
	}

	isInBailiwick := func(owner string, allowAncestor bool) bool {
		if len(validNames) == 0 {
			return true
		}
		ownerFqdn := strings.ToLower(dns.Fqdn(owner))
		if isValidBailiwickName(validNames, ownerFqdn) {
			return true
		}
		if !allowAncestor {
			return false
		}
		cleanOwner := strings.TrimSuffix(ownerFqdn, ".")
		if isProtectedZoneBoundary(cleanOwner) {
			return false
		}
		for _, vn := range validNames {
			vnClean := strings.TrimSuffix(vn, ".")
			if cleanOwner == vnClean || hasDotSuffix(vnClean, cleanOwner) {
				return true
			}
		}
		return false
	}

	var inPacketCNAMEs map[string]string
	var inPacketDNAMEs [][2]string
	var inPacketCanonical map[string]bool
	for _, rr := range msg.Answer {
		if rr == nil {
			continue
		}
		ownerLower := lowerTrimDot(rr.Header().Name)
		if !isInBailiwick(ownerLower, false) {
			continue
		}
		switch r := rr.(type) {
		case *dns.CNAME:
			if inPacketCNAMEs == nil {
				inPacketCNAMEs = make(map[string]string, 4)
			}
			inPacketCNAMEs[ownerLower] = lowerTrimDot(r.Target)
		case *dns.DNAME:
			dTarg := lowerTrimDot(r.Target)
			inPacketDNAMEs = append(inPacketDNAMEs, [2]string{ownerLower, dTarg})
			expandDNAMEAliases(validNames, ownerLower, dTarg, &inPacketCNAMEs)
		case *dns.A, *dns.AAAA:
			if inPacketCanonical == nil {
				inPacketCanonical = make(map[string]bool, 4)
			}
			inPacketCanonical[ownerLower] = true
		}
	}

	resolveInPacketTarget := func(targ, refOwner string) (string, bool) {
		cTarg, ok, _ := resolveCNAMEChainTarget(inPacketCNAMEs, inPacketDNAMEs, targ, refOwner)
		return cTarg, ok
	}

	if rfcCheckCNAME && len(msg.Answer) > 0 {
		type ownerMask struct {
			cnameCount int
			cnameTarg  string
			dnameCount int
			dnameTarg  string
			hasOther   bool
			otherType  uint16
		}
		type ownerEntry struct {
			name string
			info ownerMask
		}
		var ownersBuf [16]ownerEntry
		owners := ownersBuf[:0]

		findOwner := func(name string) *ownerMask {
			for i := range owners {
				if owners[i].name == name {
					return &owners[i].info
				}
			}
			owners = append(owners, ownerEntry{name: name})
			return &owners[len(owners)-1].info
		}

		crossApex := func(owner, targ string) bool {
			return !sameDomainApex(qc.qNameTrimmed, targ) || !sameDomainApex(owner, targ)
		}

		for _, rr := range msg.Answer {
			if rr == nil {
				continue
			}
			hdr := rr.Header()
			rt := hdr.Rrtype
			if rt == dns.TypeRRSIG || rt == dns.TypeNSEC || rt == dns.TypeNSEC3 || rt == dns.TypeOPT {
				continue
			}
			ownerLower := lowerTrimDot(hdr.Name)
			if !isInBailiwick(ownerLower, false) {
				continue
			}
			om := findOwner(ownerLower)

			switch r := rr.(type) {
			case *dns.CNAME:
				targLower := lowerTrimDot(r.Target)
				if targLower == "" || isIPLiteralHost(targLower) {
					return true, "RFC 1035 CNAME Target IP Literal (" + ownerLower + " -> " + targLower + ")", ""
				}
				if ownerLower == targLower {
					return true, "RFC 2181 CNAME Self-Loop (" + ownerLower + ")", ""
				}
				if resolvedTarg, _, hasLoop := resolveCNAMEChainTarget(inPacketCNAMEs, inPacketDNAMEs, ownerLower, ownerLower); hasLoop {
					return true, "RFC 1034 CNAME Loop (" + ownerLower + " -> " + targLower + ")", ""
				} else if rfcStrict && resolvedTarg != "" && crossApex(ownerLower, resolvedTarg) {
					return true, "RFC Strict Cross-Apex CNAME (" + ownerLower + " -> " + resolvedTarg + ")", ""
				}
				if rfcStrict && crossApex(ownerLower, targLower) {
					return true, "RFC Strict Cross-Apex CNAME (" + ownerLower + " -> " + targLower + ")", ""
				}
				om.cnameCount++
				if om.cnameCount > 1 && om.cnameTarg != targLower {
					return true, "RFC 2181 Multiple CNAMEs (" + ownerLower + ")", ""
				}
				om.cnameTarg = targLower
				if om.dnameCount > 0 {
					return true, "RFC 6672 CNAME/DNAME Coexistence Violation (" + ownerLower + ")", ""
				}
				if om.hasOther {
					return true, "RFC 2181 CNAME Exclusivity Violation (" + ownerLower + " with " + qtypeName(om.otherType) + ")", ""
				}
			case *dns.DNAME:
				targLower := lowerTrimDot(r.Target)
				if targLower == "" || isIPLiteralHost(targLower) {
					return true, "RFC 6672 DNAME Target IP Literal (" + ownerLower + " -> " + targLower + ")", ""
				}
				if ownerLower == targLower || hasDotSuffix(targLower, ownerLower) {
					return true, "RFC 6672 DNAME Self-Loop (" + ownerLower + " -> " + targLower + ")", ""
				}
				for _, vn := range validNames {
					vnClean := strings.TrimSuffix(vn, ".")
					if hasDotSuffix(vnClean, ownerLower) {
						if resolvedTarg, _, hasLoop := resolveCNAMEChainTarget(inPacketCNAMEs, inPacketDNAMEs, vnClean, ownerLower); hasLoop {
							return true, "RFC 6672 DNAME Loop (" + ownerLower + " -> " + targLower + ")", ""
						} else if rfcStrict && resolvedTarg != "" && crossApex(ownerLower, resolvedTarg) {
							return true, "RFC Strict Cross-Apex DNAME (" + ownerLower + " -> " + resolvedTarg + ")", ""
						}
					}
				}
				if rfcStrict && crossApex(ownerLower, targLower) {
					return true, "RFC Strict Cross-Apex DNAME (" + ownerLower + " -> " + targLower + ")", ""
				}
				om.dnameCount++
				if om.dnameCount > 1 && om.dnameTarg != targLower {
					return true, "RFC 6672 Multiple DNAMEs (" + ownerLower + ")", ""
				}
				om.dnameTarg = targLower
				if om.cnameCount > 0 {
					return true, "RFC 6672 CNAME/DNAME Coexistence Violation (" + ownerLower + ")", ""
				}
			default:
				om.hasOther, om.otherType = true, rt
				if om.cnameCount > 0 {
					return true, "RFC 2181 CNAME Exclusivity Violation (" + ownerLower + " with " + qtypeName(rt) + ")", ""
				}
			}
		}

		for i := range owners {
			if owners[i].info.cnameCount > 0 {
				cOwner := owners[i].name
				for _, nsRR := range msg.Ns {
					if nsRR == nil {
						continue
					}
					nsType := nsRR.Header().Rrtype
					if (nsType == dns.TypeSOA || nsType == dns.TypeNS) && lowerTrimDot(nsRR.Header().Name) == cOwner && isInBailiwick(cOwner, true) {
						return true, "RFC 2181 CNAME at Zone Apex (" + cOwner + " with " + qtypeName(nsType) + ")", cOwner
					}
				}
			}
		}
	}

	type targetSpec struct {
		rrLabel string
		owner   string
		target  string
	}
	var targetsBuf [rfcMaxTargetProbes]targetSpec
	targets := targetsBuf[:0]

	addTarget := func(rrLabel, owner, target string) {
		if len(targets) >= rfcMaxTargetProbes {
			return
		}
		for i := range targets {
			if targets[i].target == target && targets[i].rrLabel == rrLabel {
				return
			}
		}
		targets = append(targets, targetSpec{rrLabel: rrLabel, owner: owner, target: target})
	}

	type mxOwnerEntry struct {
		owner   string
		count   int
		hasNull bool
	}
	var mxOwnersBuf [8]mxOwnerEntry
	mxOwners := mxOwnersBuf[:0]
	recordMXOwner := func(owner string, isNull bool) bool {
		for i := range mxOwners {
			if mxOwners[i].owner == owner {
				mxOwners[i].count++
				if isNull {
					mxOwners[i].hasNull = true
				}
				return mxOwners[i].hasNull && mxOwners[i].count > 1
			}
		}
		mxOwners = append(mxOwners, mxOwnerEntry{owner: owner, count: 1, hasNull: isNull})
		return false
	}

	checkIndirection := func(rrLabel, ipLitTitle, indirTitle, owner, rawTarget, oz string, ptrMode, allowProbe bool) (bool, string, string) {
		targ := lowerTrimDot(rawTarget)
		if targ == "" || isIPLiteralHost(targ) {
			return true, ipLitTitle + " (" + owner + " -> " + rawTarget + ")", oz
		}
		refOwner := owner
		if ptrMode {
			refOwner = targ
		}
		if cnameTarg, isCNAME := resolveInPacketTarget(targ, refOwner); isCNAME {
			if isIndirectionActionable(targ, cnameTarg) || (!ptrMode && isIndirectionActionable(owner, cnameTarg)) {
				return true, indirTitle + " (" + owner + " " + rrLabel + " " + targ + " -> CNAME " + cnameTarg + ")", oz
			}
			return false, "", ""
		}
		if allowProbe && !inPacketCanonical[targ] {
			addTarget(rrLabel, owner, targ)
		}
		return false, "", ""
	}

	inspectSection := func(rrs []dns.RR, isAuthority bool) (bool, string, string) {
		for _, rr := range rrs {
			if rr == nil {
				continue
			}
			owner := lowerTrimDot(rr.Header().Name)
			if !isInBailiwick(owner, isAuthority) {
				continue
			}

			switch r := rr.(type) {
			case *dns.NS:
				if rfcCheckNS {
					if v, rsn, oz := checkIndirection("NS", "RFC 2181 NS Target IP Literal", "RFC 2181 NS CNAME Indirection", owner, r.Ns, owner, false, true); v {
						return true, rsn, oz
					}
				}
			case *dns.MX:
				if !rfcCheckMX {
					continue
				}
				targ := lowerTrimDot(r.Mx)
				if r.Mx == "." || targ == "" {
					if r.Preference != 0 {
						return true, "RFC 7505 Null MX Non-Zero Preference (" + owner + ")", ""
					}
					if recordMXOwner(owner, true) {
						return true, "RFC 7505 Null MX Coexistence Violation (" + owner + ")", ""
					}
					continue
				}
				if recordMXOwner(owner, false) {
					return true, "RFC 7505 Null MX Coexistence Violation (" + owner + ")", ""
				}
				if v, rsn, oz := checkIndirection("MX", "RFC 2181 MX Target IP Literal", "RFC 2181 MX CNAME Indirection", owner, r.Mx, "", false, true); v {
					return true, rsn, oz
				}
			case *dns.SRV:
				if rfcCheckSRV && r.Target != "." {
					if v, rsn, oz := checkIndirection("SRV", "RFC 2782 SRV Target IP Literal", "RFC 2782 SRV CNAME Indirection", owner, r.Target, "", false, true); v {
						return true, rsn, oz
					}
				}
			case *dns.SOA:
				if rfcCheckSOA && r.Ns != "ns.sdproxy." {
					if v, rsn, oz := checkIndirection("SOA", "RFC 1035 SOA MNAME IP Literal", "RFC 2181 SOA MNAME CNAME Indirection", owner, r.Ns, "", false, !isAuthority || qc.q.Qtype == dns.TypeSOA); v {
						return true, rsn, oz
					}
				}
			case *dns.PTR:
				if rfcCheckPTR {
					if v, rsn, oz := checkIndirection("PTR", "RFC 1035 PTR Target IP Literal", "RFC 2181 PTR CNAME Indirection", owner, r.Ptr, "", true, true); v {
						return true, rsn, oz
					}
				}
			}
		}
		return false, "", ""
	}

	if v, r, oz := inspectSection(msg.Answer, false); v {
		return true, r, oz
	}
	if v, r, oz := inspectSection(msg.Ns, true); v {
		return true, r, oz
	}
	if len(targets) == 0 || qc.group == nil {
		return false, "", ""
	}

	p := qc.probeParams()
	for _, t := range targets {
		if isDGASafeDomain(t.target) || isVerifiedAWSDNS(t.target) {
			continue
		}
		hasCNAME, cnameTarg, _ := probeTargetHasCNAME(context.Background(), p, t.target, allowNetworkProbe)
		if hasCNAME && (isIndirectionActionable(t.target, cnameTarg) || (t.rrLabel != "PTR" && isIndirectionActionable(t.owner, cnameTarg))) {
			rfcRef := "RFC 2181"
			if t.rrLabel == "SRV" {
				rfcRef = "RFC 2782"
			}
			oz := ""
			if t.rrLabel == "NS" && (qDomainClean == "" || t.owner == qDomainClean || hasDotSuffix(qDomainClean, t.owner)) {
				oz = t.owner
			}
			return true, rfcRef + " " + t.rrLabel + " CNAME Indirection (" + t.owner + " " + t.rrLabel + " " + t.target + " -> CNAME " + cnameTarg + ")", oz
		}
	}

	return false, "", ""
}

func chainBufInit(chainStack *[64]string, msg *dns.Msg, fallbackQName string, qDomainClean *string) ([]string, bool) {
	var initQName string
	if len(msg.Question) > 0 {
		qLower := strings.ToLower(msg.Question[0].Name)
		initQName = qLower
		*qDomainClean = strings.TrimSuffix(qLower, ".")
	} else if fallbackQName != "" {
		*qDomainClean = fallbackQName
		initQName = dns.Fqdn(fallbackQName)
	}
	validNames, _, exceeded := walkBailiwickChain(msg.Answer, initQName, 16, chainStack)
	return validNames, exceeded
}

func hasCachedRFCDomainViolation(routeIdx uint16, qname, apex string, now int64) (violated bool, reason string, qnameCachedNeg, apexCachedNeg bool) {
	hit, qNeg, aNeg := walkProbeAncestors(qname, apex, func(search string) (bool, bool) {
		entry, ok := getRFCCache(probeCacheKey{routeIdx: routeIdx, kind: 1, domain: search}, now)
		if !ok {
			return false, false
		}
		if entry.positive {
			reason = entry.matchedTag
			return true, false
		}
		return false, true
	})
	return hit, reason, qNeg, aNeg
}

func probeDomainNSIndirection(parentCtx context.Context, p probeTargetParams, domain string) (bool, string) {
	now := time.Now().UnixNano()
	ck := probeCacheKey{routeIdx: p.routeIdx, kind: 1, domain: domain}
	if entry, ok := getRFCCache(ck, now); ok {
		return entry.positive, entry.matchedTag
	}
	if p.group == nil || parentCtx.Err() != nil || len(domain) == 0 || len(domain) > 253 {
		return false, ""
	}

	sfKey := "d|" + itoa64(int64(p.routeIdx)) + "|" + domain
	resCh := rfcSFGroup.DoChan(sfKey, func() (any, error) {
		nowInner := time.Now().UnixNano()
		if entry, ok := getRFCCache(ck, nowInner); ok {
			return entry, nil
		}

		fqdn := dns.Fqdn(domain)
		var nsResp *dns.Msg
		p.tryMainCache(domain, dns.TypeNS, func(pooled *dns.Msg) bool {
			if rc := fullMsgRcode(pooled); rc == dns.RcodeSuccess || rc == dns.RcodeNameError {
				nsResp = pooled.Copy()
				return true
			}
			return false
		})

		if nsResp == nil {
			ctx, cancel := context.WithTimeout(WithBypassUpstreamThrottle(context.Background()), rfcProbeBudget)
			resp, ok := p.exchangeProbe(ctx, fqdn, dns.TypeNS)
			cancel()
			if !ok {
				entry := probeCacheEntry{positive: false, expireNano: time.Now().Add(rfcFailTTL).UnixNano()}
				setRFCCache(ck, entry, time.Now().UnixNano())
				return entry, nil
			}
			if rc := fullMsgRcode(resp); rc != dns.RcodeSuccess && rc != dns.RcodeNameError {
				entry := probeCacheEntry{positive: false, expireNano: time.Now().Add(rfcFailTTL).UnixNano()}
				setRFCCache(ck, entry, time.Now().UnixNano())
				return entry, nil
			}
			nsResp = resp
		}

		storeViolation := func(reason, oz string, ttl time.Duration) probeCacheEntry {
			nowStore := time.Now().UnixNano()
			entry := probeCacheEntry{
				positive:   true,
				matchedTag: reason,
				expireNano: time.Now().Add(ttl).UnixNano(),
			}
			rfcCache.SetWithZone(p.routeIdx, 1, domain, oz, entry, nowStore)
			return entry
		}

		var chainBuf [64]string
		validNames, _, exceeded := walkBailiwickChain(nsResp.Answer, fqdn, 8, &chainBuf)
		if exceeded {
			return storeViolation("RFC 1034 NS CNAME/DNAME Chain Exceeded ("+domain+")", "", rfcMinTTL), nil
		}

		type nsTargetItem struct {
			owner string
			host  string
		}
		var nsTargetsBuf [rfcMaxTargetProbes]nsTargetItem
		nsTargets := nsTargetsBuf[:0]
		minTTL := uint32(3600)

		var nsCNAMEs map[string]string
		var nsDNAMEs [][2]string
		for _, rr := range nsResp.Answer {
			if rr == nil || !isValidBailiwickName(validNames, strings.ToLower(dns.Fqdn(rr.Header().Name))) {
				continue
			}
			switch r := rr.(type) {
			case *dns.CNAME:
				if nsCNAMEs == nil {
					nsCNAMEs = make(map[string]string, 4)
				}
				nsCNAMEs[lowerTrimDot(r.Hdr.Name)] = lowerTrimDot(r.Target)
			case *dns.DNAME:
				ownerClean := lowerTrimDot(r.Hdr.Name)
				if isProtectedZoneBoundary(ownerClean) || (ownerClean != domain && !hasDotSuffix(domain, ownerClean)) {
					continue
				}
				dTarg := lowerTrimDot(r.Target)
				nsDNAMEs = append(nsDNAMEs, [2]string{ownerClean, dTarg})
				expandDNAMEAliases(validNames, ownerClean, dTarg, &nsCNAMEs)
			}
		}

		resolveNSTarget := func(targ, refOwner string) (string, bool) {
			cTarg, ok, _ := resolveCNAMEChainTarget(nsCNAMEs, nsDNAMEs, targ, refOwner)
			return cTarg, ok
		}

		collectNS := func(rrs []dns.RR, allowAncestor bool) (bool, string, string) {
			for _, rr := range rrs {
				if rr == nil || (!allowAncestor && !isValidBailiwickName(validNames, strings.ToLower(dns.Fqdn(rr.Header().Name)))) {
					continue
				}
				switch r := rr.(type) {
				case *dns.CNAME:
					if strings.EqualFold(r.Hdr.Name, fqdn) {
						t := lowerTrimDot(r.Target)
						if cTarg, ok := resolveNSTarget(domain, domain); ok {
							t = cTarg
						}
						if isIndirectionActionable(domain, t) {
							return true, "RFC 2181 NS Owner is CNAME (" + domain + " -> CNAME " + t + ")", domain
						}
					}
				case *dns.DNAME:
					ownerClean := lowerTrimDot(r.Hdr.Name)
					if !isProtectedZoneBoundary(ownerClean) && hasDotSuffix(domain, ownerClean) {
						t := lowerTrimDot(r.Target)
						synth := lowerTrimDot(domain[:len(domain)-len(ownerClean)] + t)
						if cTarg, ok := resolveNSTarget(synth, domain); ok {
							t = cTarg
						} else if synth != "" {
							t = synth
						}
						if isIndirectionActionable(domain, t) {
							return true, "RFC 6672 NS Owner is DNAME (" + domain + " -> DNAME " + t + ")", domain
						}
					}
				case *dns.NS:
					owner := lowerTrimDot(r.Hdr.Name)
					if (owner != domain && !hasDotSuffix(domain, owner)) || isProtectedZoneBoundary(owner) {
						continue
					}
					targ := lowerTrimDot(r.Ns)
					if targ == "" || isIPLiteralHost(targ) {
						return true, "RFC 2181 NS Target IP Literal (" + owner + " -> " + r.Ns + ")", owner
					}
					if cTarg, isCNAME := resolveNSTarget(targ, owner); isCNAME {
						if isIndirectionActionable(owner, cTarg) || isIndirectionActionable(targ, cTarg) {
							return true, "RFC 2181 NS CNAME Indirection (" + owner + " NS " + targ + " -> CNAME " + cTarg + ")", owner
						}
						continue
					}
					if r.Hdr.Ttl > 0 && r.Hdr.Ttl < minTTL {
						minTTL = r.Hdr.Ttl
					}
					if len(nsTargets) < rfcMaxTargetProbes {
						dup := false
						for _, ex := range nsTargets {
							if ex.host == targ {
								dup = true
								break
							}
						}
						if !dup {
							nsTargets = append(nsTargets, nsTargetItem{owner: owner, host: targ})
						}
					}
				}
			}
			return false, "", ""
		}

		if v, r, oz := collectNS(nsResp.Answer, false); v {
			return storeViolation(r, oz, rfcMinTTL), nil
		}
		if len(nsTargets) == 0 {
			if v, r, oz := collectNS(nsResp.Ns, true); v {
				return storeViolation(r, oz, rfcMinTTL), nil
			}
		}

		subCtx, subCancel := context.WithTimeout(WithBypassUpstreamThrottle(context.Background()), rfcProbeBudget)
		defer subCancel()

		allProbesOK := true
		for _, item := range nsTargets {
			if isDGASafeDomain(item.host) || isVerifiedAWSDNS(item.host) {
				continue
			}
			hasCNAME, cnameTarg, probeOK := probeTargetHasCNAME(subCtx, p, item.host, true)
			allProbesOK = allProbesOK && probeOK
			if hasCNAME && (isIndirectionActionable(item.owner, cnameTarg) || isIndirectionActionable(item.host, cnameTarg)) {
				reason := "RFC 2181 NS CNAME Indirection (" + item.owner + " NS " + item.host + " -> CNAME " + cnameTarg + ")"
				return storeViolation(reason, item.owner, clampProbeTTL(minTTL, rfcMinTTL, rfcMaxTTL)), nil
			}
		}

		negTTL := rfcNegTTL
		if !allProbesOK {
			negTTL = rfcFailTTL
		}
		entry := probeCacheEntry{positive: false, expireNano: time.Now().Add(negTTL).UnixNano()}
		setRFCCache(ck, entry, time.Now().UnixNano())
		return entry, nil
	})

	select {
	case <-parentCtx.Done():
		return false, ""
	case r := <-resCh:
		if res, ok := r.Val.(probeCacheEntry); ok {
			return res.positive, res.matchedTag
		}
		return false, ""
	}
}

func checkRFCDomainNS(p probeTargetParams, qname string) (bool, string) {
	if !rfcCheckNS || p.group == nil || shouldSkipForSaleCheck(qname, dns.TypeA) {
		return false, ""
	}
	apex, checkApex, walkStop := probeApexWalkStop(qname)
	hit, reason, qNeg, aNeg := hasCachedRFCDomainViolation(p.routeIdx, qname, walkStop, time.Now().UnixNano())
	if hit {
		return true, reason
	}
	ok, _, winReason := raceDomainProbes(qname, apex, checkApex, qNeg, aNeg, func(ctx context.Context, t string) (bool, string) {
		return probeDomainNSIndirection(ctx, p, t)
	})
	return ok, winReason
}

func (qc *queryCtx) applyRFCComplianceVerdict(reason string, cacheHit bool) bool {
	return qc.applyFeatureVerdict(
		rfcAction,
		rfcActionCode,
		reason,
		"RFC COMPLIANCE (LOG ONLY): "+reason,
		"RFC COMPLIANCE DETECTION (LOG ONLY) ("+reason+")",
		"RFC COMPLIANCE BLOCK",
		"RFC COMPLIANCE DROP",
		reason,
		cacheHit,
		false,
	)
}

func (qc *queryCtx) enforceRFCComplianceCachedOnly() bool {
	return qc.checkProbeCandidates(hasRFCCompliance && rfcCheckNS, func(targetQName string) bool {
		_, _, walkStop := probeApexWalkStop(targetQName)
		hit, reason, _, _ := hasCachedRFCDomainViolation(qc.route.routeIdx, targetQName, walkStop, time.Now().UnixNano())
		return hit && qc.applyRFCComplianceVerdict(reason, true)
	})
}

func (qc *queryCtx) enforceRFCComplianceCheck() bool {
	if !hasRFCCompliance || !rfcCheckNS || qc.bypassPolicies || qc.bypassGlobal {
		return false
	}
	p := qc.probeParams()
	return qc.checkBothQNames(func(cand string) bool {
		if qc.q.Qtype == dns.TypeNS && cand == qc.qNameTrimmed {
			apex, _ := extractETLDPlusOne(cand)
			if apex == "" || apex == cand || isProtectedZoneBoundary(apex) {
				return false
			}
			cand = apex
		}
		targetQName, ok := validProbeCandidate(cand, qc.q.Qtype)
		if !ok {
			return false
		}
		violated, reason := checkRFCDomainNS(p, targetQName)
		return violated && qc.applyRFCComplianceVerdict(reason, false)
	})
}

func (qc *queryCtx) enforceRFCComplianceResponseCheck(resp *dns.Msg, cacheHit bool) bool {
	if !hasRFCCompliance || resp == nil || qc.bypassPolicies || qc.bypassGlobal ||
		(ddrHostnames != nil && ddrHostnames[qc.qNameTrimmed]) {
		return false
	}

	violated, reason, ownerZone := qc.inspectMsgRFCCompliance(resp, !cacheHit)
	if !violated {
		return false
	}

	if ownerZone != "" && !shouldSkipForSaleCheck(ownerZone, dns.TypeA) {
		now := time.Now().UnixNano()
		entry := probeCacheEntry{
			positive:   true,
			matchedTag: reason,
			expireNano: time.Now().Add(rfcMinTTL).UnixNano(),
		}
		rfcCache.SetWithZone(qc.route.routeIdx, 1, ownerZone, qc.qNameTrimmed, entry, now)
		if qc.originalQNameTrimmed != qc.qNameTrimmed && qc.originalQNameTrimmed != ownerZone && !shouldSkipForSaleCheck(qc.originalQNameTrimmed, dns.TypeA) {
			setRFCCache(probeCacheKey{routeIdx: qc.route.routeIdx, kind: 1, domain: qc.originalQNameTrimmed}, entry, now)
		}
	}

	return qc.applyRFCComplianceVerdict(reason, cacheHit)
}
