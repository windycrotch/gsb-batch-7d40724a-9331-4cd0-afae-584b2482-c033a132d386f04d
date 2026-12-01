/*
File:    parked.go
Version: 1.23.0
Last Updated: 01-Dec-2026 14:28 CET
Description:
  Parked domain detection and enforcement engine for sdproxy.

Changes:
  1.23.0 - [FIX/OPTIMIZE] Checked `fullMsgRcode` and guarded nil RRs in
           `inspectMsgForParking` so Extended RCODE errors are not cached as 15m
           clean verdicts, checked cached `_for-sale.` TXT in `probeParkedTarget`
           when `hasForSale` is off, and wired `SetWithZone`, `clampProbeTTL`,
           and `checkProbeCandidates` (~45 lines removed).
  1.22.0 - [OPTIMIZE/DEDUP] Wired `walkProbeAncestors`, `raceDomainProbes`,
           `isProtectedZoneBoundary`, `trimForSalePrefixes`, and `rrAnswerIP`.
  1.21.0 - [OPTIMIZE/DEDUP] Switched `InitParked` to `parseFeatureAction` and
           reused `probeTargetParams` and `qc.applyFeatureVerdict`.
  1.20.0 - [SECURITY/FIX] Used `isSynth` from `CacheGet` and guarded nil `group`.
  1.19.0 - [REFACTOR/PERF] Switched to shared `probeVerdictCache` and `walkBailiwickChain`.
  1.18.0 - [PERF/FIX] Guarded `CacheSetSynth` with `!cacheHit`.
  1.17.0 - [FIX] Recorded `IncrPolicyBlock()` and `RecordBlockEvent()` in `LOG` mode.
  1.16.0 - [FIX] Emitted Simple Logging Mode notice in `LOG` mode.
  1.15.1 - [FIX] Fixed `r.ownerZone` struct field reference.
  1.15.0 - [SECURITY/FIX] Treated `consensus-log(...)` as probe failure.
*/

package main

import (
	"context"
	"log"
	"net/netip"
	"strings"
	"time"

	"github.com/miekg/dns"
	"golang.org/x/sync/singleflight"
)

const (
	pkMinTTL      = 300 * time.Second
	pkMaxTTL      = 3600 * time.Second
	pkNegTTL      = 900 * time.Second
	pkFailTTL     = 60 * time.Second
	pkProbeBudget = 1500 * time.Millisecond
)

var (
	parkedAction     string
	parkedActionCode int
	pkCache          *probeVerdictCache
	pkSFGroup        singleflight.Group
)

var parkedHostSuffixes = map[string]string{
	"sedoparking.com":            "Sedo",
	"sedo.com":                   "Sedo",
	"sedo.de":                    "Sedo",
	"bodis.com":                  "Bodis",
	"parkingcrew.net":            "ParkingCrew",
	"parkingcrew.com":            "ParkingCrew",
	"parking-page.net":           "ParkingCrew",
	"above.com":                  "Above.com",
	"abovedomains.com":           "Above.com",
	"afternic.com":               "Afternic",
	"dan.com":                    "Dan.com",
	"undeveloped.com":            "Dan.com (Undeveloped)",
	"cashparking.com":            "GoDaddy CashParking",
	"smartname.com":              "SmartName",
	"uniregistrymarket.link":     "Uniregistry",
	"uniregistry-dns.com":        "Uniregistry",
	"uniregistry-dns.net":        "Uniregistry",
	"hugedomains.com":            "HugeDomains",
	"namebrightdns.com":          "HugeDomains/NameBright",
	"squadhelp.com":              "Squadhelp",
	"atom.com":                   "Atom",
	"brandbucket.com":            "BrandBucket",
	"brandpa.com":                "BrandPa",
	"ztomy.com":                  "Ztomy/Skenzo",
	"skenzo.com":                 "Skenzo",
	"domainsponsor.com":          "DomainSponsor",
	"dsredirection.com":          "DomainSponsor",
	"rookdns.com":                "RookMedia",
	"rookmedia.net":              "RookMedia",
	"parklogic.com":              "ParkLogic",
	"fabulous.com":               "Fabulous",
	"voodoo.com":                 "Voodoo",
	"domainnamesales.com":        "DomainNameSales",
	"internettraffic.com":        "InternetTraffic",
	"parked.com":                 "Parked.com",
	"hitfarm.com":                "HitFarm",
	"eftydns.com":                "Efty",
	"efty.com":                   "Efty",
	"saw.com":                    "Saw.com",
	"domainagents.com":           "DomainAgents",
	"parktons.com":               "Parktons",
	"parking.namecheap.com":      "Namecheap Parking",
	"registrar-servers.com.park": "Namecheap Parking",
	"dynadot.com.park":           "Dynadot Parking",
	"parkpage.foundationapi.com": "LogicBoxes Parking",
}

var parkedHostKeywords = []struct {
	substr   string
	provider string
}{
	{"sedoparking", "Sedo"},
	{"parkingcrew", "ParkingCrew"},
	{"cashparking", "GoDaddy CashParking"},
	{"hugedomains", "HugeDomains"},
	{"parklogic", "ParkLogic"},
	{"domainsponsor", "DomainSponsor"},
	{"eftydns", "Efty"},
}

var parkedKnownIPs = map[netip.Addr]string{
	netip.MustParseAddr("64.190.63.222"):   "Sedo",
	netip.MustParseAddr("64.190.62.111"):   "Sedo",
	netip.MustParseAddr("82.98.86.171"):    "Sedo",
	netip.MustParseAddr("91.195.240.82"):   "Sedo",
	netip.MustParseAddr("91.195.240.94"):   "Sedo",
	netip.MustParseAddr("91.195.240.12"):   "Sedo",
	netip.MustParseAddr("91.195.240.126"):  "Sedo",
	netip.MustParseAddr("91.195.241.232"):  "Sedo",
	netip.MustParseAddr("199.59.243.228"):  "Bodis",
	netip.MustParseAddr("103.224.182.210"): "Above.com",
	netip.MustParseAddr("103.224.212.222"): "Above.com",
	netip.MustParseAddr("52.58.78.16"):     "Dan.com",
	netip.MustParseAddr("13.248.169.48"):   "Afternic",
	netip.MustParseAddr("76.223.54.146"):   "Afternic",
}

var parkedTXTIndicators = []struct {
	token    string
	provider string
}{
	{"v=forsale1;", "RFC10023 For-Sale"},
	{"sedoparking", "Sedo"},
	{"sedo-verification", "Sedo"},
	{"dan-ownership-verification", "Dan.com"},
	{"afternic-verification", "Afternic"},
	{"bodis-verification", "Bodis"},
	{"parkingcrew", "ParkingCrew"},
	{"squadhelp-verification", "Squadhelp"},
	{"atom-domain-verification", "Atom"},
	{"brandpa-verification", "BrandPa"},
	{"efty-verification", "Efty"},
	{"hugedomains", "HugeDomains"},
}

func InitParked() {
	var ok bool
	ok, parkedAction, parkedActionCode = parseFeatureAction(cfg.Server.Parked, "PARKED", "server.parked", true)
	if !ok {
		hasParked = false
		return
	}
	pkCache = newProbeVerdictCache()
	hasParked = true
	if logSystem {
		log.Printf("[PARKED] Parked domain detection enabled (Action: %s)", parkedAction)
	}
}

func getPKCache(routeIdx uint16, domain string, now int64) (probeCacheEntry, bool) {
	return pkCache.Get(probeCacheKey{routeIdx: routeIdx, domain: domain}, now)
}

func setPKCache(routeIdx uint16, domain string, entry probeCacheEntry, now int64) {
	pkCache.Set(probeCacheKey{routeIdx: routeIdx, domain: domain}, entry, now)
}

func matchParkedHostname(host string) (bool, string) {
	clean := lowerTrimDot(host)
	if clean == "" {
		return false, ""
	}

	for search := clean; ; {
		if provider, ok := parkedHostSuffixes[search]; ok {
			return true, provider + " (" + clean + ")"
		}
		_, rest, ok := strings.Cut(search, ".")
		if !ok {
			break
		}
		search = rest
	}

	for _, kw := range parkedHostKeywords {
		if strings.Contains(clean, kw.substr) {
			return true, kw.provider + " (" + clean + ")"
		}
	}

	if firstLabel, _, ok := strings.Cut(clean, "."); ok && firstLabel != "" {
		switch {
		case firstLabel == "parked" || firstLabel == "parking" || firstLabel == "sedoparking" || firstLabel == "domainparking",
			strings.HasPrefix(firstLabel, "parked-") || strings.HasPrefix(firstLabel, "parking-"),
			len(firstLabel) == 5 && strings.HasPrefix(firstLabel, "park") && firstLabel[4] >= '0' && firstLabel[4] <= '9':
			return true, "Parking-NS (" + clean + ")"
		}
	}
	return false, ""
}

func matchParkedTXT(txt *dns.TXT) (bool, string) {
	if txt == nil || len(txt.Txt) == 0 {
		return false, ""
	}
	if valid, raw := isValidRFC10023TXT(txt); valid {
		return true, "RFC10023 TXT (" + raw + ")"
	}
	for _, s := range txt.Txt {
		lower := strings.ToLower(s)
		for _, ind := range parkedTXTIndicators {
			if strings.Contains(lower, ind.token) {
				snippet := s
				if len(snippet) > 64 {
					snippet = snippet[:64] + "..."
				}
				return true, ind.provider + " TXT (" + snippet + ")"
			}
		}
	}
	return false, ""
}

func inspectMsgForParking(msg *dns.Msg) (isParked bool, matchedInfo, matchedOwner string, ttl time.Duration) {
	if msg == nil {
		return false, "", "", pkFailTTL
	}
	if rc := fullMsgRcode(msg); rc != dns.RcodeSuccess && rc != dns.RcodeNameError {
		return false, "", "", pkFailTTL
	}

	var qLower, qDomainClean string
	if len(msg.Question) > 0 {
		qLower = strings.ToLower(msg.Question[0].Name)
		qDomainClean = trimForSalePrefixes(strings.TrimSuffix(qLower, "."))
	}

	var chainStack [64]string
	validNames, _, _ := walkBailiwickChain(msg.Answer, qLower, 16, &chainStack)

	isInBailiwick := func(owner string, allowAncestor bool) bool {
		if len(validNames) == 0 {
			return true
		}
		ownerLower := strings.ToLower(owner)
		if isValidBailiwickName(validNames, ownerLower) {
			return true
		}
		if !allowAncestor {
			return false
		}
		cleanOwner := strings.TrimSuffix(ownerLower, ".")
		return !isProtectedZoneBoundary(cleanOwner) &&
			qDomainClean != "" && (cleanOwner == qDomainClean || hasDotSuffix(qDomainClean, cleanOwner))
	}

	var matchedTTL uint32
	recordMatch := func(info, owner string, rrTTL uint32) {
		isParked, matchedInfo, matchedTTL = true, info, rrTTL
		cand := trimForSalePrefixes(lowerTrimDot(owner))
		if qDomainClean == "" || cand == qDomainClean || hasDotSuffix(qDomainClean, cand) {
			matchedOwner = cand
		} else {
			matchedOwner = qDomainClean
		}
	}

	checkSection := func(rrs []dns.RR, allowAncestor bool) {
		for _, rr := range rrs {
			if rr == nil {
				continue
			}
			owner := rr.Header().Name
			if !isInBailiwick(owner, allowAncestor) {
				continue
			}
			if addr, isIP := rrAnswerIP(rr); isIP {
				if prov, found := parkedKnownIPs[addr]; found {
					recordMatch("IP "+prov+" ("+addr.String()+")", owner, rr.Header().Ttl)
					return
				}
				continue
			}
			switch r := rr.(type) {
			case *dns.NS:
				if ok, prov := matchParkedHostname(r.Ns); ok {
					recordMatch("NS "+prov, owner, r.Hdr.Ttl)
					return
				}
			case *dns.SOA:
				if ok, prov := matchParkedHostname(r.Ns); ok {
					recordMatch("SOA MNAME "+prov, owner, r.Hdr.Ttl)
					return
				}
				if ok, prov := matchParkedHostname(r.Mbox); ok {
					recordMatch("SOA RNAME "+prov, owner, r.Hdr.Ttl)
					return
				}
			case *dns.CNAME:
				if ok, prov := matchParkedHostname(r.Target); ok {
					recordMatch("CNAME "+prov, owner, r.Hdr.Ttl)
					return
				}
			case *dns.DNAME:
				if ok, prov := matchParkedHostname(r.Target); ok {
					recordMatch("DNAME "+prov, owner, r.Hdr.Ttl)
					return
				}
			case *dns.TXT:
				if ok, prov := matchParkedTXT(r); ok {
					recordMatch(prov, owner, r.Hdr.Ttl)
					return
				}
			}
		}
	}

	checkSection(msg.Answer, false)
	if !isParked {
		checkSection(msg.Ns, true)
	}
	if !isParked {
		return false, "", "", pkNegTTL
	}
	return true, matchedInfo, matchedOwner, clampProbeTTL(matchedTTL, pkMinTTL, pkMaxTTL)
}

func hasCachedParkedAncestor(routeIdx uint16, qname, apex string, now int64) (parked bool, matchedTarget, matchedInfo string, qnameCachedNeg, apexCachedNeg bool) {
	hit, qNeg, aNeg := walkProbeAncestors(qname, apex, func(search string) (bool, bool) {
		var neg bool
		if entry, ok := getPKCache(routeIdx, search, now); ok {
			if entry.positive {
				matchedTarget, matchedInfo = search, entry.matchedTag
				return true, false
			}
			neg = true
		}
		if hasForSale {
			if fsEntry, ok := getFSCache(routeIdx, search, now); ok && fsEntry.positive {
				matchedTarget = forSalePrefix + search
				matchedInfo = "RFC10023 TXT (" + fsEntry.matchedTag + ")"
				return true, false
			}
		}
		return false, neg
	})
	return hit, matchedTarget, matchedInfo, qNeg, aNeg
}

func probeParkedTarget(parentCtx context.Context, p probeTargetParams, target string) (bool, string) {
	now := time.Now().UnixNano()
	if entry, ok := getPKCache(p.routeIdx, target, now); ok {
		return entry.positive, entry.matchedTag
	}
	if hasForSale {
		if fsEntry, ok := getFSCache(p.routeIdx, target, now); ok && fsEntry.positive {
			return true, "RFC10023 TXT (" + fsEntry.matchedTag + ")"
		}
	}
	if p.group == nil || parentCtx.Err() != nil || len(target) == 0 || len(target) > 253 {
		return false, ""
	}

	sfKey := itoa64(int64(p.routeIdx)) + "|" + target
	resCh := pkSFGroup.DoChan(sfKey, func() (any, error) {
		nowInner := time.Now().UnixNano()
		if entry, ok := getPKCache(p.routeIdx, target, nowInner); ok {
			return entry, nil
		}
		if hasForSale {
			if fsEntry, ok := getFSCache(p.routeIdx, target, nowInner); ok && fsEntry.positive {
				return probeCacheEntry{
					positive:   true,
					matchedTag: "RFC10023 TXT (" + fsEntry.matchedTag + ")",
					expireNano: fsEntry.expireNano,
				}, nil
			}
		}

		var foundEntry probeCacheEntry
		checkCached := func(name string, qtype uint16) bool {
			return p.tryMainCache(name, qtype, func(pooled *dns.Msg) bool {
				isP, info, ownerZone, ttl := inspectMsgForParking(pooled)
				if !isP {
					return false
				}
				foundEntry = probeCacheEntry{
					positive:   true,
					matchedTag: info,
					expireNano: time.Now().Add(ttl).UnixNano(),
				}
				pkCache.SetWithZone(p.routeIdx, 0, target, ownerZone, foundEntry, nowInner)
				return true
			})
		}
		for _, qtype := range [4]uint16{dns.TypeNS, dns.TypeSOA, dns.TypeTXT, dns.TypeA} {
			if checkCached(target, qtype) {
				return foundEntry, nil
			}
		}
		if !hasForSale && len(target)+len(forSalePrefix) <= 253 && checkCached(forSalePrefix+target, dns.TypeTXT) {
			return foundEntry, nil
		}

		fqdn := dns.Fqdn(target)
		type qProbe struct {
			qname string
			qtype uint16
		}
		var probesBuf [3]qProbe
		probes := probesBuf[:2]
		probes[0] = qProbe{qname: fqdn, qtype: dns.TypeNS}
		probes[1] = qProbe{qname: fqdn, qtype: dns.TypeTXT}
		if !hasForSale && len(target)+len(forSalePrefix) <= 253 {
			probes = append(probes, qProbe{qname: dns.Fqdn(forSalePrefix + target), qtype: dns.TypeTXT})
		}

		type subRes struct {
			parked    bool
			info      string
			ownerZone string
			ttl       time.Duration
			ok        bool
		}

		ctx, cancel := context.WithTimeout(WithBypassUpstreamThrottle(context.Background()), pkProbeBudget)
		defer cancel()

		subCh := make(chan subRes, len(probes))
		for _, pr := range probes {
			go func(qp qProbe) {
				resp, ok := p.exchangeProbe(ctx, qp.qname, qp.qtype)
				if !ok {
					subCh <- subRes{ok: false}
					return
				}
				isP, info, ownerZone, ttl := inspectMsgForParking(resp)
				subCh <- subRes{parked: isP, info: info, ownerZone: ownerZone, ttl: ttl, ok: true}
			}(pr)
		}

		anyOK := false
		for range len(probes) {
			r := <-subCh
			anyOK = anyOK || r.ok
			if r.parked {
				cancel()
				entry := probeCacheEntry{
					positive:   true,
					matchedTag: r.info,
					expireNano: time.Now().Add(r.ttl).UnixNano(),
				}
				pkCache.SetWithZone(p.routeIdx, 0, target, r.ownerZone, entry, time.Now().UnixNano())
				return entry, nil
			}
		}

		negTTL := pkNegTTL
		if !anyOK {
			negTTL = pkFailTTL
		}
		entry := probeCacheEntry{positive: false, expireNano: time.Now().Add(negTTL).UnixNano()}
		setPKCache(p.routeIdx, target, entry, time.Now().UnixNano())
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

func checkParkedDomain(p probeTargetParams, qname string) (parked bool, matchedTarget, matchedInfo string) {
	if p.group == nil || shouldSkipForSaleCheck(qname, dns.TypeA) {
		return false, "", ""
	}
	apex, checkApex, walkStop := probeApexWalkStop(qname)
	hit, target, info, qNeg, aNeg := hasCachedParkedAncestor(p.routeIdx, qname, walkStop, time.Now().UnixNano())
	if hit {
		return true, target, info
	}
	return raceDomainProbes(qname, apex, checkApex, qNeg, aNeg, func(ctx context.Context, t string) (bool, string) {
		return probeParkedTarget(ctx, p, t)
	})
}

func (qc *queryCtx) applyParkedVerdict(matchedDomain, matchedInfo string, cacheHit bool) bool {
	return qc.applyFeatureVerdict(
		parkedAction,
		parkedActionCode,
		"Parked Domain ("+matchedDomain+" - "+matchedInfo+")",
		"PARKED (LOG ONLY): "+matchedDomain+" ("+matchedInfo+")",
		"PARKED DETECTION (LOG ONLY) ("+matchedDomain+": "+matchedInfo+")",
		"PARKED BLOCK",
		"PARKED DROP",
		matchedDomain+": "+matchedInfo,
		cacheHit,
		false,
	)
}

func (qc *queryCtx) enforceParkedCachedOnly() bool {
	return qc.checkProbeCandidates(hasParked, func(targetQName string) bool {
		_, _, walkStop := probeApexWalkStop(targetQName)
		hit, matchedDomain, matchedInfo, _, _ := hasCachedParkedAncestor(qc.route.routeIdx, targetQName, walkStop, time.Now().UnixNano())
		return hit && qc.applyParkedVerdict(matchedDomain, matchedInfo, true)
	})
}

func (qc *queryCtx) enforceParkedCheck() bool {
	if !hasParked || qc.bypassPolicies || qc.bypassGlobal {
		return false
	}
	p := qc.probeParams()
	return qc.checkProbeCandidates(true, func(targetQName string) bool {
		isParked, matchedDomain, matchedInfo := checkParkedDomain(p, targetQName)
		return isParked && qc.applyParkedVerdict(matchedDomain, matchedInfo, false)
	})
}

func (qc *queryCtx) enforceParkedResponseCheck(resp *dns.Msg, cacheHit bool) bool {
	if !hasParked || resp == nil || qc.bypassPolicies || qc.bypassGlobal {
		return false
	}
	targetQName := trimForSalePrefixes(qc.qNameTrimmed)
	if shouldSkipForSaleCheck(targetQName, dns.TypeA) || (ddrHostnames != nil && ddrHostnames[targetQName]) {
		return false
	}

	isParked, matchedInfo, ownerZone, ttl := inspectMsgForParking(resp)
	now := time.Now().UnixNano()
	if !isParked {
		if qc.q.Qtype == dns.TypeNS || qc.q.Qtype == dns.TypeSOA {
			setPKCache(qc.route.routeIdx, targetQName, probeCacheEntry{
				positive:   false,
				expireNano: time.Now().Add(ttl).UnixNano(),
			}, now)
		}
		return false
	}

	entry := probeCacheEntry{
		positive:   true,
		matchedTag: matchedInfo,
		expireNano: time.Now().Add(ttl).UnixNano(),
	}

	cacheDomain := targetQName
	if ownerZone != "" && (ownerZone == targetQName || hasDotSuffix(targetQName, ownerZone)) && !shouldSkipForSaleCheck(ownerZone, dns.TypeA) {
		cacheDomain = ownerZone
	}
	pkCache.SetWithZone(qc.route.routeIdx, 0, cacheDomain, targetQName, entry, now)
	if qc.originalQNameTrimmed != qc.qNameTrimmed {
		if origBase := trimForSalePrefixes(qc.originalQNameTrimmed); origBase != targetQName && origBase != cacheDomain && !shouldSkipForSaleCheck(origBase, dns.TypeA) {
			setPKCache(qc.route.routeIdx, origBase, entry, now)
		}
	}
	return qc.applyParkedVerdict(cacheDomain, matchedInfo, cacheHit)
}
