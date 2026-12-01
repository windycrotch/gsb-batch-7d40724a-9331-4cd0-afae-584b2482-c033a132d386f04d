/*
File:    process.go
Version: 3.160.0
Last Updated: 02-Dec-2026

Description:
  Master orchestrator for the sdproxy per-query DNS resolution pipeline.

Changes:
  3.160.0 - [SECURITY/FIX] Moved alias-chain resolution into the deterministic
            `resolveClientIdentity` (bounded hops + cycle detection, strict
            forced-route precedence) so identity, routing, rules, parental
            checks and cache partitioning always observe one client group;
            custom-rule and parental blocks now write synthetic answers into
            that group's cache partition (policy-epoch tagged).
  3.159.0 - [OPTIMIZE/DEDUP] Assembled `queryCtx` immediately after routing so
            parental, policy-exit, and strict-PTR stages share `queryCtx`
            methods (`hasParentalIdentity`, `checkParentalTarget`,
            `enforcePolicyExits`, `cacheSynth`), and unified Custom Rule and
            Parental blocks onto `respondGlobalBlock` and `hasNullIPAnswer`.
  3.158.0 - [FIX] Fixed multi-hop `client_name` route chaining in `ProcessDNS`.
  3.157.0 - [SECURITY/FIX] Re-evaluated group-specific `rrs:` on alias rewrites.
  3.156.0 - [SECURITY/FIX] Multi-hop `rrs:` evaluation up to 4 hops.
  3.155.0 - [CLEANUP] Removed unreachable dead code in Step 2.
  3.154.0 - [SECURITY/FIX] Executed `handleSpoofedRecords` after `client_name` overrides.
  3.153.0 - [SECURITY/FIX] Propagated `Force` and `BypassLocal` across multi-hop loops.
  3.152.0 - [SECURITY/FIX] Protected forced route attributes from unforced overrides.
  3.151.0 - [SECURITY/FIX] Re-evaluated `domainRoutes` on rewritten aliases.
  3.150.0 - [REFACTOR/FIX] Consolidated multi-hop `client_name` loops.
*/

package main

import (
	"fmt"
	"log"
	"net"
	"net/netip"
	"strconv"
	"strings"

	"github.com/miekg/dns"
)

func recordBlockMsgStats(resp *dns.Msg, qNameTrimmed string) {
	if resp == nil {
		return
	}
	IncrReturnCode(resp.Rcode, hasNullIPAnswer(resp))
	if resp.Rcode == dns.RcodeNameError && qNameTrimmed != "" {
		IncrNXDomain(qNameTrimmed)
	}
}

func ProcessDNS(w dns.ResponseWriter, r *dns.Msg, clientIP, protocol, sni, path string) {
	var clientAddr netip.Addr
	if clientIP != "" {
		if a, err := netip.ParseAddr(clientIP); err == nil {
			clientAddr = a.Unmap().WithZone("")
			if clientAddr != a {
				clientIP = clientAddr.String()
			}
			if clientAddr.IsValid() && (clientAddr.IsMulticast() || clientAddr.IsUnspecified() || (clientAddr.Is4() && clientAddr.As4() == [4]byte{255, 255, 255, 255})) {
				IncrDroppedRateLimit()
				return
			}
		}
	}

	defer func() {
		if rec := recover(); rec != nil {
			log.Printf("[PANIC] Recovered in ProcessDNS (%s / %s): %v", protocol, clientIP, rec)
			func() {
				defer func() {
					if r2 := recover(); r2 != nil {
						log.Printf("[PANIC] Secondary panic recovered during error handling: %v", r2)
					}
				}()
				PenalizeClient(clientIP, clientAddr, -1)
				if r != nil {
					IncrReturnCode(dns.RcodeServerFailure, false)
					dns.HandleFailed(w, r)
				}
			}()
		}
	}()

	// ── 0. Sanity + throttle ──────────────────────────────────────────────
	if r == nil || len(r.Question) != 1 {
		if r != nil {
			dns.HandleFailed(w, r)
		}
		return
	}
	if !AcquireQuery() {
		if protocol != "UDP" {
			dns.HandleFailed(w, r)
		}
		return
	}
	defer ReleaseQuery()

	q := r.Question[0]
	qNameTrimmed := lowerTrimDot(q.Name)
	originalQName := q.Name
	originalQNameTrimmed := qNameTrimmed
	originalID := r.Id

	var (
		doBit     bool
		ecsAddr   netip.Addr
		ecsPrefix netip.Prefix
		ednsMAC   string
	)
	trustedForwarder := isTrustedProxy(clientAddr)
	if !cfg.Server.AllowCDBit && !trustedForwarder {
		r.CheckingDisabled = false
	}
	if opt := r.IsEdns0(); opt != nil {
		doBit = opt.Do()
		if trustedForwarder {
			for _, o := range opt.Option {
				switch v := o.(type) {
				case *dns.EDNS0_SUBNET:
					if !ecsAddr.IsValid() && v.Address != nil {
						if addr, ok := netip.AddrFromSlice(v.Address); ok {
							ecsAddr = addr.Unmap()
							maxBits := 128
							if ecsAddr.Is4() {
								maxBits = 32
							}
							if bits := int(v.SourceNetmask); bits >= 0 && bits <= maxBits {
								if p, err := ecsAddr.Prefix(bits); err == nil {
									ecsPrefix = p.Masked()
								}
							}
						}
					}
				case *dns.EDNS0_LOCAL:
					if v.Code == edns0OptMAC && ednsMAC == "" {
						ednsMAC = parseEDNS0MAC(v.Data)
					}
				}
			}
		}
	}

	clientMAC := LookupMAC(clientIP)
	lookupMAC := clientMAC
	if lookupMAC == "" {
		lookupMAC = ednsMAC
	}
	clientName := LookupNameByMACOrIP(lookupMAC, clientIP)

	var localPort string
	if w.LocalAddr() != nil {
		if _, p, err := net.SplitHostPort(w.LocalAddr().String()); err == nil {
			localPort = p
		} else if p, err := strconv.ParseUint(w.LocalAddr().String(), 10, 16); err == nil {
			localPort = strconv.FormatUint(p, 10)
		}
	}

	protoEndpoint := formatProtoEndpoint(protocol, localPort, path)
	sniLower := strings.ToLower(sni)
	pathLower := strings.ToLower(path)
	initialClientID := appendClientEDNS(buildClientID(clientIP, clientName, clientAddr), ecsAddr, ecsPrefix, ednsMAC)

	// ── 1. Security & Admission ───────────────────────────────────────────
	if enforceSecurityGuards(w, r, q, originalQNameTrimmed, clientIP, clientAddr, clientMAC, ednsMAC, clientName, initialClientID, protocol, protoEndpoint) {
		return
	}

	// ── 1.5 DDR interception ──────────────────────────────────────────────
	if handleDDR(w, r, q, originalQNameTrimmed, clientIP, initialClientID, protocol, protoEndpoint) {
		return
	}

	// ── 1.6 Identity resolution & alias-chain convergence ─────────────────
	// A single deterministic resolution produces the effective client name,
	// parental/custom-rule group, state key and merged client route. Bounded
	// hops plus cycle detection guarantee that aliases converge to one stable
	// identity, so every subsequent stage (routing, rules, parental checks,
	// cache partitioning, interception) refers to the same client group.
	identity := resolveClientIdentity(
		clientMAC, ednsMAC, clientIP, clientAddr, ecsAddr, ecsPrefix,
		clientName, sni, sniLower, path, pathLower, localPort,
	)
	var (
		sk                 string
		clientGroup        string
		clientNameLower    string
		clientID           string
		clientRoute        ParsedRoute
		clientRouteMatched bool
		routeOriginType    string
		bypassGlobal       bool
	)
	clientName = identity.clientName
	clientNameLower = identity.clientNameLower
	clientID = identity.clientID
	sk, clientGroup = identity.sk, identity.clientGroup
	clientRoute = identity.route
	clientRouteMatched = identity.routeMatched
	routeOriginType = identity.routeOrigin
	bypassGlobal = identity.bypassGlobal

	if clientRouteMatched && clientRoute.Upstream == "" && clientGroup != "" && !clientRoute.HasRcode {
		if grp, ok := cfg.Groups[clientGroup]; ok {
			if grp.Upstream != "" {
				clientRoute.Upstream = grp.Upstream
			}
			if !clientRoute.BypassLocal && grp.BypassLocal {
				clientRoute.BypassLocal = true
			}
		}
	}

	// ── 1.6 Spoofed Records (RRs) ─────────────────────────────────────────
	var spoofedAlias string
	if hasRRs {
		for rrHop := 0; rrHop < 4; rrHop++ {
			prevQName := qNameTrimmed
			intercepted, alias := handleSpoofedRecords(&w, r, &q, &qNameTrimmed, clientGroup, clientIP, clientID, protocol, protoEndpoint, bypassGlobal)
			if intercepted {
				return
			}
			if alias != "" {
				spoofedAlias = alias
			}
			if qNameTrimmed == prevQName {
				break
			}
			if handleDDR(w, r, q, qNameTrimmed, clientIP, clientID, protocol, protoEndpoint) {
				return
			}
		}
	}

	// ── 1.8 Custom Rules Engine ───────────────────────────────────────────
	ruleAction, ruleMatch := CheckRules(originalQNameTrimmed, clientGroup)
	if ruleAction == "" && qNameTrimmed != originalQNameTrimmed {
		ruleAction, ruleMatch = CheckRules(qNameTrimmed, clientGroup)
	}

	if ruleAction == "BLOCK" {
		IncrPolicyBlock()
		reason := "Custom Rule (" + ruleMatch + ")"
		if clientGroup != "" && clientGroup != "global" {
			reason += " [" + clientGroup + "]"
		}
		RecordBlockEvent(clientIP, originalQNameTrimmed, reason)
		if respondGlobalBlock(w, r, q.Qtype, syntheticTTL, false, protocol, protoEndpoint, clientIP, clientID, originalQName, qtypeName(q.Qtype), originalQNameTrimmed,
			reason, "CUSTOM RULE BLOCK (LOG ONLY): "+reason, "CUSTOM RULE DROP", "CUSTOM RULE BLOCK (LOG ONLY)", "CUSTOM RULE BLOCK") {
			// Cache the block under this client's group partition so repeated
			// blocked queries converge on the same answer, while other groups
			// querying the same name can never hit it.
			interceptKey := buildInterceptionCacheKey(qNameTrimmed, q, r, doBit, clientName, clientGroup, routeIdxDefault, bypassGlobal, false, false)
			cacheInterceptionBlock(interceptKey, r, q)
			return
		}
	}

	bypassPolicies := ruleAction == "ALLOW"
	if bypassPolicies && logQueries && !logSimple {
		log.Printf("[DNS] [%s] %s -> %s %s | CUSTOM RULE ALLOW | Bypassing policies", protocol, clientID, originalQName, qtypeName(q.Qtype))
	}

	// ── 2. Routing Engine ─────────────────────────────────────────────────
	routeCtx, intercepted := determineRouting(w, r, q, qNameTrimmed, originalQName, originalQNameTrimmed, clientIP, clientAddr, ecsAddr, ecsPrefix, ednsMAC, clientName, clientID, protocol, protoEndpoint, bypassPolicies, bypassGlobal, clientRoute, clientRouteMatched, routeOriginType)
	if intercepted {
		return
	}

	qc := &queryCtx{
		w: w, r: r, q: q,
		qNameTrimmed:         qNameTrimmed,
		originalQName:        originalQName,
		originalQNameTrimmed: originalQNameTrimmed,
		originalID:           originalID,
		doBit:                doBit,
		clientIP:             clientIP,
		clientAddr:           clientAddr,
		ecsAddr:              ecsAddr,
		ecsPrefix:            ecsPrefix,
		clientMAC:            clientMAC,
		ednsMAC:              ednsMAC,
		clientName:           clientName,
		clientNameLower:      clientNameLower,
		clientID:             clientID,
		protocol:             protocol,
		protoEndpoint:        protoEndpoint,
		sni:                  sni,
		sniLower:             sniLower,
		path:                 path,
		pathLower:            pathLower,
		localPort:            localPort,
		sk:                   sk,
		clientGroup:          clientGroup,
		bypassGlobal:         bypassGlobal,
		bypassPolicies:       bypassPolicies,
		spoofedAlias:         spoofedAlias,
		route:                routeCtx,
	}

	// ── 3. Parental Controls ──────────────────────────────────────────────
	if qc.hasParentalIdentity() {
		checkTarget := originalQNameTrimmed
		isPTR := false
		var targetAddr netip.Addr

		if q.Qtype == dns.TypePTR {
			if extractedIP := extractIPFromPTR(originalQNameTrimmed); extractedIP != "" {
				if a, err := netip.ParseAddr(extractedIP); err == nil {
					targetAddr = a.Unmap()
					checkTarget = ""
				} else {
					checkTarget = extractedIP
				}
				isPTR = true
			}
		}

		blocked, blockTTL, forcedTTL, reason, cat, matchedApex := qc.checkParentalTarget(checkTarget, targetAddr, false, bypassPolicies)
		if !blocked && qNameTrimmed != originalQNameTrimmed {
			b2, btl2, ftl2, r2, c2, ma2 := qc.checkParentalTarget(qNameTrimmed, netip.Addr{}, true, bypassPolicies)
			if b2 {
				blocked, blockTTL, forcedTTL, reason, cat, matchedApex = b2, btl2, ftl2, r2, c2, ma2
				isPTR = false
			} else if c2 != "" && cat == "" {
				forcedTTL, reason, cat, matchedApex = ftl2, r2, c2, ma2
			}
		}

		if blocked {
			IncrParentalBlock()
			blockReason := reason
			ptrLogStr := ""
			if isPTR {
				ptrTarget := checkTarget
				if targetAddr.IsValid() {
					ptrTarget = targetAddr.String()
				}
				blockReason += " (PTR IP: " + ptrTarget + ")"
				ptrLogStr = " [PTR Target IP: " + ptrTarget + "]"
			}
			RecordBlockEvent(clientIP, originalQNameTrimmed, blockReason)

			catStr := ""
			if cat != "" {
				catStr = fmt.Sprintf(" (Category: %s, apex: %s)", cat, matchedApex)
			}
			qTypeDisp := qc.qtypeStr()
			if ptrLogStr != "" && globalBlockAction != BlockActionDrop && globalBlockAction != BlockActionLog && !logSimple {
				qTypeDisp += ptrLogStr
			}
			if respondGlobalBlock(w, r, q.Qtype, blockTTL, false, protocol, protoEndpoint, clientIP, clientID, originalQName, qTypeDisp, originalQNameTrimmed,
				"Parental ("+blockReason+")", "PARENTAL BLOCK (LOG ONLY): "+blockReason,
				"PARENTAL DROP", "PARENTAL BLOCK (LOG ONLY)"+catStr, "PARENTAL BLOCK"+catStr) {
				// Persist the parental block in the same group partition as the
				// rest of this client's cache so subsequent queries are stable
				// and cannot leak into another group's cache space.
				interceptKey := buildInterceptionCacheKey(qc.qNameTrimmed, qc.q, qc.r, qc.doBit, qc.clientName, qc.clientGroup, qc.route.routeIdx, qc.bypassGlobal, qc.bypassPolicies, qc.route.bypassLocal)
				cacheInterceptionBlock(interceptKey, qc.r, qc.q)
				return
			}
		}
		qc.parentalForcedTTL = forcedTTL
		qc.parentalReason = reason
		qc.parentalCategory = cat
		qc.parentalMatchedApex = matchedApex
	} else {
		IncrGroup("default")
	}

	qc.deriveCacheKey()

	// ── 3.55–3.7 Pre-cache IDN & cached probe checks ──────────────────────
	if qc.enforceIDNHomographCheck() ||
		qc.enforceForSaleCachedOnly() ||
		qc.enforceParkedCachedOnly() ||
		qc.enforceRFCComplianceCachedOnly() {
		return
	}

	// ── 4. Cache lookup ───────────────────────────────────────────────────
	if qc.serveFromCache() {
		return
	}

	// ── 5. Policy exits ───────────────────────────────────────────────────
	if qc.enforcePolicyExits() {
		return
	}

	// ── 6. Local A/AAAA/PTR answers ───────────────────────────────────────
	if handleLocalIdentity(qc.w, qc.r, qc.q, qc.qNameTrimmed, qc.clientID, qc.clientIP, qc.protocol, qc.protoEndpoint, qc.route.routeName, qc.route.routeOriginType, qc.route.bypassLocal, qc.cacheKey, qc.parentalForcedTTL, qc.originalQName, qc.spoofedAlias) {
		return
	}

	// ── 6.5 Strict PTR Leakage Prevention ─────────────────────────────────
	if cfg.Server.StrictPTR && qc.q.Qtype == dns.TypePTR && !qc.bypassPolicies && !qc.bypassGlobal {
		if ipStr := extractIPFromPTR(qc.qNameTrimmed); ipStr != "" {
			if addr, err := netip.ParseAddr(ipStr); err == nil && (addr.IsPrivate() || addr.IsLoopback() || addr.IsLinkLocalUnicast()) {
				IncrPolicyBlock()
				RecordBlockEvent(qc.clientIP, qc.originalQNameTrimmed, "Strict PTR (LAN Leakage Prevention)")

				dropped := writePolicyAction(qc.w, qc.r, dns.RcodeNameError)
				if !dropped {
					qc.cacheSynth(dns.RcodeNameError)
				}
				if logQueries {
					if logSimple {
						rcStr := "NXDOMAIN"
						if dropped {
							rcStr = "DROP"
						}
						logQuerySimple(qc.protoEndpoint, clientIP, qc.originalQName, "PTR", rcStr, "Strict PTR", false)
					} else {
						statusMark := "POLICY BLOCK"
						if dropped {
							statusMark = "POLICY DROP"
						}
						log.Printf("[DNS] [%s] %s -> %s PTR | %s (Strict PTR Leakage) | NXDOMAIN",
							qc.protocol, qc.clientID, qc.originalQName, qc.annotateAlias(statusMark))
					}
				}
				return
			}
		}
	}

	// ── 7. Upstream group, label bounds & active miss probes ──────────────
	if !qc.resolveUpstreamGroup() ||
		qc.enforceQnameLabelBounds() ||
		qc.enforceForSaleCheck() ||
		qc.enforceParkedCheck() ||
		qc.enforceRFCComplianceCheck() {
		return
	}

	// ── 8. Upstream exchange ──────────────────────────────────────────────
	qc.serveFromUpstream()
}
