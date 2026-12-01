/*
File:    process_routing.go
Version: 1.26.0
Last Updated: 30-Nov-2026 08:00 CET

Description:
  Routing Engine for sdproxy: Domain Maps suffix walking, unified client route
  resolution, and Domain Policy / Client Route RCODE interceptions.

Changes:
  1.26.0 - [OPTIMIZE/DEDUP] Replaced 260-line `resolveClientRoute` implementation
           with `clientRoutes.match`, added shared `policyActionLogStr` helper,
           and consolidated Domain Policy and Client Route RCODE interception blocks.
  1.25.0 - [FIX] Emitted Simple Logging Mode audit log lines in `determineRouting`
           when `globalBlockAction == BlockActionLog`.
  1.24.0 - [FIX] Continued scanning wildcards/CIDRs for `force: true` entries.
  1.23.0 - [FIX] Evaluated `CC:` routes for `force: true` overrides.
  1.22.0 - [CLEANUP] Removed unused `sni` and `path` parameters.
  1.21.0 - [SECURITY/FIX] Evaluated `walkDomainMaps` against `originalQNameTrimmed`
           before `qNameTrimmed`.
  1.20.0 - [FEAT] Added `protoEndpoint` and Simple Logging Mode support.
  1.19.0 - [FEAT] Added `ednsMAC` parameter for EDNS0 Option 65001 matching.
  1.18.0 - [FIX] Normalized `sni:` and `path:` compound route matching.
  1.17.0 - [FEAT] Preserved incoming ECS log annotation on `localClientID`.
*/

package main

import (
	"log"
	"net/netip"

	"github.com/miekg/dns"
)

type routingContext struct {
	routeName       string
	routeIdx        uint16
	routeOriginType string
	bypassLocal     bool
	clientName      string
}

func policyActionLogStr(action int, qtype uint16) string {
	switch action {
	case PolicyActionBlock:
		return getBlockActionLogStr(qtype)
	case PolicyActionDrop:
		return "DROP"
	default:
		return RcodeStr(action)
	}
}

func resolveClientRoute(clientMAC, ednsMAC, clientIP string, clientAddr, ecsAddr netip.Addr, ecsPrefix netip.Prefix, clientNameLower, sniLower, pathLower, portStr string) (ParsedRoute, bool, string) {
	q := newClientMatchQuery(clientMAC, ednsMAC, clientIP, clientAddr, ecsAddr, ecsPrefix, clientNameLower, clientNameLower, sniLower, pathLower, portStr)
	it, origin, _, ok := clientRoutes.match(q)
	if !ok {
		return ParsedRoute{}, false, ""
	}
	return it.route, true, origin
}

func executeRouteIntercept(w dns.ResponseWriter, r *dns.Msg, q dns.Question, action int, clientIP, clientID, protocol, protoEndpoint, originalQName, originalQNameTrimmed, recordReason, simpleLabel string) bool {
	IncrPolicyBlock()
	RecordBlockEvent(clientIP, originalQNameTrimmed, recordReason)
	qStr := qtypeName(q.Qtype)

	if action == PolicyActionBlock && globalBlockAction == BlockActionLog {
		if logQueries {
			if logSimple {
				log.Printf("[DNS] [%s] %s -> %s %s | POLICY BLOCK (LOG ONLY): %s",
					protoEndpoint, clientIP, originalQName, qStr, simpleLabel)
			} else {
				log.Printf("[DNS] [%s] %s -> %s %s | POLICY BLOCK (LOG ONLY) (%s) | %s",
					protocol, clientID, originalQName, qStr, simpleLabel, getBlockActionLogStr(q.Qtype))
			}
		}
		return false
	}

	dropped := writePolicyAction(w, r, action)
	if logQueries {
		actionLogStr := policyActionLogStr(action, q.Qtype)
		if logSimple {
			logQuerySimple(protoEndpoint, clientIP, originalQName, qStr, actionLogStr, simpleLabel, false)
		} else {
			statusMark := "POLICY BLOCK"
			if dropped {
				statusMark = "POLICY DROP"
			}
			log.Printf("[DNS] [%s] %s -> %s %s | %s (%s) | %s",
				protocol, clientID, originalQName, qStr, statusMark, simpleLabel, actionLogStr)
		}
	}
	return true
}

func determineRouting(w dns.ResponseWriter, r *dns.Msg, q dns.Question, qNameTrimmed, originalQName, originalQNameTrimmed, clientIP string, clientAddr, ecsAddr netip.Addr, ecsPrefix netip.Prefix, ednsMAC, clientName, clientID, protocol, protoEndpoint string, bypassPolicies bool, bypassGlobal bool, clientRoute ParsedRoute, clientRouteMatched bool, routeOriginType string) (routingContext, bool) {
	ctx := routingContext{
		routeIdx:        routeIdxDefault,
		routeName:       "default",
		routeOriginType: "DEFAULT",
		bypassLocal:     false,
		clientName:      clientName,
	}

	var domainRouteMatched bool
	var domainRouteUpstream string
	var domainRouteBypass bool

	// 1. Domain Maps Walk
	if hasDomainRoutes || hasDomainPolicy.Load() {
		var (
			policyAction  int
			policyBlocked bool
			policyMatched string
			drUpstream    string
			drBypass      bool
			drMatched     bool
		)
		if originalQNameTrimmed != "" && originalQNameTrimmed != qNameTrimmed {
			policyAction, policyBlocked, policyMatched, drUpstream, drBypass, drMatched = walkDomainMaps(originalQNameTrimmed)
		}
		pa2, pb2, pm2, dru2, drb2, drm2 := walkDomainMaps(qNameTrimmed)
		if !policyBlocked && pb2 {
			policyAction, policyBlocked, policyMatched = pa2, pb2, pm2
		}
		if drm2 {
			drUpstream, drBypass, drMatched = dru2, drb2, drm2
		}

		if policyBlocked && !bypassPolicies && !bypassGlobal {
			label := "Domain Policy (" + policyMatched + ")"
			if executeRouteIntercept(w, r, q, policyAction, clientIP, clientID, protocol, protoEndpoint, originalQName, originalQNameTrimmed, label, label) {
				return ctx, true
			}
		}
		domainRouteMatched = drMatched
		domainRouteUpstream = drUpstream
		domainRouteBypass = drBypass
	}

	// 2. Client Identity Resolution
	if clientRouteMatched {
		ctx.routeOriginType = routeOriginType
		if clientRoute.ClientName != "" {
			ctx.clientName = clientRoute.ClientName
		}

		if clientRoute.HasRcode && !bypassPolicies {
			localClientID := clientID
			if ctx.clientName != clientName {
				localClientID = appendClientEDNS(buildClientID(clientIP, ctx.clientName, clientAddr), ecsAddr, ecsPrefix, ednsMAC)
			}
			recordReason := "Client Route Policy (" + ctx.routeOriginType + ")"
			simpleLabel := "Client Route (" + ctx.routeOriginType + ")"
			if executeRouteIntercept(w, r, q, clientRoute.Rcode, clientIP, localClientID, protocol, protoEndpoint, originalQName, originalQNameTrimmed, recordReason, simpleLabel) {
				return ctx, true
			}
		}

		if clientRoute.Upstream != "" {
			ctx.routeName = clientRoute.Upstream
			ctx.routeIdx = getRouteIdx(clientRoute.Upstream)
		}
		ctx.bypassLocal = clientRoute.BypassLocal
	}

	// 3. Domain Routing Override
	if domainRouteMatched && !(clientRouteMatched && clientRoute.Force) {
		ctx.routeName = domainRouteUpstream
		ctx.routeIdx = getRouteIdx(domainRouteUpstream)
		ctx.routeOriginType = "DOMAIN"
		ctx.bypassLocal = domainRouteBypass
	}

	return ctx, false
}
