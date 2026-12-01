/*
File:    process_query.go
Version: 1.6.0
Last Updated: 30-Nov-2026 09:35 CET

Description:
  Per-query execution context and shared pipeline methods for sdproxy.

Changes:
  1.6.0 - [OPTIMIZE/DEDUP] Added `cacheSynth`, `checkBothQNames`,
          `hasParentalIdentity`, `checkParentalTarget`, `applyFeatureVerdict`,
          `stripUnsignedRRSIG`, and `sortAnswers` methods on `queryCtx` to
          collapse repeated verdict/cache/parental/transform code across stages.
  1.5.0 - [FEAT] Added `protoEndpoint` and `effectivePolicyLabel` helpers.
  1.4.0 - [FEAT] Added `ednsMAC` to `queryCtx`.
  1.3.0 - [FIX] Added `ecsAddr` and `ecsPrefix` to `queryCtx`.
  1.2.0 - [FIX] Added `localPort` to `queryCtx`.
  1.1.0 - [FIX] Documented `group` population at stage 4 and used `itoa64`.
  1.0.0 - [REFACTOR] Extracted from `process.go`.
*/

package main

import (
	"log"
	"net/netip"

	"github.com/miekg/dns"
)

type queryCtx struct {
	w dns.ResponseWriter
	r *dns.Msg
	q dns.Question

	qNameTrimmed         string
	originalQName        string
	originalQNameTrimmed string
	originalID           uint16
	doBit                bool

	clientIP        string
	clientAddr      netip.Addr
	ecsAddr         netip.Addr
	ecsPrefix       netip.Prefix
	clientMAC       string
	ednsMAC         string
	clientName      string
	clientID        string
	clientNameLower string

	protocol      string
	protoEndpoint string
	sni           string
	sniLower      string
	path          string
	pathLower     string
	localPort     string

	sk          string
	clientGroup string

	bypassGlobal   bool
	bypassPolicies bool
	spoofedAlias   string

	route routingContext

	parentalForcedTTL   uint32
	parentalReason      string
	parentalCategory    string
	parentalMatchedApex string

	cacheKey DNSCacheKey
	group    *UpstreamGroup
}

func (qc *queryCtx) qtypeStr() string {
	return qtypeName(qc.q.Qtype)
}

func (qc *queryCtx) effectivePolicyLabel() string {
	switch {
	case qc.spoofedAlias != "":
		return "RRs (" + qc.spoofedAlias + ")"
	case qc.bypassPolicies:
		return "Custom Rule ALLOW"
	case qc.parentalCategory != "":
		return "Parental (" + qc.parentalCategory + ")"
	case qc.clientGroup != "" && qc.clientGroup != "default":
		return "Group (" + qc.clientGroup + ")"
	case qc.route.routeName != "":
		if qc.route.routeOriginType != "" && qc.route.routeOriginType != "DEFAULT" {
			return qc.route.routeName + " (" + qc.route.routeOriginType + ")"
		}
		return qc.route.routeName
	default:
		return "default"
	}
}

func (qc *queryCtx) cacheSynth(action int) {
	if !cacheSynthFlag || action == PolicyActionDrop || (action == PolicyActionBlock && globalBlockAction == BlockActionDrop) {
		return
	}
	synthMsg := buildSynthCacheMsg(qc.r, qc.q, action)
	CacheSetSynth(qc.cacheKey, synthMsg)
	msgPool.Put(synthMsg)
}

// buildInterceptionCacheKey derives the partition key for a synthetic policy
// block *before* the normal routing/cache stages run. Custom-rule and parental
// interceptions happen earlier than cache-key derivation, so they need an
// equivalent key that still carries the resolved client group, the rewritten
// query name and the current bypass flags. Because the key includes the group,
// a block cached for one group can never be served to another group querying
// the same domain.
func buildInterceptionCacheKey(qNameTrimmed string, q dns.Question, r *dns.Msg, doBit bool, clientName, clientGroup string, routeIdx uint16, bypassGlobal, bypassPolicies, bypassLocal bool) DNSCacheKey {
	// Interception blocks are always served by the synthetic route, so use the
	// effective default group only to decide on client-name/ECS partitioning.
	group := effectiveUpstreamGroup("")
	clientNameForCache, ecsForCache := probeCacheKeyPartitions(group, clientName, netip.Addr{}, netip.Addr{}, netip.Prefix{})
	return DNSCacheKey{
		Name:             qNameTrimmed,
		ClientName:       clientNameForCache,
		ClientGroup:      clientGroup,
		ECS:              ecsForCache,
		Qtype:            q.Qtype,
		Qclass:           q.Qclass,
		RouteIdx:         routeIdx,
		DoBit:            doBit || (group != nil && group.RequireDNSSECAD),
		CdBit:            r.CheckingDisabled,
		BypassGlobal:     bypassGlobal,
		BypassPolicies:   bypassPolicies,
		BypassLocal:      bypassLocal,
		RecursionDesired: r.RecursionDesired,
		PolicyEpoch:      currentPolicyEpoch(),
	}
}

// cacheInterceptionBlock stores a synthetic block under the given partition
// key when synthetic caching is enabled. Drops are never cached.
func cacheInterceptionBlock(key DNSCacheKey, r *dns.Msg, q dns.Question) {
	if !cacheSynthFlag || globalBlockAction == BlockActionDrop {
		return
	}
	synthMsg := buildSynthCacheMsg(r, q, PolicyActionBlock)
	CacheSetSynth(key, synthMsg)
	msgPool.Put(synthMsg)
}

func (qc *queryCtx) checkBothQNames(fn func(string) bool) bool {
	if qc.originalQNameTrimmed != qc.qNameTrimmed && fn(qc.originalQNameTrimmed) {
		return true
	}
	return fn(qc.qNameTrimmed)
}

func (qc *queryCtx) hasParentalIdentity() bool {
	return hasParental && (qc.sk != "" || qc.clientGroup != "" || qc.clientMAC != "" ||
		qc.ednsMAC != "" || qc.clientIP != "" || qc.ecsAddr.IsValid() ||
		qc.clientName != "" || qc.sni != "" || qc.path != "" || qc.localPort != "")
}

func (qc *queryCtx) checkParentalTarget(target string, targetAddr netip.Addr, silentStats, bypass bool) (bool, uint32, uint32, string, string, string) {
	return CheckParental(qc.sk, qc.clientGroup, qc.clientMAC, qc.ednsMAC, qc.clientIP,
		qc.clientAddr, qc.ecsAddr, qc.clientName, qc.clientNameLower,
		qc.sni, qc.sniLower, qc.path, qc.pathLower, qc.localPort,
		target, targetAddr, silentStats, bypass)
}

func (qc *queryCtx) applyFeatureVerdict(act string, actCode int, reason, simpleLogOnly, verboseLogOnly, blockMark, dropMark, detailSuffix string, cacheHit, isIDN bool) bool {
	if isIDN {
		IncrIDNHomographBlock()
	} else {
		IncrPolicyBlock()
	}
	RecordBlockEvent(qc.clientIP, qc.originalQNameTrimmed, reason)

	if act == "LOG" || (act == "BLOCK" && globalBlockAction == BlockActionLog) {
		if logQueries {
			if logSimple {
				log.Printf("[DNS] [%s] %s -> %s %s | %s",
					qc.protoEndpoint, qc.clientIP, qc.originalQName, qc.qtypeStr(), simpleLogOnly)
			} else {
				log.Printf("[DNS] [%s] %s -> %s %s | %s | LOG",
					qc.protocol, qc.clientID, qc.originalQName, qc.qtypeStr(), verboseLogOnly)
			}
		}
		return false
	}

	dropped := writePolicyAction(qc.w, qc.r, actCode)
	if !cacheHit && !dropped {
		qc.cacheSynth(actCode)
	}

	if logQueries {
		actionLogStr := policyActionLogStr(actCode, qc.q.Qtype)
		if logSimple {
			logQuerySimple(qc.protoEndpoint, qc.clientIP, qc.originalQName, qc.qtypeStr(), actionLogStr, reason, cacheHit)
		} else {
			statusMark := blockMark
			if dropped {
				statusMark = dropMark
			}
			statusMark = qc.annotateAlias(statusMark)
			log.Printf("[DNS] [%s] %s -> %s %s | %s (%s) | %s",
				qc.protocol, qc.clientID, qc.originalQName, qc.qtypeStr(),
				statusMark, detailSuffix, actionLogStr)
		}
	}
	return true
}

func (qc *queryCtx) stripUnsignedRRSIG(msg *dns.Msg) {
	if qc.doBit || msg == nil {
		return
	}
	if qc.q.Qtype != dns.TypeRRSIG {
		msg.Answer = stripRRSIGRecords(msg.Answer)
	}
	msg.Ns = stripRRSIGRecords(msg.Ns)
	if !qc.r.AuthenticatedData {
		msg.AuthenticatedData = false
	}
}

func (qc *queryCtx) sortAnswers(msg *dns.Msg) {
	var lAddr netip.Addr
	if cfg.Cache.AnswerSort == "proximity" {
		if ip := localAddrIP(qc.w); ip != nil {
			if a, ok := netip.AddrFromSlice(ip); ok {
				lAddr = a.Unmap()
			}
		}
	}
	applyAnswerSort(msg, cfg.Cache.AnswerSort, lAddr)
}
