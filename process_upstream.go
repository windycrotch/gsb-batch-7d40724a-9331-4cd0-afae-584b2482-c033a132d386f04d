/*
File:    process_upstream.go
Version: 1.35.0
Last Updated: 02-Dec-2026

Description:
  Upstream exchange stage for the sdproxy resolution pipeline — the cache-miss
  path. Owns upstream group resolution, QNAME label-bounds enforcement,
  SingleFlight coalescing, outbound exchange, post-response checks, and reply write.

Changes:
  1.35.0 - [SECURITY/FIX] Included the resolved client group in the singleflight
           key so concurrent misses for different groups never coalesce, and
           recover a leader panic into an error so every waiter fails cleanly
           instead of hanging or re-panicking (no half-finished cache write).
  1.34.0 - [OPTIMIZE/DEDUP] Wired `qc.cacheSynth`, `isConsensusFailureAddr`,
           `qc.enforceResponseChecks`, `qc.stripUnsignedRRSIG`, `qc.sortAnswers`,
           `qc.runPostFilters`, and `hasNullIPAnswer`.
  1.33.0 - [FIX] Recorded `IncrCacheHit()` on `stale-fallback` and used `fullMsgRcode`.
  1.32.0 - [SECURITY/FIX] Skipped `applyRcodeOnlyWireTTL` on `stale-fallback`.
  1.31.0 - [FEAT] Applied `applyRcodeOnlyWireTTL` on upstream RCODE-only responses.
  1.30.0 - [SECURITY/FIX] Aligned `RRSIG` stripping in `serveFromUpstream`.
  1.29.0 - [FIX] Passed `cacheHit = false` into passive response checks.
  1.28.0 - [FIX] Emitted Simple Logging Mode audit lines in `enforceQnameLabelBounds`.
  1.27.0 - [FIX] Recorded `IncrPolicyBlock()` and `RecordBlockEvent()` on `LOG` consensus failure.
  1.26.0 - [FEAT] Added `enforceRFCComplianceResponseCheck`.
  1.25.0 - [SECURITY/FIX] Supported `block_action: "LOG"` on `strategy: "secure"`.
*/

package main

import (
	"errors"
	"fmt"
	"log"
	"strings"

	"github.com/miekg/dns"
)

func effectiveUpstreamGroup(routeName string) *UpstreamGroup {
	group := routeUpstreams[routeName]
	if group == nil || len(group.Servers) == 0 {
		group = routeUpstreams["default"]
	}
	if group == nil || len(group.Servers) == 0 {
		return nil
	}
	return group
}

func (qc *queryCtx) resolveUpstreamGroup() bool {
	if qc.group == nil {
		qc.group = effectiveUpstreamGroup(qc.route.routeName)
	}
	if qc.group != nil {
		return true
	}
	if logSimple {
		log.Printf("[DNS] [%s] %s -> %s %s | SERVFAIL | Policy: %s | Cache: MISS | FAILED: no upstreams configured",
			qc.protoEndpoint, qc.clientIP, qc.originalQName, qc.qtypeStr(), qc.effectivePolicyLabel())
	} else {
		log.Printf("[DNS] [%s] %s -> %s %s | ROUTE: %s (%s) | NO UPSTREAMS CONFIGURED",
			qc.protocol, qc.clientID, qc.originalQName, qc.qtypeStr(),
			qc.route.routeName, qc.route.routeOriginType)
	}
	IncrReturnCode(dns.RcodeServerFailure, false)
	dns.HandleFailed(qc.w, qc.r)
	return false
}

func (qc *queryCtx) enforceQnameLabelBounds() bool {
	if qc.group.IgnoreQnameLabels {
		return false
	}

	labels := countDomainLabels(qc.qNameTrimmed)
	if labels >= cfg.Server.QnameMinLabels && labels <= cfg.Server.QnameMaxLabels {
		return false
	}

	IncrPolicyBlock()
	reason := fmt.Sprintf("QNAME Label Bounds (%d labels)", labels)
	if qc.originalQNameTrimmed != qc.qNameTrimmed {
		reason += fmt.Sprintf(" (Target: %s)", qc.qNameTrimmed)
	}
	RecordBlockEvent(qc.clientIP, qc.originalQNameTrimmed, reason)

	if globalBlockAction == BlockActionLog {
		if logQueries {
			if logSimple {
				log.Printf("[DNS] [%s] %s -> %s %s | POLICY BLOCK (LOG ONLY): %s",
					qc.protoEndpoint, qc.clientIP, qc.originalQName, qc.qtypeStr(), reason)
			} else {
				log.Printf("[DNS] [%s] %s -> %s %s | %s (%s) | LOG ONLY",
					qc.protocol, qc.clientID, qc.originalQName, qc.qtypeStr(),
					qc.annotateAlias("POLICY BLOCK (LOG ONLY)"), reason)
			}
		}
		return false
	}

	dropped := writePolicyAction(qc.w, qc.r, PolicyActionBlock)
	if !dropped {
		qc.cacheSynth(PolicyActionBlock)
	}

	if logQueries {
		actionLogStr := policyActionLogStr(PolicyActionBlock, qc.q.Qtype)
		if logSimple {
			logQuerySimple(qc.protoEndpoint, qc.clientIP, qc.originalQName, qc.qtypeStr(), actionLogStr, "QNAME Label Bounds", false)
		} else {
			statusMark := "POLICY BLOCK"
			if dropped {
				statusMark = "POLICY DROP"
			}
			log.Printf("[DNS] [%s] %s -> %s %s | %s (Label Bounds) | %s",
				qc.protocol, qc.clientID, qc.originalQName, qc.qtypeStr(),
				qc.annotateAlias(statusMark), actionLogStr)
		}
	}
	return true
}

func (qc *queryCtx) serveFromUpstream() {
	sfClientName := ""
	if qc.group.HasClientName {
		sfClientName = qc.clientName
	}

	sfKey := buildSFKey(qc.qNameTrimmed, qc.q.Qtype, qc.q.Qclass, qc.route.routeIdx,
		qc.cacheKey.DoBit, qc.r.CheckingDisabled, qc.bypassGlobal, qc.bypassPolicies, qc.route.bypassLocal, qc.r.RecursionDesired, sfClientName, qc.clientGroup, qc.cacheKey.ECS)

	didUpstream := false
	v, sfErr, shared := sfGroup.Do(sfKey, func() (res any, err error) {
		didUpstream = true
		IncrUpstreamCall()

		// A panic inside the leader must resolve to a failure for *every*
		// waiter instead of propagating through singleflight (which would
		// re-panic in the waiters and bypass their failure answer). Nothing
		// is cached on this path, so no half-finished entry can leak.
		defer func() {
			if rec := recover(); rec != nil {
				res = nil
				err = fmt.Errorf("upstream resolution aborted: %v", rec)
			}
		}()

		ctx, cancel := newUpstreamCtx()
		defer cancel()

		msg, addr, err := qc.group.Exchange(ctx, qc.r, qc.clientID, qc.clientName, qc.clientAddr)
		if err != nil || msg == nil {
			if cfg.Cache.ServeStaleInfinite && !errors.Is(err, ErrSilentDrop) {
				fallbackMsg := new(dns.Msg)
				if CacheGetExpired(qc.cacheKey, qc.q.Name, fallbackMsg) {
					return sfResult{msg: fallbackMsg, addr: "stale-fallback"}, nil
				}
			}
			return sfResult{msg: msg, addr: addr}, err
		}

		if !isConsensusFailureAddr(addr) {
			if cfg.Cache.AnswerSort == "ip-sort" {
				applyAnswerSort(msg, "ip-sort")
			}
			if len(msg.Answer) > 0 && fullMsgRcode(msg) == dns.RcodeSuccess || cacheUpstreamNeg {
				CacheSet(qc.cacheKey, msg, qc.route.routeName)
			}
		}
		return sfResult{msg: msg, addr: addr}, nil
	})

	if shared && !didUpstream {
		coalescedTotal.Add(1)
	}
	if didUpstream {
		IncrUpstream(qc.route.routeName)
	}

	var finalResp *dns.Msg
	var upstreamUsed string
	if res, ok := v.(sfResult); ok {
		upstreamUsed = res.addr
		if res.msg != nil && sfErr == nil {
			finalResp = res.msg.Copy()
		}
	}

	if finalResp == nil {
		if sfErr != nil && errors.Is(sfErr, ErrSilentDrop) {
			IncrPolicyBlock()
			RecordBlockEvent(qc.clientIP, qc.originalQNameTrimmed, "Consensus Validation ("+qc.route.routeName+")")
			if logQueries {
				if logSimple {
					logQuerySimple(qc.protoEndpoint, qc.clientIP, qc.originalQName, qc.qtypeStr(), "DROP", "Consensus ("+qc.route.routeName+")", false)
				} else {
					log.Printf("[DNS] [%s] %s -> %s %s | ROUTE: %s (%s) | CONSENSUS DROP | DROP",
						qc.protocol, qc.clientID, qc.originalQName, qc.qtypeStr(),
						qc.route.routeName, qc.route.routeOriginType)
				}
			}
			return
		}

		if logSimple {
			log.Printf("[DNS] [%s] %s -> %s %s | SERVFAIL | Policy: %s | Cache: MISS | FAILED: %v",
				qc.protoEndpoint, qc.clientIP, qc.originalQName, qc.qtypeStr(),
				qc.effectivePolicyLabel(), sfErr)
		} else {
			upstreamLog := ""
			if upstreamUsed != "" {
				upstreamLog = " | UPSTREAM: " + cleanUpstreamHost(upstreamUsed)
			}
			log.Printf("[DNS] [%s] %s -> %s %s | ROUTE: %s (%s)%s | FAILED: %v",
				qc.protocol, qc.clientID, qc.originalQName, qc.qtypeStr(),
				qc.route.routeName, qc.route.routeOriginType, upstreamLog, sfErr)
		}
		IncrReturnCode(dns.RcodeServerFailure, false)
		dns.HandleFailed(qc.w, qc.r)
		return
	}

	isStaleFallback := upstreamUsed == "stale-fallback"
	if isStaleFallback {
		IncrCacheHit()
	}

	isConsensusLog := false
	if strings.HasPrefix(upstreamUsed, "consensus-log(") {
		isConsensusLog = true
		upstreamUsed = strings.TrimSuffix(strings.TrimPrefix(upstreamUsed, "consensus-log("), ")")
		IncrPolicyBlock()
		RecordBlockEvent(qc.clientIP, qc.originalQNameTrimmed, "Consensus Validation ("+qc.route.routeName+")")
		if logQueries {
			if logSimple {
				log.Printf("[DNS] [%s] %s -> %s %s | CONSENSUS BLOCK (LOG ONLY): Consensus (%s)",
					qc.protoEndpoint, qc.clientIP, qc.originalQName, qc.qtypeStr(), qc.route.routeName)
			} else {
				log.Printf("[DNS] [%s] %s -> %s %s | ROUTE: %s (%s) | CONSENSUS BLOCK (LOG ONLY) | Allowing fallback response",
					qc.protocol, qc.clientID, qc.originalQName, qc.qtypeStr(),
					qc.route.routeName, qc.route.routeOriginType)
			}
		}
	}

	if strings.HasPrefix(upstreamUsed, "consensus(") {
		IncrPolicyBlock()
		RecordBlockEvent(qc.clientIP, qc.originalQNameTrimmed, "Consensus Validation ("+qc.route.routeName+")")
		finalResp.Id = qc.originalID
		recordBlockMsgStats(finalResp, qc.originalQNameTrimmed)
		enforceUDPDefenses(qc.r, finalResp, qc.protocol, qc.clientAddr, qc.group)
		_ = qc.w.WriteMsg(finalResp)
		if logQueries {
			rcStr := getBlockActionLogStr(qc.q.Qtype)
			if logSimple {
				logQuerySimple(qc.protoEndpoint, qc.clientIP, qc.originalQName, qc.qtypeStr(), rcStr, "Consensus ("+qc.route.routeName+")", false)
			} else {
				log.Printf("[DNS] [%s] %s -> %s %s | ROUTE: %s (%s) | CONSENSUS BLOCK | %s",
					qc.protocol, qc.clientID, qc.originalQName, qc.qtypeStr(),
					qc.route.routeName, qc.route.routeOriginType, rcStr)
			}
		}
		return
	}

	qc.stripUnsignedRRSIG(finalResp)
	syncQuestionCasing(finalResp, qc.q.Name)

	if qc.enforceResponseChecks(finalResp, isStaleFallback) {
		return
	}

	if cfg.Cache.AnswerSort != "none" && (cfg.Cache.AnswerSort != "ip-sort" || isConsensusLog) {
		qc.sortAnswers(finalResp)
	}

	if qc.runPostFilters(&finalResp, isStaleFallback) {
		return
	}

	if !isStaleFallback {
		applyRcodeOnlyWireTTL(finalResp)
	}

	isNullIP := hasNullIPAnswer(finalResp)
	if isNullIP {
		IncrPolicyBlock()
		RecordBlockEvent(qc.clientIP, qc.originalQNameTrimmed, "Upstream NULL-IP ("+qc.route.routeName+")")
	}

	effRcode := fullMsgRcode(finalResp)
	upstreamSize, clientAdvertised := enforceUDPDefenses(qc.r, finalResp, qc.protocol, qc.clientAddr, qc.group)

	if qc.parentalForcedTTL > 0 {
		CapResponseTTL(finalResp, qc.parentalForcedTTL)
	}
	finalResp.Id = qc.originalID

	IncrReturnCode(effRcode, isNullIP)
	if effRcode == dns.RcodeNameError {
		IncrNXDomain(qc.originalQNameTrimmed)
	}
	if upstreamUsed != "" {
		IncrUpstreamHost(cleanUpstreamHost(upstreamUsed))
	}

	_ = qc.w.WriteMsg(finalResp)

	if logQueries {
		rcodeStr := RcodeStr(effRcode)
		if isNullIP {
			rcodeStr += " (NULL-IP)"
		}

		if logSimple {
			if qc.parentalReason == "ACTIVATING_UNTRIGGER" {
				qc.scheduleUntriggerExpiry()
			}
			logQuerySimple(qc.protoEndpoint, qc.clientIP, qc.originalQName, qc.qtypeStr(), rcodeStr, qc.effectivePolicyLabel(), isStaleFallback)
			return
		}

		var status string
		switch {
		case shared && !didUpstream:
			status = "COALESCED | " + rcodeStr
		case isNullIP:
			status = rcodeStr
		case finalResp.Truncated:
			status = fmt.Sprintf("TRUNCATED (TC=1, Upstream:%dB, Client:%dB) | %s",
				upstreamSize, clientAdvertised, rcodeStr)
		case upstreamUsed != "":
			status = "OK | " + rcodeStr
		default:
			status = "MISS | " + rcodeStr
		}

		if isStaleFallback {
			status = "INFINITE STALE FALLBACK | " + status
		}
		status = qc.annotateECS(qc.annotateAlias(qc.annotateParental(status)))

		log.Printf("[DNS] [%s] %s -> %s %s | ROUTE: %s (%s) | UPSTREAM: %s (%s) | %s",
			qc.protocol, qc.clientID, qc.originalQName, qc.qtypeStr(),
			qc.route.routeName, qc.route.routeOriginType,
			cleanUpstreamHost(upstreamUsed), qc.route.routeName, status)
	}
}
