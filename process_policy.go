/*
File:    process_policy.go
Version: 1.14.0
Last Updated: 30-Nov-2026 09:42 CET

Description:
  Evaluates query-level policies (RType, Obsolete QTypes, Filter AAAA, Strict PTR)
  and intercepts queries with synthetic blocks/drops.

Changes:
  1.14.0 - [OPTIMIZE/DEDUP] Collapsed four repetitive policy-exit blocks into a
           single `execPolicyExit` helper and exposed `(qc *queryCtx) enforcePolicyExits`.
  1.13.0 - [SECURITY/FIX] Annotated `spoofedAlias` on Obsolete QType, Filter AAAA,
           and Strict PTR log lines.
  1.12.0 - [FIX] Emitted Simple Logging Mode audit log lines on `rtype_policy: "BLOCK"`.
  1.11.0 - [FEAT] Added `protoEndpoint` and Simple Logging Mode support.
  1.10.0 - [SECURITY/FIX] Preserved `r.RecursionDesired` in `buildSynthCacheMsg`.
  1.9.0  - [SECURITY/FIX] Fixed message pool lifecycle on error branches.
  1.8.0  - [LOGGING/FIX] Repaired telemetry increments across policy exits.
*/

package main

import (
	"fmt"
	"log"

	"github.com/miekg/dns"
)

func execPolicyExit(w dns.ResponseWriter, r *dns.Msg, q dns.Question, action int, reason, simpleRcodeOverride, clientIP, clientID, protocol, protoEndpoint string, cacheKey DNSCacheKey, originalQName, originalQNameTrimmed, spoofedAlias string) bool {
	qStr := qtypeName(q.Qtype)
	IncrPolicyBlock()
	RecordBlockEvent(clientIP, originalQNameTrimmed, reason)

	withAlias := func(mark string) string {
		if spoofedAlias != "" {
			return fmt.Sprintf("SPOOFED ALIAS (%s) | %s", spoofedAlias, mark)
		}
		return mark
	}

	if action == PolicyActionBlock && globalBlockAction == BlockActionLog {
		if logQueries {
			if logSimple {
				log.Printf("[DNS] [%s] %s -> %s %s | POLICY BLOCK (LOG ONLY): %s",
					protoEndpoint, clientIP, originalQName, qStr, reason)
			} else {
				log.Printf("[DNS] [%s] %s -> %s %s | %s (%s) | %s",
					protocol, clientID, originalQName, qStr,
					withAlias("POLICY BLOCK (LOG ONLY)"), reason, getBlockActionLogStr(q.Qtype))
			}
		}
		return false
	}

	dropped := writePolicyAction(w, r, action)

	if cacheSynthFlag && !dropped && action != PolicyActionDrop && !(action == PolicyActionBlock && globalBlockAction == BlockActionDrop) {
		synthMsg := buildSynthCacheMsg(r, q, action)
		CacheSetSynth(cacheKey, synthMsg)
		msgPool.Put(synthMsg)
	}

	if logQueries {
		verboseAction := policyActionLogStr(action, q.Qtype)
		simpleAction := verboseAction
		if simpleRcodeOverride != "" && !dropped {
			simpleAction = simpleRcodeOverride
		}
		if logSimple {
			logQuerySimple(protoEndpoint, clientIP, originalQName, qStr, simpleAction, reason, false)
		} else {
			mark := "POLICY BLOCK"
			if dropped {
				mark = "POLICY DROP"
			}
			log.Printf("[DNS] [%s] %s -> %s %s | %s (%s) | %s",
				protocol, clientID, originalQName, qStr, withAlias(mark), reason, verboseAction)
		}
	}
	return true
}

func handlePolicyExits(w dns.ResponseWriter, r *dns.Msg, q dns.Question, qNameTrimmed, clientIP, clientID, protocol, protoEndpoint string, cacheKey DNSCacheKey, originalQName, originalQNameTrimmed, spoofedAlias string) bool {
	if hasRtypePolicy {
		if action, blocked := rtypePolicy[q.Qtype]; blocked {
			if execPolicyExit(w, r, q, action, "RType Policy ("+qtypeName(q.Qtype)+")", "", clientIP, clientID, protocol, protoEndpoint, cacheKey, originalQName, originalQNameTrimmed, spoofedAlias) {
				return true
			}
		}
	}
	if blockUnknownQtypes {
		if _, obsolete := obsoleteQtypes[q.Qtype]; obsolete {
			return execPolicyExit(w, r, q, dns.RcodeNotImplemented, "Obsolete QType ("+qtypeName(q.Qtype)+")", "", clientIP, clientID, protocol, protoEndpoint, cacheKey, originalQName, originalQNameTrimmed, spoofedAlias)
		}
	}
	if cfg.Server.FilterAAAA && q.Qtype == dns.TypeAAAA {
		return execPolicyExit(w, r, q, dns.RcodeSuccess, "Filter AAAA", "NOERROR (NODATA)", clientIP, clientID, protocol, protoEndpoint, cacheKey, originalQName, originalQNameTrimmed, spoofedAlias)
	}
	if cfg.Server.StrictPTR && q.Qtype == dns.TypePTR && !isValidReversePTR(qNameTrimmed) {
		return execPolicyExit(w, r, q, dns.RcodeNameError, "Strict PTR", "", clientIP, clientID, protocol, protoEndpoint, cacheKey, originalQName, originalQNameTrimmed, spoofedAlias)
	}
	return false
}

func (qc *queryCtx) enforcePolicyExits() bool {
	if qc.bypassPolicies || qc.bypassGlobal {
		return false
	}
	return handlePolicyExits(qc.w, qc.r, qc.q, qc.qNameTrimmed, qc.clientIP, qc.clientID, qc.protocol, qc.protoEndpoint, qc.cacheKey, qc.originalQName, qc.originalQNameTrimmed, qc.spoofedAlias)
}
