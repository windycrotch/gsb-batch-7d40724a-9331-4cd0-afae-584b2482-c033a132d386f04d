/*
File:    process_security.go
Version: 1.39.0
Last Updated: 30-Nov-2026 10:00 CET

Description:
  Pre-routing Security & Admission Guards for sdproxy:
    - Source Address Admissibility, ACL, Rate Limiting & Penalty Box
    - Web UI Client Blocks, QClass/QNAME Validation, Anti-Amplification
    - DGA ML, Exfiltration, Subdomain Limit & Search Domain Leak Prevention

Changes:
  1.39.0 - [OPTIMIZE/DEDUP] Unified DGA, Exfiltration, and Subdomain Limit
           3-way action/logging handlers into `handleAnomalyVerdict`, and
           replaced manual ACL, WebUI Client Block, and Search Leak blocks
           with `checkACL` and `respondGlobalBlock`.
  1.38.0 - [SECURITY/FIX] Skipped underscored service labels and `ddrHostnames`
           in DGA/Subdomain Limit, and returned `SERVFAIL` on non-UDP cold boot.
  1.37.0 - [FEAT] Applied `applyRcodeOnlyWireTTL` in `executeSecurityBlock`.
  1.36.0 - [SECURITY/FIX] Moved IDN Homograph evaluation to `queryCtx`.
  1.35.0 - [FEAT] Wired `AnalyzeIDNHomograph`.
  1.34.0 - [SECURITY/FIX] Recorded block stats/events in `LOG` mode.
  1.33.0 - [FIX] Emitted Simple Logging Mode notices in `LOG` mode.
  1.32.0 - [CLEANUP] Removed unused `localPort` parameter.
  1.31.0 - [SECURITY/FIX] Enforced `enforceUDPDefenses` on `FORMERR`.
  1.30.0 - [SECURITY/FIX] Enforced `enforceUDPDefenses` across security blocks.
*/

package main

import (
	"fmt"
	"log"
	"net/netip"
	"strings"
	"sync/atomic"
	"time"

	"github.com/miekg/dns"
)

var unidentifiedSourceLastLog atomic.Int64

func executeSecurityBlock(w dns.ResponseWriter, r *dns.Msg, q dns.Question, actionStr, protocol, protoEndpoint, clientIP, clientID, simplePolicy, verboseIntercept string) {
	var msg *dns.Msg
	if actionStr == "BLOCK" {
		msg = generateBlockMsg(r, syntheticTTL)
	} else {
		rcode, ok := dns.StringToRcode[actionStr]
		if !ok {
			rcode = dns.RcodeNameError
		}
		msg = msgPool.Get().(*dns.Msg)
		*msg = dns.Msg{}
		msg.SetReply(r)
		msg.Authoritative = true
		msg.RecursionAvailable = true
		msg.Rcode = rcode
		if rcode == dns.RcodeNameError || rcode == dns.RcodeSuccess {
			SetNegativeSOA(msg, q.Name, syntheticTTL)
			applyRcodeOnlyWireTTL(msg)
		}
		PreserveEDNS0(r, msg)
	}

	recordBlockMsgStats(msg, lowerTrimDot(q.Name))
	enforceUDPDefenses(r, msg, protocol, netip.Addr{}, nil)
	_ = w.WriteMsg(msg)

	if logQueries {
		logAction := RcodeStr(msg.Rcode)
		if actionStr == "BLOCK" {
			logAction = getBlockActionLogStr(q.Qtype)
		}
		if logSimple {
			logQuerySimple(protoEndpoint, clientIP, q.Name, qtypeName(q.Qtype), logAction, simplePolicy, false)
		} else {
			log.Printf("[DNS] [%s] %s -> %s %s | %s | %s",
				protocol, clientID, q.Name, qtypeName(q.Qtype), verboseIntercept, logAction)
		}
	}

	msgPool.Put(msg)
}

func handleAnomalyVerdict(w dns.ResponseWriter, r *dns.Msg, q dns.Question, actionRaw, qNameTrimmed, clientIP, clientID, protocol, protoEndpoint, reason, simplePolicy, simpleBlockPol, simpleLogMsg, verboseLogMsg, verboseDropMsg, verboseInterceptMsg string, suppressLog bool) bool {
	actionStr := strings.ToUpper(actionRaw)
	RecordBlockEvent(clientIP, qNameTrimmed, reason)

	if actionStr == "LOG" || (actionStr == "BLOCK" && globalBlockAction == BlockActionLog) {
		if logQueries && !suppressLog {
			if logSimple {
				log.Printf("[DNS] [%s] %s -> %s %s | %s", protoEndpoint, clientIP, q.Name, qtypeName(q.Qtype), simpleLogMsg)
			} else {
				log.Printf("[DNS] [%s] %s -> %s %s | %s | LOG", protocol, clientID, q.Name, qtypeName(q.Qtype), verboseLogMsg)
			}
		}
		return false
	}

	if actionStr == "DROP" || (actionStr == "BLOCK" && globalBlockAction == BlockActionDrop) {
		if logQueries && !suppressLog {
			if logSimple {
				logQuerySimple(protoEndpoint, clientIP, q.Name, qtypeName(q.Qtype), "DROP", simplePolicy, false)
			} else {
				log.Printf("[DNS] [%s] %s -> %s %s | %s | DROP", protocol, clientID, q.Name, qtypeName(q.Qtype), verboseDropMsg)
			}
		}
		return true
	}

	executeSecurityBlock(w, r, q, actionStr, protocol, protoEndpoint, clientIP, clientID, simpleBlockPol, verboseInterceptMsg)
	return true
}

func isWebUIClientBlocked(ids ...string) bool {
	for _, id := range ids {
		if id != "" {
			if _, ok := webuiClientBlocks.Load(id); ok {
				return true
			}
		}
	}
	return false
}

func enforceSecurityGuards(w dns.ResponseWriter, r *dns.Msg, q dns.Question, qNameTrimmed, clientIP string, clientAddr netip.Addr, clientMAC, ednsMAC, clientName, clientID, protocol, protoEndpoint string) bool {
	// 0.0 Source Address Admissibility
	if !clientAddr.IsValid() && (hasDNSACL || hasRateLimit) {
		IncrDroppedRateLimit()
		now := time.Now().UnixNano()
		last := unidentifiedSourceLastLog.Load()
		if now-last > int64(60*time.Second) && unidentifiedSourceLastLog.CompareAndSwap(last, now) && logSystem {
			log.Printf("[SECURITY] Dropping query from an unidentifiable source address on %s (raw: %q). "+
				"ACLs and/or rate limiting are enabled and cannot evaluate an unparseable origin, so the query fails closed. "+
				"If sdproxy sits behind a proxy or tunnel, verify it preserves the real client address.",
				protocol, clientIP)
		}
		return true
	}

	// 0.1 ACL Gate
	if hasDNSACL && !checkACL(clientAddr, dnsACLAllow, dnsACLDeny) {
		return true
	}

	// 0.2 Rate Limiting & Penalty Box
	if hasRateLimit {
		allowed, isBanned := AllowClient(clientIP, clientAddr)
		if !allowed {
			IncrDroppedRateLimit()
			if logQueries && !isBanned {
				if logSimple {
					logQuerySimple(protoEndpoint, clientIP, q.Name, qtypeName(q.Qtype), "DROP", "Rate Limit", false)
				} else {
					log.Printf("[DNS] [%s] %s -> %s %s | DROPPED (Rate Limit Exceeded)",
						protocol, clientID, q.Name, qtypeName(q.Qtype))
				}
			}
			return true
		}
	}

	IncrQueryTotal()
	IncrTalker(clientIP, clientName)
	TouchClientSeen(clientIP, clientMAC)
	if ednsMAC != "" && ednsMAC != clientMAC {
		TouchClientSeen("", ednsMAC)
	}

	// 0.25 WebUI Client Block
	if cfg.WebUI.Enabled && isWebUIClientBlocked(clientIP, clientMAC, ednsMAC) {
		IncrPolicyBlock()
		RecordBlockEvent(clientIP, qNameTrimmed, "WebUI Client Block")
		if respondGlobalBlock(w, r, q.Qtype, syntheticTTL, false, protocol, protoEndpoint, clientIP, clientID, q.Name, qtypeName(q.Qtype), qNameTrimmed,
			"WebUI Client Block", "WEBUI CLIENT BLOCK (LOG ONLY)",
			"WEBUI CLIENT DROP", "WEBUI CLIENT BLOCK (LOG ONLY)", "WEBUI CLIENT BLOCK") {
			return true
		}
	}

	// 0.3 Class Check
	if q.Qclass != dns.ClassINET {
		reason := fmt.Sprintf("Non-INET Class (%d)", q.Qclass)
		IncrPolicyBlock()
		RecordBlockEvent(clientIP, qNameTrimmed, reason)
		PenalizeClient(clientIP, clientAddr, 1)
		writePolicyAction(w, r, dns.RcodeRefused)
		if logQueries {
			if logSimple {
				logQuerySimple(protoEndpoint, clientIP, q.Name, qtypeName(q.Qtype), "REFUSED", reason, false)
			} else {
				log.Printf("[DNS] [%s] %s -> %s %s | POLICY BLOCK (%s) | REFUSED",
					protocol, clientID, q.Name, qtypeName(q.Qtype), reason)
			}
		}
		return true
	}

	// 0.4 QNAME Validation (RFC 1035 / RFC 1123)
	if !isValidQNAME(q.Name, q.Qtype) {
		IncrPolicyBlock()
		RecordBlockEvent(clientIP, qNameTrimmed, "Malformed QNAME (RFC Violation)")
		IncrReturnCode(dns.RcodeFormatError, false)
		PenalizeClient(clientIP, clientAddr, 2)

		resp := msgPool.Get().(*dns.Msg)
		*resp = dns.Msg{}
		resp.SetReply(r)
		resp.SetRcode(r, dns.RcodeFormatError)
		enforceUDPDefenses(r, resp, protocol, netip.Addr{}, nil)
		_ = w.WriteMsg(resp)
		msgPool.Put(resp)

		if logQueries {
			if logSimple {
				logQuerySimple(protoEndpoint, clientIP, q.Name, qtypeName(q.Qtype), "FORMERR", "Malformed QNAME", false)
			} else {
				log.Printf("[DNS] [%s] %s -> %s %s | POLICY BLOCK (Malformed QNAME) | FORMERR",
					protocol, clientID, q.Name, qtypeName(q.Qtype))
			}
		}
		return true
	}

	// 0.5 Anti-Amplification (ANY over UDP)
	if q.Qtype == dns.TypeANY && protocol == "UDP" {
		IncrPolicyBlock()
		RecordBlockEvent(clientIP, qNameTrimmed, "Anti-Amplification (ANY over UDP)")
		PenalizeClient(clientIP, clientAddr, 1)
		if logQueries {
			if logSimple {
				logQuerySimple(protoEndpoint, clientIP, q.Name, "ANY", "DROP", "Anti-Amplification", false)
			} else {
				log.Printf("[DNS] [%s] %s -> %s ANY | POLICY DROP (Anti-Amplification) | DROP",
					protocol, clientID, q.Name)
			}
		}
		return true
	}

	// 0.6 Startup Guard
	if hasParental && !(cfg.Server.FastStart || cfg.Parental.FastStart) && !catMapInitialized.Load() {
		rcLabel := "DROP"
		if protocol != "UDP" {
			IncrReturnCode(dns.RcodeServerFailure, false)
			dns.HandleFailed(w, r)
			rcLabel = "SERVFAIL"
		}
		if logQueries {
			if logSimple {
				logQuerySimple(protoEndpoint, clientIP, q.Name, qtypeName(q.Qtype), rcLabel, "Startup Guard", false)
			} else {
				log.Printf("[DNS] [%s] %s -> %s %s | %s (Waiting for parental categories to load)",
					protocol, clientID, q.Name, qtypeName(q.Qtype), rcLabel)
			}
		}
		return true
	}

	IncrDomain(qNameTrimmed)
	isDDRHost := ddrHostnames != nil && ddrHostnames[qNameTrimmed]

	// 0.7 DGA ML Detection
	if hasDGA && !isDDRHost && !strings.HasPrefix(qNameTrimmed, "_") && !strings.Contains(qNameTrimmed, "._") {
		_, eTLD := extractETLDPlusOne(qNameTrimmed)
		domainCore := qNameTrimmed
		if len(eTLD) < len(qNameTrimmed) {
			if cut := len(qNameTrimmed) - len(eTLD) - 1; cut > 0 && qNameTrimmed[cut] == '.' {
				domainCore = qNameTrimmed[:cut]
			}
		}

		if score := AnalyzeDGA(qNameTrimmed, domainCore); score >= (cfg.Server.DGA.Threshold - 1e-9) {
			IncrDGABlock()
			scoreTag := fmt.Sprintf("(Score: %.1f)", score)
			if handleAnomalyVerdict(w, r, q, cfg.Server.DGA.Action, qNameTrimmed, clientIP, clientID, protocol, protoEndpoint,
				fmt.Sprintf("DGA Detected %s", scoreTag), "DGA", "DGA",
				fmt.Sprintf("DGA (LOG ONLY): Score %.1f", score),
				"DGA DETECTION (LOG ONLY) "+scoreTag,
				"DGA DROP "+scoreTag,
				"DGA INTERCEPT "+scoreTag, false) {
				return true
			}
		}
	}

	// 0.8 Exfiltration Volumetric Profiling
	if hasExfiltration && clientAddr.IsValid() {
		if allowed, isBanned, bps := AnalyzeExfiltration(clientAddr, r.Len()); !allowed {
			IncrExfilBlock()
			reason := fmt.Sprintf("Data Exfiltration Anomaly (BPS: %.0f)", bps)
			if isBanned {
				reason = "Data Exfiltration (Blackholed)"
			}
			bpsTag := fmt.Sprintf("(BPS: %.0f)", bps)
			if handleAnomalyVerdict(w, r, q, cfg.Server.Exfiltration.Action, qNameTrimmed, clientIP, clientID, protocol, protoEndpoint,
				reason, "Exfiltration", "Exfiltration",
				fmt.Sprintf("EXFILTRATION (LOG ONLY): %.0f BPS", bps),
				"EXFILTRATION DETECTION (LOG ONLY) "+bpsTag,
				"EXFIL DROP "+bpsTag,
				"EXFIL INTERCEPT "+bpsTag, isBanned) {
				return true
			}
		}
	}

	// 0.85 Subdomain Limit / Info-Stealer Defense
	if hasSubdomainLimit && !isDDRHost {
		if allowed, actionStr := AnalyzeSubdomainLimit(clientAddr, qNameTrimmed); !allowed {
			IncrSubdomainBlock()
			if handleAnomalyVerdict(w, r, q, actionStr, qNameTrimmed, clientIP, clientID, protocol, protoEndpoint,
				"Subdomain Exfiltration Limit Exceeded", "Subdomain Limit", "SUBDOMAIN LIMIT",
				"SUBDOMAIN LIMIT (LOG ONLY)",
				"SUBDOMAIN LIMIT DETECTION (LOG ONLY)",
				"SUBDOMAIN LIMIT DROP",
				"SUBDOMAIN LIMIT INTERCEPT", false) {
				return true
			}
		}
	}

	// 0.9 Search Domain Leak Prevention
	if searchDomainLeakPrevention && clientAddr.IsValid() {
		if baseDomain, baseReason := checkRecentBlockAppend(clientAddr, qNameTrimmed); baseDomain != "" {
			reason := "Search Append of " + baseDomain
			IncrPolicyBlock()
			IncrBlockedDomain(qNameTrimmed, reason)
			verboseDetail := fmt.Sprintf("(%s, original reason: %s)", reason, baseReason)
			if respondGlobalBlock(w, r, q.Qtype, syntheticTTL, false, protocol, protoEndpoint, clientIP, clientID, q.Name, qtypeName(q.Qtype), qNameTrimmed,
				"Search Leak ("+baseDomain+")", "SEARCH LEAK (LOG ONLY): "+reason,
				"POLICY DROP "+verboseDetail, "POLICY BLOCK (LOG ONLY) "+verboseDetail, "POLICY BLOCK "+verboseDetail) {
				return true
			}
		}
	}

	return false
}
