/*
File:    process_filters.go
Version: 2.42.0
Last Updated: 30-Nov-2026 09:53 CET

Description:
  Deep packet filtering for Target-Names, IP addresses, DNS Rebinding (SSRF)
  defense, shared global-block response dispatch, and RFC 1035 QNAME validation.

Changes:
  2.42.0 - [OPTIMIZE/DEDUP] Converted 24-argument `checkTargetNames`,
           `filterResponseIPs`, and `filterRebinding` functions into `queryCtx`
           methods, extracted shared `respondGlobalBlock` / `qc.respondBlock`,
           `qc.runPostFilters`, `qc.enforceResponseChecks`, and `ipFilterLogParts`.
  2.41.0 - [SECURITY/FIX] Permitted 254-byte trailing-dot FQDNs in `isValidQNAME`,
           checked `CheckRules` in `checkTargetNames`, and stripped invalidated
           `RRSIG` records in `filterResponseIPs`.
  2.40.0 - [FEAT] Applied `applyRcodeOnlyWireTTL` when `filterResponseIPs` strips all IPs.
  2.39.0 - [SECURITY/FIX] Cleared `resp.AuthenticatedData = false` when stripping IPs.
  2.38.0 - [SECURITY/FIX] Added `*dns.DNAME` target extraction in `checkTargetNames`.
  2.37.0 - [FEAT] Evaluated target names against `AnalyzeIDNHomograph`.
  2.36.0 - [SECURITY/FIX] Continued target scan when `globalBlockAction == BlockActionLog`.
  2.35.0 - [FIX] Emitted Simple Logging Mode audit lines on `BlockActionLog`.
  2.34.0 - [SECURITY/FIX] Enforced `enforceUDPDefenses` on block responses.
  2.33.0 - [FIX] Recorded `recordBlockMsgStats` on block responses.
*/

package main

import (
	"fmt"
	"log"
	"net/netip"
	"strings"

	"github.com/miekg/dns"
)

var validQNAMEChars = func() [256]bool {
	var v [256]bool
	for i := '0'; i <= '9'; i++ {
		v[i] = true
	}
	for i := 'a'; i <= 'z'; i++ {
		v[i] = true
	}
	for i := 'A'; i <= 'Z'; i++ {
		v[i] = true
	}
	v['-'], v['_'], v['*'], v['/'], v['+'], v['='] = true, true, true, true, true, true
	return v
}()

func isValidQNAME(name string, qtype uint16) bool {
	l := len(name)
	maxLen := 253
	if l > 1 && name[l-1] == '.' {
		maxLen = 254
	}
	if l == 0 || l > maxLen {
		return false
	}
	if name == "." {
		return true
	}

	labelLen := 0
	var lastChar byte
	hasSlash := false

	for i := 0; i < l; i++ {
		c := name[i]
		if c == '.' {
			if labelLen == 0 || labelLen > 63 || lastChar == '-' {
				return false
			}
			labelLen = 0
			lastChar = c
			continue
		}
		if (labelLen == 0 && c == '-') || !validQNAMEChars[c] {
			return false
		}
		if c == '*' && ((i != 0 && name[i-1] != '.') || (i+1 < l && name[i+1] != '.')) {
			return false
		}
		if c == '/' {
			hasSlash = true
		}
		labelLen++
		lastChar = c
	}

	if labelLen > 0 && (labelLen > 63 || lastChar == '-') {
		return false
	}
	if hasSlash {
		if qtype != dns.TypePTR && qtype != dns.TypeSOA && qtype != dns.TypeNS && qtype != dns.TypeTXT {
			return false
		}
		if !strings.HasSuffix(name, ".arpa.") && !strings.HasSuffix(name, ".arpa") {
			return false
		}
	}
	return true
}

var bogonPrefixes = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("10.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("127.0.0.0/8"),
	netip.MustParsePrefix("169.254.0.0/16"),
	netip.MustParsePrefix("172.16.0.0/12"),
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("192.31.196.0/24"),
	netip.MustParsePrefix("192.52.193.0/24"),
	netip.MustParsePrefix("192.88.99.0/24"),
	netip.MustParsePrefix("192.168.0.0/16"),
	netip.MustParsePrefix("192.175.48.0/24"),
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("224.0.0.0/4"),
	netip.MustParsePrefix("240.0.0.0/4"),
	netip.MustParsePrefix("::/128"),
	netip.MustParsePrefix("::1/128"),
	netip.MustParsePrefix("::/96"),
	netip.MustParsePrefix("::ffff:0:0/96"),
	netip.MustParsePrefix("0100::/64"),
	netip.MustParsePrefix("64:ff9b::/96"),
	netip.MustParsePrefix("64:ff9b:1::/48"),
	netip.MustParsePrefix("2001:2::/48"),
	netip.MustParsePrefix("2001:3::/32"),
	netip.MustParsePrefix("2001:4:112::/48"),
	netip.MustParsePrefix("2001:10::/28"),
	netip.MustParsePrefix("2001:20::/28"),
	netip.MustParsePrefix("2001:db8::/32"),
	netip.MustParsePrefix("3ffe::/16"),
	netip.MustParsePrefix("fc00::/7"),
	netip.MustParsePrefix("fe80::/10"),
	netip.MustParsePrefix("fec0::/10"),
	netip.MustParsePrefix("ff00::/8"),
}

func respondGlobalBlock(w dns.ResponseWriter, r *dns.Msg, qtype uint16, ttl uint32, cacheHit bool, protocol, protoEndpoint, clientIP, clientID, qNameDisplay, qTypeDisplay, qNameTrimmed, simpleReason, simpleLogOnly, verboseDrop, verboseLogOnly, verboseBlock string) bool {
	switch globalBlockAction {
	case BlockActionDrop:
		if logQueries {
			if logSimple {
				logQuerySimple(protoEndpoint, clientIP, qNameDisplay, qTypeDisplay, "DROP", simpleReason, cacheHit)
			} else {
				log.Printf("[DNS] [%s] %s -> %s %s | %s | DROP", protocol, clientID, qNameDisplay, qTypeDisplay, verboseDrop)
			}
		}
		return true
	case BlockActionLog:
		if logQueries {
			if logSimple {
				log.Printf("[DNS] [%s] %s -> %s %s | %s", protoEndpoint, clientIP, qNameDisplay, qTypeDisplay, simpleLogOnly)
			} else {
				log.Printf("[DNS] [%s] %s -> %s %s | %s | %s", protocol, clientID, qNameDisplay, qTypeDisplay, verboseLogOnly, getBlockActionLogStr(qtype))
			}
		}
		return false
	default:
		sendSynthesizedBlock(w, r, ttl, qNameTrimmed, protocol)
		if logQueries {
			rcStr := getBlockActionLogStr(qtype)
			if logSimple {
				logQuerySimple(protoEndpoint, clientIP, qNameDisplay, qTypeDisplay, rcStr, simpleReason, cacheHit)
			} else {
				log.Printf("[DNS] [%s] %s -> %s %s | %s | %s", protocol, clientID, qNameDisplay, qTypeDisplay, verboseBlock, rcStr)
			}
		}
		return true
	}
}

func (qc *queryCtx) respondBlock(ttl uint32, cacheHit bool, simpleReason, simpleLogOnly, verboseDrop, verboseLogOnly, verboseBlock string) bool {
	return respondGlobalBlock(qc.w, qc.r, qc.q.Qtype, ttl, cacheHit, qc.protocol, qc.protoEndpoint, qc.clientIP, qc.clientID, qc.originalQName, qc.qtypeStr(), qc.originalQNameTrimmed, simpleReason, simpleLogOnly, verboseDrop, verboseLogOnly, verboseBlock)
}

func (qc *queryCtx) enforceResponseChecks(msg *dns.Msg, cacheHit bool) bool {
	return qc.enforceForSaleResponseCheck(msg, cacheHit) ||
		qc.enforceParkedResponseCheck(msg, cacheHit) ||
		qc.enforceRFCComplianceResponseCheck(msg, cacheHit)
}

func (qc *queryCtx) runPostFilters(msg **dns.Msg, cacheHit bool) bool {
	if qc.checkTargetNames(*msg, cacheHit) {
		return true
	}
	*msg = transformResponse(*msg, qc.q.Qtype, qc.doBit, true)
	return qc.filterResponseIPs(*msg, cacheHit) || qc.filterRebinding(*msg, cacheHit)
}

func rrAnswerIP(rr dns.RR) (netip.Addr, bool) {
	switch rec := rr.(type) {
	case *dns.A:
		if a, ok := netip.AddrFromSlice(rec.A); ok {
			return a.Unmap(), true
		}
	case *dns.AAAA:
		if a, ok := netip.AddrFromSlice(rec.AAAA); ok {
			return a.Unmap(), true
		}
	}
	return netip.Addr{}, false
}

func ipFilterLogParts(reason, cat, matchedApex string) (logPrefix, catStr string) {
	logPrefix = "PARENTAL"
	if strings.HasPrefix(reason, "Domain Policy") {
		logPrefix = "POLICY"
		if start := strings.IndexByte(reason, '('); start != -1 {
			catStr = " " + reason[start:]
		}
	} else if cat != "" {
		catStr = fmt.Sprintf(" (Category: %s, rule: %s)", cat, matchedApex)
	}
	return logPrefix, catStr
}

func (qc *queryCtx) checkTargetNames(resp *dns.Msg, cacheHit bool) bool {
	if !cfg.Server.TargetName {
		return false
	}

	qStr := qc.qtypeStr()
	hasPar := qc.hasParentalIdentity()

	for _, rr := range resp.Answer {
		var target string
		targetAddr, isIP := rrAnswerIP(rr)
		if !isIP {
			switch rec := rr.(type) {
			case *dns.CNAME:
				target = rec.Target
			case *dns.DNAME:
				target = rec.Target
			case *dns.MX:
				target = rec.Mx
			case *dns.NS:
				target = rec.Ns
			case *dns.PTR:
				target = rec.Ptr
			case *dns.SRV:
				target = rec.Target
			case *dns.SOA:
				target = rec.Ns
			case *dns.SVCB:
				target = rec.Target
			case *dns.HTTPS:
				target = rec.Target
			default:
				continue
			}
		}

		if !targetAddr.IsValid() && (target == "" || target == ".") {
			continue
		}
		if target != "" {
			target = lowerTrimDot(target)
			if target != "" && !isValidQNAME(target, dns.TypeA) {
				continue
			}
		}

		targetBypass := qc.bypassPolicies

		// 0. Custom Rules
		if target != "" && !targetBypass {
			if ruleAct, ruleMatch := CheckRules(target, qc.clientGroup); ruleAct == "ALLOW" {
				targetBypass = true
			} else if ruleAct == "BLOCK" {
				IncrPolicyBlock()
				reason := "Custom Rule Target (" + ruleMatch + ")"
				if qc.clientGroup != "" && qc.clientGroup != "global" {
					reason += " [" + qc.clientGroup + "]"
				}
				RecordBlockEvent(qc.clientIP, target, reason)
				if qc.respondBlock(syntheticTTL, cacheHit, reason,
					"CUSTOM RULE BLOCK TARGET (LOG ONLY): "+reason,
					"CUSTOM RULE DROP TARGET ("+ruleMatch+")",
					"CUSTOM RULE BLOCK TARGET (LOG ONLY) ("+ruleMatch+")",
					"CUSTOM RULE BLOCK TARGET ("+ruleMatch+")") {
					return true
				}
				continue
			}
		}

		// 1. IDN Homograph / Punycode Protection
		if target != "" && hasIDNHomograph && !targetBypass && !qc.bypassGlobal {
			if violated, reason := AnalyzeIDNHomograph(target); violated {
				IncrIDNHomographBlock()
				targetReason := reason + " (Target)"
				RecordBlockEvent(qc.clientIP, target, targetReason)

				if idnAction == "LOG" || (idnAction == "BLOCK" && globalBlockAction == BlockActionLog) {
					if logQueries {
						if logSimple {
							log.Printf("[DNS] [%s] %s -> %s %s | IDN HOMOGRAPH TARGET (LOG ONLY): %s",
								qc.protoEndpoint, qc.clientIP, qc.originalQName, qStr, reason)
						} else {
							log.Printf("[DNS] [%s] %s -> %s %s | IDN HOMOGRAPH BLOCK TARGET (LOG ONLY) (%s) | LOG",
								qc.protocol, qc.clientID, qc.originalQName, qStr, reason)
						}
					}
				} else {
					dropped := writePolicyAction(qc.w, qc.r, idnActionCode)
					if logQueries {
						actionLogStr := policyActionLogStr(idnActionCode, qc.q.Qtype)
						if logSimple {
							logQuerySimple(qc.protoEndpoint, qc.clientIP, qc.originalQName, qStr, actionLogStr, targetReason, cacheHit)
						} else {
							statusMark := "IDN HOMOGRAPH BLOCK TARGET"
							if dropped {
								statusMark = "IDN HOMOGRAPH DROP TARGET"
							}
							log.Printf("[DNS] [%s] %s -> %s %s | %s (%s) | %s",
								qc.protocol, qc.clientID, qc.originalQName, qStr, statusMark, reason, actionLogStr)
						}
					}
					return true
				}
			}
		}

		// 2. Global Domain Policies
		if target != "" && hasDomainPolicy.Load() && !targetBypass && !qc.bypassGlobal {
			policyAction, policyBlocked, policyMatched, _, _, _ := walkDomainMaps(target)
			if policyBlocked {
				IncrPolicyBlock()
				RecordBlockEvent(qc.clientIP, target, "Domain Policy Target ("+policyMatched+")")

				if policyAction == PolicyActionBlock && globalBlockAction == BlockActionLog {
					if logQueries {
						if logSimple {
							log.Printf("[DNS] [%s] %s -> %s %s | POLICY BLOCK TARGET (LOG ONLY): Domain Policy (%s)",
								qc.protoEndpoint, qc.clientIP, qc.originalQName, qStr, policyMatched)
						} else {
							log.Printf("[DNS] [%s] %s -> %s %s | POLICY BLOCK TARGET (LOG ONLY) (Domain Policy (%s)) | %s",
								qc.protocol, qc.clientID, qc.originalQName, qStr, policyMatched, getBlockActionLogStr(qc.q.Qtype))
						}
					}
					continue
				}

				dropped := writePolicyAction(qc.w, qc.r, policyAction)
				if logQueries {
					actionLogStr := policyActionLogStr(policyAction, qc.q.Qtype)
					if logSimple {
						logQuerySimple(qc.protoEndpoint, qc.clientIP, qc.originalQName, qStr, actionLogStr, "Domain Policy Target ("+policyMatched+")", cacheHit)
					} else {
						statusMark := "POLICY BLOCK TARGET"
						if dropped {
							statusMark = "POLICY DROP TARGET"
						}
						log.Printf("[DNS] [%s] %s -> %s %s | %s (Domain Policy (%s)) | %s",
							qc.protocol, qc.clientID, qc.originalQName, qStr, statusMark, policyMatched, actionLogStr)
					}
				}
				return true
			}
		}

		// 3. Parental Control Profiles
		if hasPar {
			blocked, blockTTL, _, reason, cat, matchedApex := qc.checkParentalTarget(target, targetAddr, true, targetBypass)
			if blocked {
				IncrParentalBlock()
				domainStr := target
				if domainStr == "" && targetAddr.IsValid() {
					domainStr = targetAddr.String()
				}
				RecordBlockEvent(qc.clientIP, domainStr, reason+" (Target)")

				catStr := ""
				if cat != "" {
					catStr = fmt.Sprintf(" (Category: %s, apex: %s)", cat, matchedApex)
				}
				if qc.respondBlock(blockTTL, cacheHit, "Parental Target ("+reason+")",
					"PARENTAL BLOCK TARGET (LOG ONLY): "+reason,
					"PARENTAL DROP TARGET",
					"PARENTAL BLOCK TARGET (LOG ONLY)"+catStr,
					"PARENTAL BLOCK TARGET"+catStr) {
					return true
				}
				continue
			}
		}
	}
	return false
}

func (qc *queryCtx) filterResponseIPs(resp *dns.Msg, cacheHit bool) bool {
	if !cfg.Server.FilterIPs || len(resp.Answer) == 0 {
		return false
	}

	var (
		keptAnswers   []dns.RR
		filteredCount int
		totalIPs      int
		blockCat      string
		blockApex     string
		blockBlockTTL uint32
		blockReason   string
	)

	qStr := qc.qtypeStr()

	for i, rr := range resp.Answer {
		targetAddr, isIP := rrAnswerIP(rr)
		if !isIP {
			if keptAnswers != nil {
				keptAnswers = append(keptAnswers, rr)
			}
			continue
		}

		totalIPs++
		blocked, blockTTL, _, reason, cat, matchedApex := qc.checkParentalTarget("", targetAddr, true, qc.bypassPolicies)

		if !blocked && hasDomainPolicy.Load() && !qc.bypassPolicies && !qc.bypassGlobal {
			if cidrs := domainPolicyCIDRSnap.Load(); cidrs != nil {
				for _, c := range *cidrs {
					if c.prefix.Contains(targetAddr) {
						blocked, blockTTL = true, syntheticTTL
						reason = "Domain Policy IP Filter (" + c.prefix.String() + ")"
						break
					}
				}
			}
		}

		if !blocked {
			if keptAnswers != nil {
				keptAnswers = append(keptAnswers, rr)
			}
			continue
		}

		if keptAnswers == nil {
			keptAnswers = make([]dns.RR, 0, len(resp.Answer))
			keptAnswers = append(keptAnswers, resp.Answer[:i]...)
		}
		filteredCount++
		blockCat, blockApex, blockBlockTTL, blockReason = cat, matchedApex, blockTTL, reason

		ipStr := targetAddr.String()
		IncrFilteredIP(ipStr, qc.originalQNameTrimmed)
		RecordBlockEvent(qc.clientIP, qc.originalQNameTrimmed, reason+" (IP Filter: "+ipStr+" rule: "+matchedApex+")")

		if globalBlockAction == BlockActionLog {
			keptAnswers = append(keptAnswers, rr)
			if logQueries {
				if logSimple {
					log.Printf("[DNS] [%s] %s -> %s %s | IP FILTERED (LOG ONLY): %s (%s)",
						qc.protoEndpoint, qc.clientIP, qc.originalQName, qStr, ipStr, reason)
				} else {
					logPrefix, catStr := ipFilterLogParts(reason, cat, matchedApex)
					log.Printf("[DNS] [%s] %s -> %s %s | %s IP FILTERED (LOG ONLY)%s | Retained %s",
						qc.protocol, qc.clientID, qc.originalQName, qStr, logPrefix, catStr, ipStr)
				}
			}
		} else if logQueries && !logSimple {
			logPrefix, catStr := ipFilterLogParts(reason, cat, matchedApex)
			log.Printf("[DNS] [%s] %s -> %s %s | %s IP FILTERED%s | Removed %s",
				qc.protocol, qc.clientID, qc.originalQName, qStr, logPrefix, catStr, ipStr)
		}
	}

	if filteredCount == 0 {
		return false
	}

	remainingIPs := 0
	for _, rr := range keptAnswers {
		if rr.Header().Rrtype == dns.TypeA || rr.Header().Rrtype == dns.TypeAAAA {
			remainingIPs++
		}
	}

	if totalIPs > 0 && remainingIPs == 0 {
		if strings.HasPrefix(blockReason, "Domain Policy") {
			IncrPolicyBlock()
		} else {
			IncrParentalBlock()
		}
		logPrefix, catStr := ipFilterLogParts(blockReason, blockCat, blockApex)
		return qc.respondBlock(blockBlockTTL, cacheHit, "IP Filter ("+blockReason+")", "",
			logPrefix+" DROP IP FILTER"+catStr, "",
			logPrefix+" BLOCK IP FILTER"+catStr)
	}

	if len(keptAnswers) != len(resp.Answer) {
		resp.AuthenticatedData = false
		keptAnswers = stripRRSIGRecords(keptAnswers)
	}
	resp.Answer = keptAnswers
	if len(resp.Answer) == 0 && len(qc.r.Question) > 0 {
		SetNegativeSOA(resp, qc.r.Question[0].Name, syntheticTTL)
		applyRcodeOnlyWireTTL(resp)
	}
	return false
}

func (qc *queryCtx) filterRebinding(resp *dns.Msg, cacheHit bool) bool {
	if !hasRebindingProtection || len(resp.Answer) == 0 {
		return false
	}

	var blockedIP string
	for _, rr := range resp.Answer {
		addr, ok := rrAnswerIP(rr)
		if !ok || !addr.IsValid() || addr.IsUnspecified() {
			continue
		}
		if inPrefixes(addr, bogonPrefixes) {
			blockedIP = addr.String()
			break
		}
	}
	if blockedIP == "" {
		return false
	}

	IncrRebindingBlock()
	RecordBlockEvent(qc.clientIP, qc.originalQNameTrimmed, "DNS Rebinding Protection")

	return qc.respondBlock(syntheticTTL, cacheHit,
		"DNS Rebinding ("+blockedIP+")",
		"REBINDING BLOCK (LOG ONLY): Bogon IP "+blockedIP,
		"DROPPED (DNS Rebinding/Bogon IP: "+blockedIP+")",
		"BLOCKED (DNS Rebinding/Bogon IP: "+blockedIP+") (LOG ONLY)",
		"BLOCKED (DNS Rebinding/Bogon IP: "+blockedIP+")")
}
