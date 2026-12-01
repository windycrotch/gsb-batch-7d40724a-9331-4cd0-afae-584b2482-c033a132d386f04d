/*
File:    version.go
Version: 1.702.0
Last Updated: 01-Dec-2026 14:32 CET
Description:
  Global version, build time, and build number constants for sdproxy.

Changes:
  1.702.0 - [FIX/OPTIMIZE] Phase 4A-1b RFC Compliance probe optimization:
            - Validated `fullMsgRcode` in `probeDomainNSIndirection`,
              `probeTargetHasCNAME`, and `inspectMsgRFCCompliance` so `SERVFAIL` /
              `REFUSED` / Extended RCODE errors are cached with `rfcFailTTL` (60s)
              instead of 15-minute negative verdicts.
            - Fixed `PTR` cross-apex false positives under `strict: true` when
              probing out-of-packet PTR targets (`in-addr.arpa` / `ip6.arpa`).
            - Deduplicated NS/MX/SRV/SOA/PTR target indirection checks via
              `checkIndirection` and wired `SetWithZone`, `clampProbeTTL`, and
              `checkProbeCandidates` (~75 lines removed).
  1.701.0 - [SECURITY/PERF] Phase 4A-1a For-Sale & Parked probe optimization.
  1.700.0 - [FIX/PERF] Phase 3B-2 policy loader, custom rules & globals optimization.
  1.699.0 - [FIX/PERF] Phase 3B-1 identity, ASN & lease parsers optimization.
  1.698.0 - [FIX/PERF] Phase 3A-2 parental categories, consolidation, loader & parser.
  1.697.0 - [PERF/FIX] Phase 3A-1 parental core, background & schedule consolidation.
  1.696.0 - [SECURITY/OPTIMIZE] Phase 2B upstream net, parser & racing consolidation.
  1.695.0 - [FIX/OPTIMIZE] Phase 2A upstream core, DDR & exchange consolidation.
  1.694.0 - [FIX/OPTIMIZE] Phase 1 cache subsystem audit & optimization.
  1.693.0 - [OPTIMIZE/DEDUP] Phase 4B statistics & WebUI consolidation.
*/

package main

var (
	BuildVersion string = "v1.702.0"
	BuildTime    string = "01-Dec-2026 14:32 CET"
	BuildNumber  string = "773"
)
