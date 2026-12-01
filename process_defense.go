/*
File:    process_defense.go
Version: 1.22.0
Last Updated: 30-Nov-2026 14:46 CET
Description:
  UDP fragmentation/amplification defense (DNS Flag Day 2020, 1232B cap) and
  RFC 6891 EDNS0 OPT normalization.

Changes:
  1.22.0 - [PERF/OPTIMIZE] Evaluated `r.IsEdns0()` once per query and skipped
           upstream `resp.IsEdns0()` option scanning/allocations entirely when
           the client query carries no EDNS0 OPT record.
  1.21.0 - [SECURITY/FIX] Restricted `EDNS0_SUBNET` response echoing to trusted
           forwarder proxies when `group.ECSAction == "pass"`.
  1.20.0 - [SECURITY/FIX] Computed `upstreamSize` after stripping unauthorized
           `Extra` records.
  1.19.0 - [SECURITY/FIX] Preserved `uint16` extended RCODE width on `SetExtendedRcode`.
*/

package main

import (
	"net/netip"

	"github.com/miekg/dns"
)

func enforceUDPDefenses(r, resp *dns.Msg, protocol string, clientAddr netip.Addr, group *UpstreamGroup) (upstreamSize, clientAdvertised int) {
	clientAdvertised = 512
	limitApplied := 512

	reqOpt := r.IsEdns0()
	if reqOpt != nil {
		clientAdvertised = int(reqOpt.UDPSize())
		limitApplied = max(clientAdvertised, 512)
	}
	if protocol == "UDP" {
		limitApplied = min(limitApplied, 1232)
	}

	if reqOpt != nil {
		var clientSentTrustedECS bool
		if group != nil && group.ECSAction == "pass" && isTrustedProxy(clientAddr) {
			for _, o := range reqOpt.Option {
				if _, ok := o.(*dns.EDNS0_SUBNET); ok {
					clientSentTrustedECS = true
					break
				}
			}
		}

		respOpt := &dns.OPT{Hdr: dns.RR_Header{Name: ".", Rrtype: dns.TypeOPT}}
		respOpt.SetUDPSize(uint16(limitApplied))
		if reqOpt.Do() {
			respOpt.SetDo()
		}

		if upOpt := resp.IsEdns0(); upOpt != nil {
			if extRcode := uint16(upOpt.ExtendedRcode()); extRcode > 0 {
				respOpt.SetExtendedRcode(extRcode)
			}
			for _, o := range upOpt.Option {
				switch optVal := o.(type) {
				case *dns.EDNS0_EDE:
					respOpt.Option = append(respOpt.Option, optVal)
				case *dns.EDNS0_SUBNET:
					if clientSentTrustedECS {
						respOpt.Option = append(respOpt.Option, optVal)
					}
				}
			}
		}
		resp.Extra = []dns.RR{respOpt}
	} else {
		resp.Extra = nil
	}

	upstreamSize = resp.Len()
	if protocol == "UDP" && upstreamSize > limitApplied {
		resp.Truncated = true
		resp.Authoritative = false
		resp.Answer = nil
		resp.Ns = nil
	}
	return upstreamSize, clientAdvertised
}
