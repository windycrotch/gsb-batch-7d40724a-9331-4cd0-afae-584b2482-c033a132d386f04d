/*
File:    transform.go
Version: 1.20.0
Last Updated: 30-Nov-2026 12:26 CET

Description:
  Outbound response mutation functions for sdproxy (`transformResponse`,
  `flattenCNAME`, and `applyAnswerSort`).

Changes:
  1.20.0 - [OPTIMIZE/DEDUP] Deduplicated `minimizeAnswer` section filtering via
           `filterRRs`, wired `rrAnswerIP` into `"ip-sort"`, and simplified
           32-bit and 128-bit proximity comparators with `cmp.Compare`.
  1.19.0 - [REFACTOR/PERF] Switched `flattenCNAME` to `walkBailiwickChain`.
  1.18.0 - [FIX] Normalized `*dns.AAAA` addresses with `.Unmap()` in `applyAnswerSort`.
  1.17.0 - [FIX] Normalized IPv4-mapped IPv6 addresses in `minProximityV6`.
  1.16.0 - [FEAT] Added `"proximity"` sorting to `applyAnswerSort`.
  1.15.0 - [SECURITY/FIX] Extended `flattenCNAME` to recognize RFC 6672 `DNAME`.
  1.14.0 - [SECURITY/FIX] Cleared `out.Ns` in `flattenCNAME`.
  1.13.0 - [SECURITY/FIX] Cleared `out.AuthenticatedData = false` in `flattenCNAME`.
  1.12.0 - [SECURITY/FIX] Bypassed `flattenCNAME` when `doBit` (`DO=1`) is set.
  1.11.0 - [SECURITY/FIX] Handled `RRSIG` records during flattening.
*/

package main

import (
	"cmp"
	"encoding/binary"
	"math/bits"
	"math/rand/v2"
	"net/netip"
	"slices"
	"strings"

	"github.com/miekg/dns"
)

func filterRRs(rrs []dns.RR, keep func(dns.RR) bool) []dns.RR {
	needFilter := false
	for _, rr := range rrs {
		if !keep(rr) {
			needFilter = true
			break
		}
	}
	if !needFilter {
		return rrs
	}
	kept := make([]dns.RR, 0, len(rrs))
	for _, rr := range rrs {
		if keep(rr) {
			kept = append(kept, rr)
		}
	}
	return kept
}

func transformResponse(msg *dns.Msg, qtype uint16, doBit, inPlace bool) *dns.Msg {
	if !cfg.Server.FlattenCNAME && !cfg.Server.MinimizeAnswer {
		return msg
	}
	out := msg
	if !inPlace {
		out = msg.Copy()
	}

	if cfg.Server.FlattenCNAME && !doBit && (qtype == dns.TypeA || qtype == dns.TypeAAAA) {
		flattenCNAME(out, qtype)
	}

	if cfg.Server.MinimizeAnswer {
		out.Ns = filterRRs(out.Ns, func(rr dns.RR) bool {
			rt := rr.Header().Rrtype
			return rt == dns.TypeSOA || (doBit && (rt == dns.TypeNSEC || rt == dns.TypeNSEC3 || rt == dns.TypeRRSIG))
		})
		out.Extra = filterRRs(out.Extra, func(rr dns.RR) bool {
			return rr.Header().Rrtype == dns.TypeOPT
		})
	}
	return out
}

func flattenCNAME(out *dns.Msg, qtype uint16) {
	if len(out.Answer) < 2 {
		return
	}

	queryName := ""
	if len(out.Question) > 0 {
		queryName = out.Question[0].Name
	} else {
		for _, rr := range out.Answer {
			if c, ok := rr.(*dns.CNAME); ok {
				queryName = c.Hdr.Name
				break
			}
		}
	}
	if queryName == "" {
		return
	}

	var chainStack [64]string
	chainNames, minTTL, exceeded := walkBailiwickChain(out.Answer, queryName, 16, &chainStack)
	if exceeded || len(chainNames) < 2 {
		return
	}

	finals := make([]dns.RR, 0, len(out.Answer)-1)
	for _, rr := range out.Answer {
		switch r := rr.(type) {
		case *dns.A:
			if qtype == dns.TypeA && isValidBailiwickName(chainNames, strings.ToLower(r.Hdr.Name)) {
				minTTL = min(minTTL, r.Hdr.Ttl)
				cp := *r
				cp.Hdr.Name = queryName
				finals = append(finals, &cp)
			}
		case *dns.AAAA:
			if qtype == dns.TypeAAAA && isValidBailiwickName(chainNames, strings.ToLower(r.Hdr.Name)) {
				minTTL = min(minTTL, r.Hdr.Ttl)
				cp := *r
				cp.Hdr.Name = queryName
				finals = append(finals, &cp)
			}
		}
	}

	if len(finals) == 0 {
		return
	}

	for _, rr := range finals {
		rr.Header().Ttl = minTTL
	}
	out.AuthenticatedData = false
	out.Answer = finals
	out.Ns = nil
}

// ---------------------------------------------------------------------------
// Address-Space Proximity Helpers (32-bit IPv4 & 128-bit IPv6)
// ---------------------------------------------------------------------------

func absDiff32(a, b uint32) uint32 {
	if a >= b {
		return a - b
	}
	return b - a
}

func absDiff128(a, b [2]uint64) [2]uint64 {
	if a[0] > b[0] || (a[0] == b[0] && a[1] >= b[1]) {
		lo, borrow := bits.Sub64(a[1], b[1], 0)
		hi, _ := bits.Sub64(a[0], b[0], borrow)
		return [2]uint64{hi, lo}
	}
	lo, borrow := bits.Sub64(b[1], a[1], 0)
	hi, _ := bits.Sub64(b[0], a[0], borrow)
	return [2]uint64{hi, lo}
}

func cmpU128(a, b [2]uint64) int {
	if c := cmp.Compare(a[0], b[0]); c != 0 {
		return c
	}
	return cmp.Compare(a[1], b[1])
}

func minProximityV4(ip netip.Addr, localV4 uint32, hasLocalV4 bool) (uint32, uint32) {
	if !ip.IsValid() {
		return ^uint32(0), ^uint32(0)
	}
	b := ip.Unmap().As4()
	val := binary.BigEndian.Uint32(b[:])
	minDist := ^uint32(0)
	if hasLocalV4 {
		minDist = absDiff32(val, localV4)
	}
	for _, ref := range proximityRefV4 {
		minDist = min(minDist, absDiff32(val, ref))
	}
	return minDist, val
}

func minProximityV6(ip netip.Addr, localV6 [2]uint64, hasLocalV6 bool) ([2]uint64, [2]uint64) {
	maxU128 := [2]uint64{^uint64(0), ^uint64(0)}
	if !ip.IsValid() {
		return maxU128, maxU128
	}
	b := ip.Unmap().As16()
	val := [2]uint64{
		binary.BigEndian.Uint64(b[0:8]),
		binary.BigEndian.Uint64(b[8:16]),
	}
	minDist := maxU128
	if hasLocalV6 {
		minDist = absDiff128(val, localV6)
	}
	for _, ref := range proximityRefV6 {
		if d := absDiff128(val, ref); cmpU128(d, minDist) < 0 {
			minDist = d
		}
	}
	return minDist, val
}

func applyAnswerSort(msg *dns.Msg, method string, localAddrs ...netip.Addr) bool {
	if method == "" || method == "none" || len(msg.Answer) < 2 {
		return false
	}

	var (
		hasLocalV4 bool
		localV4    uint32
		hasLocalV6 bool
		localV6    [2]uint64
	)
	if method == "proximity" && len(localAddrs) > 0 && localAddrs[0].IsValid() {
		if la := localAddrs[0].Unmap(); !la.IsUnspecified() {
			if la.Is4() {
				b := la.As4()
				localV4, hasLocalV4 = binary.BigEndian.Uint32(b[:]), true
			} else if la.Is6() {
				b := la.As16()
				localV6 = [2]uint64{binary.BigEndian.Uint64(b[0:8]), binary.BigEndian.Uint64(b[8:16])}
				hasLocalV6 = true
			}
		}
	}

	type rrItem struct {
		idx int
		rr  dns.RR
	}

	var aRecordsBuf, aaaaRecordsBuf [16]rrItem
	aRecords, aaaaRecords := aRecordsBuf[:0], aaaaRecordsBuf[:0]

	for i, rr := range msg.Answer {
		switch rr.Header().Rrtype {
		case dns.TypeA:
			aRecords = append(aRecords, rrItem{i, rr})
		case dns.TypeAAAA:
			aaaaRecords = append(aaaaRecords, rrItem{i, rr})
		}
	}

	changed := false

	processGroup := func(group []rrItem) {
		n := len(group)
		if n < 2 {
			return
		}

		var origBuf, sortBuf [16]dns.RR
		var original, sorted []dns.RR
		if n <= 16 {
			original, sorted = origBuf[:n], sortBuf[:n]
		} else {
			original, sorted = make([]dns.RR, n), make([]dns.RR, n)
		}
		for i, item := range group {
			original[i] = item.rr
		}
		copy(sorted, original)

		switch method {
		case "round-robin":
			first := sorted[0]
			copy(sorted, sorted[1:])
			sorted[n-1] = first
		case "random":
			rand.Shuffle(n, func(i, j int) {
				sorted[i], sorted[j] = sorted[j], sorted[i]
			})
		case "ip-sort":
			slices.SortStableFunc(sorted, func(a, b dns.RR) int {
				ipA, _ := rrAnswerIP(a)
				ipB, _ := rrAnswerIP(b)
				return ipA.Compare(ipB)
			})
		case "proximity":
			slices.SortStableFunc(sorted, func(a, b dns.RR) int {
				if rrA, okA := a.(*dns.A); okA {
					if rrB, okB := b.(*dns.A); okB {
						ipA, _ := netip.AddrFromSlice(rrA.A)
						ipB, _ := netip.AddrFromSlice(rrB.A)
						distA, valA := minProximityV4(ipA, localV4, hasLocalV4)
						distB, valB := minProximityV4(ipB, localV4, hasLocalV4)
						if c := cmp.Compare(distA, distB); c != 0 {
							return c
						}
						return cmp.Compare(valA, valB)
					}
				}
				if rrA, okA := a.(*dns.AAAA); okA {
					if rrB, okB := b.(*dns.AAAA); okB {
						ipA, _ := netip.AddrFromSlice(rrA.AAAA)
						ipB, _ := netip.AddrFromSlice(rrB.AAAA)
						distA, valA := minProximityV6(ipA, localV6, hasLocalV6)
						distB, valB := minProximityV6(ipB, localV6, hasLocalV6)
						if c := cmpU128(distA, distB); c != 0 {
							return c
						}
						return cmpU128(valA, valB)
					}
				}
				return 0
			})
		}

		for i := range sorted {
			if sorted[i] != original[i] {
				changed = true
				for j, item := range group {
					msg.Answer[item.idx] = sorted[j]
				}
				break
			}
		}
	}

	processGroup(aRecords)
	processGroup(aaaaRecords)
	return changed
}
