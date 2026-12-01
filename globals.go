/*
File:    globals.go
Version: 1.50.0
Last Updated: 01-Dec-2026 14:20 CET
Description:
  Package-level runtime state, ACL helpers, background ticker runner, domain
  suffix matcher, and feature-presence flags for sdproxy.

Changes:
  1.50.0 - [OPTIMIZE/PERF] Replaced `dpMapHolder`, `dpCIDRHolder`, and
           `dpRegexHolder` `atomic.Value` boxing structs with zero-allocation
           `atomic.Pointer` globals (~30 lines removed).
  1.49.0 - [OPTIMIZE/DEDUP] Added `boolOr`, `startTicker`, and `inDomainSet`.
  1.48.0 - [OPTIMIZE/DEDUP] Replaced 28 individual client-route globals with
           unified `clientRoutes`, and added `inPrefixes` and `checkACL`.
  1.47.0 - [CLEANUP] Removed unused `routeIdxLocal` variable.
  1.46.0 - [FEAT] Added `hasIDNHomograph` feature-presence flag.
  1.45.0 - [FEAT] Added `hasRFCCompliance` feature-presence flag.
  1.44.0 - [FEAT] Added `proximityRefV4` and `proximityRefV6` slices.
  1.43.0 - [FEAT] Added `logSimple` global boolean flag.
  1.42.0 - [FEAT] Added `hasParked` feature-presence flag.
  1.41.0 - [FEAT] Added `hasForSale` feature-presence flag.
*/

package main

import (
	"net"
	"net/netip"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

func historyDir() string { return cfg.WebUI.HistoryDir }

func retentionHours() int {
	if cfg.WebUI.HistoryRetentionHours > 0 {
		return cfg.WebUI.HistoryRetentionHours
	}
	return 24
}

func boolOr(p *bool, def bool) bool {
	if p != nil {
		return *p
	}
	return def
}

// startTicker runs fn periodically until shutdownCh closes.
func startTicker(interval time.Duration, fn func()) {
	if interval <= 0 {
		return
	}
	go func() {
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				fn()
			case <-shutdownCh:
				return
			}
		}
	}()
}

// inDomainSet walks label boundaries of domain against set with zero allocations.
func inDomainSet(domain string, set map[string]bool) bool {
	if len(set) == 0 || domain == "" {
		return false
	}
	for search := domain; ; {
		if set[search] {
			return true
		}
		idx := strings.IndexByte(search, '.')
		if idx < 0 {
			return false
		}
		search = search[idx+1:]
	}
}

const (
	BlockActionNull = iota
	BlockActionDrop
	BlockActionIP
	BlockActionLog
	BlockActionRcode
)

var (
	globalBlockAction int
	globalBlockRcode  int
	globalBlockIPv4   []net.IP
	globalBlockIPv6   []net.IP
)

var (
	clientRoutes     clientRouteTable
	clientNameRoutes map[string]ParsedRoute
	domainRoutes     map[string]domainRouteEntry
	routeUpstreams   map[string]*UpstreamGroup
)

var (
	proximityRefV4 []uint32
	proximityRefV6 [][2]uint64
)

type spoofRecord struct {
	IPs   []netip.Addr
	CNAME string
}

type spoofRegexRecord struct {
	raw string
	re  *regexp.Regexp
	rec spoofRecord
}

var (
	globalRRs       map[string]spoofRecord
	globalRRRegexes []spoofRegexRecord
	groupRRs        map[string]map[string]spoofRecord
	groupRRRegexes  map[string][]spoofRegexRecord
	hasRRs          bool
)

var (
	ddrHostnames       map[string]bool
	ddrHostnamesList   []string
	ddrIPv4            []net.IP
	ddrIPv6            []net.IP
	ddrDoHPort         uint16 = 443
	ddrDoTPort         uint16 = 853
	ddrDoQPort         uint16 = 853
	ddrECHConfig       []byte
	tlsAuthorizedNames []string
)

type dpCidrEntry struct {
	prefix netip.Prefix
	action int
}

type dpRegexEntry struct {
	raw    string
	re     *regexp.Regexp
	action int
}

var (
	rtypePolicy           map[uint16]int
	domainPolicySnap      atomic.Pointer[map[string]int]
	domainPolicyCIDRSnap  atomic.Pointer[[]dpCidrEntry]
	domainPolicyRegexSnap atomic.Pointer[[]dpRegexEntry]
)

const (
	PolicyActionDrop  = -1
	PolicyActionBlock = -2
)

var (
	routeIdxByName  map[string]uint16
	routeIdxDefault uint16
)

var (
	dnsACLAllow []netip.Prefix
	dnsACLDeny  []netip.Prefix
	hasDNSACL   bool

	webUIACLAllow []netip.Prefix
	webUIACLDeny  []netip.Prefix
	hasWebUIACL   bool

	trustedProxies []netip.Prefix
)

func inPrefixes(addr netip.Addr, prefixes []netip.Prefix) bool {
	if !addr.IsValid() {
		return false
	}
	for _, p := range prefixes {
		if p.Contains(addr) {
			return true
		}
	}
	return false
}

func checkACL(addr netip.Addr, allow, deny []netip.Prefix) bool {
	if inPrefixes(addr, deny) {
		return false
	}
	return len(allow) == 0 || inPrefixes(addr, allow)
}

func isTrustedProxy(addr netip.Addr) bool {
	if !addr.IsValid() {
		return false
	}
	if len(trustedProxies) == 0 {
		return addr.IsLoopback()
	}
	return inPrefixes(addr, trustedProxies)
}

var (
	hasMACRoutes        bool
	hasMACWildRoutes    bool
	hasClientNameRoutes bool
	hasDomainRoutes     bool
	hasRtypePolicy      bool
	hasDomainPolicy     atomic.Bool
	blockUnknownQtypes  bool

	hasRateLimit               bool
	hasRebindingProtection     bool
	searchDomainLeakPrevention bool
	hasDGA                     bool
	hasExfiltration            bool
	hasSubdomainLimit          bool
	hasForSale                 bool
	hasParked                  bool
	hasRFCCompliance           bool
	hasIDNHomograph            bool

	forceRefreshStartup     bool
	catMapInitialized       atomic.Bool
	autoEnabledFlattenCNAME bool

	logSimple     bool
	logQueries    bool
	logASNDetails bool
	logStrategy   bool
	logParental   bool
	logIdentity   bool
	logCaching    bool
	logDDR        bool
	logTLS        bool
	logSystem     bool
	logWebUI      bool
	logRouting    bool

	syntheticTTL     uint32
	ipVersionSupport string
)

var obsoleteQtypes = map[uint16]string{
	3: "MD", 4: "MF", 7: "MB", 8: "MG", 9: "MR", 10: "NULL",
	11: "WKS", 14: "MINFO", 19: "X25", 20: "ISDN", 21: "RT",
	22: "NSAP", 23: "NSAP-PTR", 24: "SIG", 25: "KEY", 26: "PX",
	27: "GPOS", 30: "NXT", 31: "EID", 32: "NIMLOC", 34: "ATMA",
	38: "A6", 40: "SINK", 99: "SPF", 100: "UINFO", 101: "UID",
	102: "GID", 103: "UNSPEC", 253: "MAILB", 254: "MAILA",
}

var globalBootstrapServers []*Upstream

var untriggerLogTimers sync.Map

var (
	smallBufPool = sync.Pool{New: func() any { b := make([]byte, 4096); return &b }}
	largeBufPool = sync.Pool{New: func() any { b := make([]byte, 65536); return &b }}
)
