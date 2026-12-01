/*
File:    routes.go
Version: 2.1.0
Last Updated: 30-Nov-2026 13:30 CET
Description:
  Route-key classification, key normalization, MAC-glob matching, and unified
  client/parental route table storage and precedence matching for sdproxy.

Changes:
  2.1.0  - [OPTIMIZE/DEDUP] Replaced stub `splitValidRouteKeys` with active
           callback-driven validator shared by `init_routing.go` and `parental.go`.
  2.0.0  - [OPTIMIZE/DEDUP] Introduced `clientRouteTable`, `clientMatchQuery`,
           and unified client/parental route matching.
  1.10.0 - [FIX] Accepted 12-byte unseparated hex strings in `parseEDNS0MAC`.
  1.9.0  - [FEAT] Added `rkEDNSMAC`, `rkEDNSMACGlob`, `parseMACKey`, and `parseEDNS0MAC`.
  1.8.0  - [FIX] Added `rkInvalid` and address family check in `matchECSCIDR`.
  1.7.0  - [FEAT] Added `rkECSIP`, `rkECSCIDR`, `parseECSKey`, and `matchECSCIDR`.
  1.6.0  - [FIX] Case-insensitive `sni:`, `path:`, and `port:` prefix matching.
  1.5.0  - [FEAT] Added listener port (`port:`) route matching.
  1.4.0  - [FEAT] Added ISO 3166-1 alpha-2 Country Code (`CC:`) route matching.
  1.3.0  - [PERF] Zero-allocation fast-glob matching.
*/

package main

import (
	"net"
	"net/netip"
	"sort"
	"strconv"
	"strings"
)

const edns0OptMAC uint16 = 65001

type routeKeyType uint8

const (
	rkMAC routeKeyType = iota
	rkMACGlob
	rkEDNSMAC
	rkEDNSMACGlob
	rkIP
	rkCIDR
	rkECSIP
	rkECSCIDR
	rkASN
	rkCountry
	rkPath
	rkSNI
	rkPort
	rkClientName
	rkInvalid
)

func classifyRouteKey(key string) routeKeyType {
	lowerKey := strings.ToLower(key)
	switch {
	case strings.HasPrefix(lowerKey, "sni:"):
		if normSNIKey(key) == "" {
			return rkInvalid
		}
		return rkSNI
	case strings.HasPrefix(lowerKey, "path:"):
		if strings.TrimSpace(key[5:]) == "" {
			return rkInvalid
		}
		return rkPath
	case strings.HasPrefix(key, "/"):
		return rkPath
	case strings.HasPrefix(lowerKey, "port:"):
		if _, ok := parsePort(key); !ok {
			return rkInvalid
		}
		return rkPort
	case strings.HasPrefix(lowerKey, "mac:"):
		rest := strings.TrimSpace(key[4:])
		if mac, err := net.ParseMAC(rest); err == nil && len(mac) == 6 {
			return rkEDNSMAC
		}
		if isMACGlob(rest) {
			return rkEDNSMACGlob
		}
		return rkInvalid
	case strings.HasPrefix(lowerKey, "ecs:"):
		rest := strings.TrimSpace(key[4:])
		if _, err := netip.ParseAddr(rest); err == nil {
			return rkECSIP
		}
		if _, err := ParsePrefixUnmapped(rest); err == nil {
			return rkECSCIDR
		}
		return rkInvalid
	case strings.HasPrefix(strings.ToUpper(key), "AS") && isAllDigits(key[2:]):
		return rkASN
	case strings.HasPrefix(strings.ToUpper(key), "CC:") && len(key) == 5:
		return rkCountry
	}
	if mac, err := net.ParseMAC(key); err == nil && len(mac) == 6 {
		return rkMAC
	}
	if isMACGlob(key) {
		return rkMACGlob
	}
	if _, err := netip.ParseAddr(key); err == nil {
		return rkIP
	}
	if _, err := netip.ParsePrefix(key); err == nil {
		return rkCIDR
	}
	return rkClientName
}

func routeKindLabel(k routeKeyType) string {
	switch k {
	case rkMAC:
		return "MAC"
	case rkMACGlob:
		return "MAC Glob"
	case rkEDNSMAC:
		return "EDNS0 MAC"
	case rkEDNSMACGlob:
		return "EDNS0 MAC Glob"
	case rkIP:
		return "IP"
	case rkCIDR:
		return "CIDR"
	case rkECSIP:
		return "ECS IP"
	case rkECSCIDR:
		return "ECS CIDR"
	case rkASN:
		return "ASN"
	case rkCountry:
		return "Country"
	case rkSNI:
		return "SNI"
	case rkPath:
		return "Path"
	case rkPort:
		return "Port"
	default:
		return "Client Name"
	}
}

func parseMACKey(key string) string {
	if len(key) >= 4 && strings.EqualFold(key[:4], "mac:") {
		return strings.TrimSpace(key[4:])
	}
	return strings.TrimSpace(key)
}

func parseECSKey(key string) string {
	if len(key) >= 4 && strings.EqualFold(key[:4], "ecs:") {
		return strings.TrimSpace(key[4:])
	}
	return strings.TrimSpace(key)
}

func normSNIKey(key string) string {
	if len(key) >= 4 && strings.EqualFold(key[:4], "sni:") {
		key = key[4:]
	}
	return lowerTrimDot(strings.TrimSpace(strings.ToLower(key)))
}

func normPathKey(key string) string {
	p := strings.ToLower(strings.TrimSpace(key))
	if strings.HasPrefix(p, "path:") {
		p = strings.TrimSpace(p[5:])
	}
	if p != "" && p[0] != '/' {
		p = "/" + p
	}
	if len(p) > 1 {
		p = strings.TrimSuffix(p, "/")
	}
	return p
}

func normCountryKey(key string) string {
	if len(key) >= 3 && strings.EqualFold(key[:3], "cc:") {
		return strings.ToUpper(strings.TrimSpace(key[3:]))
	}
	return strings.ToUpper(strings.TrimSpace(key))
}

func staticDeviceID(key string) string {
	switch classifyRouteKey(key) {
	case rkMAC:
		if m, err := net.ParseMAC(key); err == nil {
			return m.String()
		}
	case rkEDNSMAC:
		if m, err := net.ParseMAC(parseMACKey(key)); err == nil {
			return "mac:" + m.String()
		}
	case rkIP:
		if ip, err := netip.ParseAddr(key); err == nil {
			return ip.Unmap().String()
		}
	case rkECSIP:
		if ip, err := netip.ParseAddr(parseECSKey(key)); err == nil {
			return "ecs:" + ip.Unmap().String()
		}
	}
	return ""
}

const hexDigits = "0123456789abcdef"

func parseEDNS0MAC(b []byte) string {
	if len(b) == 6 {
		if b[0]|b[1]|b[2]|b[3]|b[4]|b[5] == 0 {
			return ""
		}
		var buf [17]byte
		for i := 0; i < 6; i++ {
			if i > 0 {
				buf[i*3-1] = ':'
			}
			buf[i*3] = hexDigits[b[i]>>4]
			buf[i*3+1] = hexDigits[b[i]&0x0f]
		}
		return string(buf[:])
	}
	if len(b) >= 11 && len(b) <= 32 {
		s := strings.Trim(string(b), "\x00 \t\r\n")
		if len(s) == 12 {
			var buf [17]byte
			var nonZero byte
			for i := 0; i < 6; i++ {
				hi := parseHexNibble(s[i*2])
				lo := parseHexNibble(s[i*2+1])
				if hi > 15 || lo > 15 {
					return ""
				}
				nonZero |= (hi << 4) | lo
				if i > 0 {
					buf[i*3-1] = ':'
				}
				buf[i*3] = hexDigits[hi]
				buf[i*3+1] = hexDigits[lo]
			}
			if nonZero == 0 {
				return ""
			}
			return string(buf[:])
		}
		if mac, err := net.ParseMAC(s); err == nil && len(mac) == 6 {
			if mac[0]|mac[1]|mac[2]|mac[3]|mac[4]|mac[5] == 0 {
				return ""
			}
			return mac.String()
		}
	}
	return ""
}

func matchECSCIDR(rulePrefix, ecsPrefix netip.Prefix, ecsAddr netip.Addr) bool {
	if !ecsAddr.IsValid() || !rulePrefix.Contains(ecsAddr) {
		return false
	}
	if ecsPrefix.IsValid() && ecsPrefix.Addr().Is4() == rulePrefix.Addr().Is4() {
		return ecsPrefix.Bits() >= rulePrefix.Bits()
	}
	return true
}

func isAllDigits(s string) bool {
	if len(s) == 0 {
		return false
	}
	for _, c := range s {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

func isMACGlob(s string) bool {
	if !strings.ContainsAny(s, "?*") {
		return false
	}
	parts := strings.Split(strings.ToLower(s), ":")
	if len(parts) != 6 {
		return false
	}
	for _, p := range parts {
		if len(p) == 0 || len(p) > 2 {
			return false
		}
		for _, c := range p {
			if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || c == '?' || c == '*') {
				return false
			}
		}
	}
	return true
}

func normaliseMACGlob(s string) string       { return strings.ToLower(s) }
func matchMACGlob(pattern, mac string) bool { return matchGlob(pattern, mac) }

func parsePort(portStr string) (string, bool) {
	clean := portStr
	if len(clean) >= 5 && strings.EqualFold(clean[:5], "port:") {
		clean = clean[5:]
	}
	clean = strings.TrimSpace(clean)
	if clean == "" {
		return "", false
	}
	if p, err := strconv.ParseUint(clean, 10, 16); err == nil && p > 0 {
		return strconv.FormatUint(p, 10), true
	}
	return "", false
}

type clientRouteItem struct {
	route ParsedRoute
	sk    string
	group string
	force bool
}

type wildRouteItem struct {
	pattern string
	item    clientRouteItem
}

type cidrRouteItem struct {
	net  netip.Prefix
	item clientRouteItem
}

type compoundRouteItem struct {
	keys []string
	item clientRouteItem
}

type clientRouteTable struct {
	compound    []compoundRouteItem
	mac         map[string]clientRouteItem
	macWild     []wildRouteItem
	ednsMAC     map[string]clientRouteItem
	ednsMACWild []wildRouteItem
	ip          map[string]clientRouteItem
	cidr        []cidrRouteItem
	ecsIP       map[string]clientRouteItem
	ecsCIDR     []cidrRouteItem
	asn         map[string]clientRouteItem
	country     map[string]clientRouteItem
	name        map[string]clientRouteItem
	sni         map[string]clientRouteItem
	path        map[string]clientRouteItem
	port        map[string]clientRouteItem
}

type clientMatchQuery struct {
	clientMAC       string
	ednsMAC         string
	clientIP        string
	clientAddr      netip.Addr
	ecsAddr         netip.Addr
	ecsPrefix       netip.Prefix
	clientName      string
	clientNameLower string
	cleanSNI        string
	cleanPath       string
	portStr         string
}

func newClientMatchQuery(clientMAC, ednsMAC, clientIP string, clientAddr, ecsAddr netip.Addr, ecsPrefix netip.Prefix, clientName, clientNameLower, sniLower, pathLower, portStr string) clientMatchQuery {
	cleanPath := pathLower
	if len(cleanPath) > 1 {
		cleanPath = strings.TrimSuffix(cleanPath, "/")
	}
	return clientMatchQuery{
		clientMAC:       clientMAC,
		ednsMAC:         ednsMAC,
		clientIP:        clientIP,
		clientAddr:      clientAddr,
		ecsAddr:         ecsAddr,
		ecsPrefix:       ecsPrefix,
		clientName:      clientName,
		clientNameLower: clientNameLower,
		cleanSNI:        lowerTrimDot(sniLower),
		cleanPath:       cleanPath,
		portStr:         portStr,
	}
}

func fallbackParentalDeviceID(q clientMatchQuery) string {
	switch {
	case q.clientMAC != "":
		return q.clientMAC
	case q.ednsMAC != "":
		return "mac:" + q.ednsMAC
	case q.clientIP != "":
		return q.clientIP
	case q.ecsAddr.IsValid():
		return "ecs:" + q.ecsAddr.String()
	case q.clientName != "":
		return q.clientName
	case q.cleanSNI != "":
		return "sni:" + q.cleanSNI
	case q.cleanPath != "":
		return "path:" + q.cleanPath
	case q.portStr != "":
		return "port:" + q.portStr
	default:
		return ""
	}
}

func (t *clientRouteTable) reset() {
	*t = clientRouteTable{
		mac:     make(map[string]clientRouteItem),
		ednsMAC: make(map[string]clientRouteItem),
		ip:      make(map[string]clientRouteItem),
		ecsIP:   make(map[string]clientRouteItem),
		asn:     make(map[string]clientRouteItem),
		country: make(map[string]clientRouteItem),
		name:    make(map[string]clientRouteItem),
		sni:     make(map[string]clientRouteItem),
		path:    make(map[string]clientRouteItem),
		port:    make(map[string]clientRouteItem),
	}
}

func (t *clientRouteTable) addCompound(keys []string, item clientRouteItem) {
	t.compound = append(t.compound, compoundRouteItem{keys: keys, item: item})
}

func (t *clientRouteTable) addKey(key string, item clientRouteItem) (routeKeyType, string, bool) {
	kind := classifyRouteKey(key)
	switch kind {
	case rkMAC:
		if mac, err := net.ParseMAC(key); err == nil {
			c := mac.String()
			t.mac[c] = item
			return kind, c, true
		}
	case rkMACGlob:
		pat := normaliseMACGlob(key)
		t.macWild = append(t.macWild, wildRouteItem{pattern: pat, item: item})
		return kind, key, true
	case rkEDNSMAC:
		if mac, err := net.ParseMAC(parseMACKey(key)); err == nil {
			c := mac.String()
			t.ednsMAC[c] = item
			return kind, c, true
		}
	case rkEDNSMACGlob:
		pat := normaliseMACGlob(parseMACKey(key))
		t.ednsMACWild = append(t.ednsMACWild, wildRouteItem{pattern: pat, item: item})
		return kind, pat, true
	case rkIP:
		if ip, err := netip.ParseAddr(key); err == nil {
			c := ip.Unmap().String()
			t.ip[c] = item
			return kind, c, true
		}
	case rkCIDR:
		if prefix, err := ParsePrefixUnmapped(key); err == nil {
			m := prefix.Masked()
			t.cidr = append(t.cidr, cidrRouteItem{net: m, item: item})
			return kind, m.String(), true
		}
	case rkECSIP:
		if ip, err := netip.ParseAddr(parseECSKey(key)); err == nil {
			c := ip.Unmap().String()
			t.ecsIP[c] = item
			return kind, c, true
		}
	case rkECSCIDR:
		if prefix, err := ParsePrefixUnmapped(parseECSKey(key)); err == nil {
			m := prefix.Masked()
			t.ecsCIDR = append(t.ecsCIDR, cidrRouteItem{net: m, item: item})
			return kind, m.String(), true
		}
	case rkASN:
		asn := strings.ToUpper(key)
		t.asn[asn] = item
		return kind, asn, true
	case rkCountry:
		cc := normCountryKey(key)
		t.country[cc] = item
		return kind, cc, true
	case rkSNI:
		sni := normSNIKey(key)
		t.sni[sni] = item
		return kind, sni, true
	case rkPath:
		p := normPathKey(key)
		t.path[p] = item
		return kind, p, true
	case rkPort:
		if p, ok := parsePort(key); ok {
			t.port[p] = item
			return kind, p, true
		}
	case rkClientName:
		t.name[strings.ToLower(key)] = item
		return kind, key, true
	}
	return rkInvalid, "", false
}

func (t *clientRouteTable) finalize() {
	if len(t.cidr) > 0 {
		sort.SliceStable(t.cidr, func(i, j int) bool {
			return t.cidr[i].net.Bits() > t.cidr[j].net.Bits()
		})
	}
	if len(t.ecsCIDR) > 0 {
		sort.SliceStable(t.ecsCIDR, func(i, j int) bool {
			return t.ecsCIDR[i].net.Bits() > t.ecsCIDR[j].net.Bits()
		})
	}
}

func (t *clientRouteTable) collectUpstreams(add func(string)) {
	for _, m := range []map[string]clientRouteItem{
		t.mac, t.ednsMAC, t.ip, t.ecsIP, t.asn, t.country, t.name, t.sni, t.path, t.port,
	} {
		for _, it := range m {
			add(it.route.Upstream)
		}
	}
	for _, w := range t.macWild {
		add(w.item.route.Upstream)
	}
	for _, w := range t.ednsMACWild {
		add(w.item.route.Upstream)
	}
	for _, c := range t.cidr {
		add(c.item.route.Upstream)
	}
	for _, c := range t.ecsCIDR {
		add(c.item.route.Upstream)
	}
	for _, cm := range t.compound {
		add(cm.item.route.Upstream)
	}
}

func matchSingleRouteKey(rawKey string, q *clientMatchQuery, getASN func() (string, string)) (bool, string, string) {
	switch classifyRouteKey(rawKey) {
	case rkMAC:
		if q.clientMAC != "" && strings.EqualFold(q.clientMAC, rawKey) {
			return true, "MAC", q.clientMAC
		}
	case rkMACGlob:
		if q.clientMAC != "" && matchMACGlob(normaliseMACGlob(rawKey), q.clientMAC) {
			return true, "MAC-GLOB", q.clientMAC
		}
	case rkEDNSMAC:
		if q.ednsMAC != "" && strings.EqualFold(q.ednsMAC, parseMACKey(rawKey)) {
			return true, "EDNS-MAC", "mac:" + q.ednsMAC
		}
	case rkEDNSMACGlob:
		if q.ednsMAC != "" && matchMACGlob(normaliseMACGlob(parseMACKey(rawKey)), q.ednsMAC) {
			return true, "EDNS-MAC-GLOB", "mac:" + q.ednsMAC
		}
	case rkIP:
		if q.clientAddr.IsValid() {
			if ip, err := netip.ParseAddr(rawKey); err == nil && ip.Unmap() == q.clientAddr {
				return true, "IP", q.clientIP
			}
		}
	case rkCIDR:
		if q.clientAddr.IsValid() {
			if prefix, err := ParsePrefixUnmapped(rawKey); err == nil && prefix.Contains(q.clientAddr) {
				return true, "CIDR", q.clientIP
			}
		}
	case rkECSIP:
		if q.ecsAddr.IsValid() {
			if ip, err := netip.ParseAddr(parseECSKey(rawKey)); err == nil && ip.Unmap() == q.ecsAddr {
				return true, "ECS-IP", "ecs:" + q.ecsAddr.String()
			}
		}
	case rkECSCIDR:
		if q.ecsAddr.IsValid() {
			if prefix, err := ParsePrefixUnmapped(parseECSKey(rawKey)); err == nil && matchECSCIDR(prefix.Masked(), q.ecsPrefix, q.ecsAddr) {
				return true, "ECS-CIDR", "ecs:" + q.ecsAddr.String()
			}
		}
	case rkASN:
		if asn, _ := getASN(); asn != "" && strings.EqualFold(asn, rawKey) {
			return true, "ASN", q.clientIP
		}
	case rkCountry:
		if _, cc := getASN(); cc != "" && strings.EqualFold(cc, normCountryKey(rawKey)) {
			return true, "COUNTRY", q.clientIP
		}
	case rkClientName:
		if q.clientNameLower != "" && q.clientNameLower == strings.ToLower(rawKey) {
			return true, "CLIENT-NAME", q.clientName
		}
	case rkSNI:
		if q.cleanSNI != "" && q.cleanSNI == normSNIKey(rawKey) {
			return true, "SNI", "sni:" + q.cleanSNI
		}
	case rkPath:
		if q.cleanPath != "" && q.cleanPath == normPathKey(rawKey) {
			return true, "PATH", "path:" + q.cleanPath
		}
	case rkPort:
		if q.portStr != "" {
			if p, ok := parsePort(rawKey); ok && p == q.portStr {
				return true, "PORT", "port:" + q.portStr
			}
		}
	}
	return false, "", ""
}

func (t *clientRouteTable) match(q clientMatchQuery) (clientRouteItem, string, string, bool) {
	var (
		normalItem    clientRouteItem
		normalOrigin  string
		normalDev     string
		normalMatched bool
		asnCached     bool
		asnVal, ccVal string
	)

	getASN := func() (string, string) {
		if !asnCached {
			asnCached = true
			if q.clientAddr.IsValid() {
				asnVal, _, ccVal = LookupASNDetails(q.clientAddr)
			}
		}
		return asnVal, ccVal
	}

	consider := func(it clientRouteItem, orig, dev string) bool {
		if it.force {
			normalItem, normalOrigin, normalDev, normalMatched = it, orig, dev, true
			return true
		}
		if !normalMatched {
			normalItem, normalOrigin, normalDev, normalMatched = it, orig, dev, true
		}
		return false
	}

	for _, cm := range t.compound {
		var origBuf [8]string
		origins := origBuf[:0]
		var compDev string
		allOK := true
		for _, rawKey := range cm.keys {
			ok, orig, dev := matchSingleRouteKey(rawKey, &q, getASN)
			if !ok {
				allOK = false
				break
			}
			origins = append(origins, orig)
			if compDev == "" {
				compDev = dev
			}
		}
		if allOK && consider(cm.item, strings.Join(origins, "+"), compDev) {
			return normalItem, normalOrigin, normalDev, true
		}
	}

	if len(t.mac) > 0 && q.clientMAC != "" {
		if it, ok := t.mac[q.clientMAC]; ok && consider(it, "MAC", q.clientMAC) {
			return normalItem, normalOrigin, normalDev, true
		}
	}
	if len(t.macWild) > 0 && q.clientMAC != "" {
		for _, w := range t.macWild {
			if matchMACGlob(w.pattern, q.clientMAC) && consider(w.item, "MAC-GLOB", q.clientMAC) {
				return normalItem, normalOrigin, normalDev, true
			}
		}
	}
	if len(t.ednsMAC) > 0 && q.ednsMAC != "" {
		if it, ok := t.ednsMAC[q.ednsMAC]; ok && consider(it, "EDNS-MAC", "mac:"+q.ednsMAC) {
			return normalItem, normalOrigin, normalDev, true
		}
	}
	if len(t.ednsMACWild) > 0 && q.ednsMAC != "" {
		for _, w := range t.ednsMACWild {
			if matchMACGlob(w.pattern, q.ednsMAC) && consider(w.item, "EDNS-MAC-GLOB", "mac:"+q.ednsMAC) {
				return normalItem, normalOrigin, normalDev, true
			}
		}
	}
	if len(t.ip) > 0 && q.clientIP != "" {
		if it, ok := t.ip[q.clientIP]; ok && consider(it, "IP", q.clientIP) {
			return normalItem, normalOrigin, normalDev, true
		}
	}
	if len(t.cidr) > 0 && q.clientAddr.IsValid() {
		for _, cr := range t.cidr {
			if cr.net.Contains(q.clientAddr) && consider(cr.item, "CIDR", q.clientIP) {
				return normalItem, normalOrigin, normalDev, true
			}
		}
	}
	if len(t.ecsIP) > 0 && q.ecsAddr.IsValid() {
		ecsStr := q.ecsAddr.String()
		if it, ok := t.ecsIP[ecsStr]; ok && consider(it, "ECS-IP", "ecs:"+ecsStr) {
			return normalItem, normalOrigin, normalDev, true
		}
	}
	if len(t.ecsCIDR) > 0 && q.ecsAddr.IsValid() {
		var ecsStr string
		for _, cr := range t.ecsCIDR {
			if matchECSCIDR(cr.net, q.ecsPrefix, q.ecsAddr) {
				if ecsStr == "" {
					ecsStr = "ecs:" + q.ecsAddr.String()
				}
				if consider(cr.item, "ECS-CIDR", ecsStr) {
					return normalItem, normalOrigin, normalDev, true
				}
			}
		}
	}
	if (len(t.asn) > 0 || len(t.country) > 0) && q.clientAddr.IsValid() {
		asn, cc := getASN()
		if len(t.asn) > 0 && asn != "" {
			if it, ok := t.asn[asn]; ok && consider(it, "ASN", q.clientIP) {
				return normalItem, normalOrigin, normalDev, true
			}
		}
		if len(t.country) > 0 && cc != "" {
			if it, ok := t.country[strings.ToUpper(cc)]; ok && consider(it, "COUNTRY", q.clientIP) {
				return normalItem, normalOrigin, normalDev, true
			}
		}
	}
	if len(t.name) > 0 && q.clientNameLower != "" {
		if it, ok := t.name[q.clientNameLower]; ok && consider(it, "CLIENT-NAME", q.clientName) {
			return normalItem, normalOrigin, normalDev, true
		}
	}
	if len(t.sni) > 0 && q.cleanSNI != "" {
		if it, ok := t.sni[q.cleanSNI]; ok && consider(it, "SNI", "sni:"+q.cleanSNI) {
			return normalItem, normalOrigin, normalDev, true
		}
	}
	if len(t.path) > 0 && q.cleanPath != "" {
		if it, ok := t.path[q.cleanPath]; ok && consider(it, "PATH", "path:"+q.cleanPath) {
			return normalItem, normalOrigin, normalDev, true
		}
	}
	if len(t.port) > 0 && q.portStr != "" {
		if it, ok := t.port[q.portStr]; ok && consider(it, "PORT", "port:"+q.portStr) {
			return normalItem, normalOrigin, normalDev, true
		}
	}

	return normalItem, normalOrigin, normalDev, normalMatched
}

func splitValidRouteKeys(rawKey string, forceAnd bool, onInvalid func(string)) ([]string, bool) {
	var valid []string
	for _, key := range strings.Split(rawKey, ",") {
		key = strings.TrimSpace(key)
		if key == "" {
			continue
		}
		if classifyRouteKey(key) == rkInvalid {
			if onInvalid != nil {
				onInvalid(key)
			}
			if forceAnd {
				return nil, false
			}
			continue
		}
		valid = append(valid, key)
	}
	return valid, len(valid) > 0
}
