/*
File:    identity.go
Version: 2.18.0
Last Updated: 01-Dec-2026 14:02 CET
Description:
  Local client identity resolution from hosts files, DHCP leases, and IPinfo ASN databases.

Changes:
  2.18.0 - [FIX/MEM] Removed retained `parsedFile.seen` map (saving one string +
           map entry per hosts/lease line in `fileCache`), skipped `arpaToNames`
           PTR registration for unspecified sinkhole IPs (`0.0.0.0` / `::`), and
           stripped trailing dots from hostnames so FQDN lease/hosts entries
           match `LookupIPsByNameLower`.
  2.17.0 - [OPTIMIZE/DEDUP] Wired `startTicker` for periodic identity polling,
           merged duplicate startup summary logs in `InitIdentity`, and moved
           `splitLine` into `identity_parsers.go`.
  2.16.0 - [OPTIMIZE/DEDUP] Extracted `addrMatchesIPVersion`, deduplicated
           `mergePartial` via `slices.Contains`, and simplified `filterNullIPs`.
  2.15.0 - [FIX] Canonicalized parsed IP strings in `storeEntry` and tracked
           `fileSize` alongside `cachedAt` mtime in `parsedFile`.
  2.14.0 - [FIX] Enabled startup messages and file warnings when `logSystem` or
           `logIdentity` is active.
  2.13.0 - [SECURITY/FIX] Bounded periodic `pollIdentity` loop to `shutdownCh`.
  2.12.0 - [REFACTOR] Consolidated file parsing loops in `pollIdentity`.
  2.11.0 - [LOGGING] Controlled rebuild logs via `logIdentity`.
  2.10.0 - [SECURITY/FIX] Triggered identity map rebuild when source files are deleted.
*/

package main

import (
	"log"
	"net/netip"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/miekg/dns"
)

const (
	kindHosts   = "hosts"
	kindDnsmasq = "dnsmasq"
	kindIsc     = "isc"
	kindKea     = "kea"
	kindOdhcpd  = "odhcpd"
)

type identitySnapshot struct {
	ipToName    map[string]string
	macToName   map[string]string
	nameToIPs   map[string][]netip.Addr
	arpaToNames map[string][]string
}

var identSnap atomic.Pointer[identitySnapshot]

func init() {
	identSnap.Store(&identitySnapshot{
		ipToName:    make(map[string]string),
		macToName:   make(map[string]string),
		nameToIPs:   make(map[string][]netip.Addr),
		arpaToNames: make(map[string][]string),
	})
}

type parsedFile struct {
	cachedAt    time.Time
	fileSize    int64
	ipToName    map[string]string
	macToName   map[string]string
	nameToIPs   map[string][]netip.Addr
	arpaToNames map[string][]string
}

var fileCache = make(map[string]*parsedFile)

func addrMatchesIPVersion(addr netip.Addr) bool {
	addr = addr.Unmap()
	switch ipVersionSupport {
	case "ipv4":
		return addr.Is4()
	case "ipv6":
		return addr.Is6()
	default:
		return addr.IsValid()
	}
}

func InitIdentity() {
	InitASN()

	totalLeases := len(cfg.Identity.DnsmasqLeases) + len(cfg.Identity.IscLeases) +
		len(cfg.Identity.KeaLeases) + len(cfg.Identity.OdhcpdLeases)
	if len(cfg.Identity.HostsFiles) == 0 && totalLeases == 0 {
		if logIdentity || logSystem {
			log.Println("[IDENTITY] No local lease/hosts files configured — local identity resolution disabled.")
		}
		return
	}

	pollInterval := cfg.Identity.PollInterval
	var interval time.Duration
	modeDesc := "loading ONCE at startup (poll_interval: 0)"
	if pollInterval != 0 {
		if pollInterval < 0 {
			pollInterval = 30
		} else {
			pollInterval = max(pollInterval, 5)
		}
		interval = time.Duration(pollInterval) * time.Second
		modeDesc = "poll interval: " + interval.String()
	}

	if logIdentity || logSystem {
		log.Printf("[IDENTITY] Initialising: %d hosts file(s), %d lease file(s) (dnsmasq:%d isc:%d kea:%d odhcpd:%d), %s",
			len(cfg.Identity.HostsFiles), totalLeases,
			len(cfg.Identity.DnsmasqLeases), len(cfg.Identity.IscLeases),
			len(cfg.Identity.KeaLeases), len(cfg.Identity.OdhcpdLeases), modeDesc)
	}

	pollIdentity()
	startTicker(interval, pollIdentity)
}

func LookupNameByMACOrIP(mac, ip string) string {
	snap := identSnap.Load()
	if mac != "" {
		if name := snap.macToName[mac]; name != "" {
			return name
		}
	}
	return snap.ipToName[ip]
}

func LookupIPsByNameLower(name string) ([]netip.Addr, string) {
	snap := identSnap.Load()
	if addrs := snap.nameToIPs[name]; len(addrs) > 0 {
		return addrs, name
	}
	for search := name; ; {
		idx := strings.IndexByte(search, '.')
		if idx < 0 {
			return nil, ""
		}
		search = search[idx+1:]
		if addrs := snap.nameToIPs[search]; slices.ContainsFunc(addrs, netip.Addr.IsUnspecified) {
			return addrs, search
		}
	}
}

func LookupNamesByARPA(arpa string) []string {
	return identSnap.Load().arpaToNames[arpa]
}

func pollIdentity() {
	hint := len(identSnap.Load().ipToName) + 8
	freshIP := make(map[string]string, hint)
	freshMAC := make(map[string]string, hint)
	freshName := make(map[string][]netip.Addr, hint)
	freshARPA := make(map[string][]string, hint)

	anyChanged := false
	activePaths := make(map[string]bool)

	for _, src := range []struct {
		paths []string
		kind  string
	}{
		{cfg.Identity.HostsFiles, kindHosts},
		{cfg.Identity.DnsmasqLeases, kindDnsmasq},
		{cfg.Identity.IscLeases, kindIsc},
		{cfg.Identity.KeaLeases, kindKea},
		{cfg.Identity.OdhcpdLeases, kindOdhcpd},
	} {
		for _, path := range src.paths {
			activePaths[path] = true
			pf, changed := getOrParse(path, src.kind)
			anyChanged = anyChanged || changed
			if pf != nil {
				mergePartial(pf, freshIP, freshMAC, freshName, freshARPA)
			}
		}
	}

	for path := range fileCache {
		if !activePaths[path] {
			delete(fileCache, path)
			anyChanged = true
			if logIdentity {
				log.Printf("[IDENTITY] Garbage collected removed file source: %s", path)
			}
		}
	}
	if !anyChanged {
		return
	}

	if cleanedNames := filterNullIPs(freshName); len(cleanedNames) > 0 && logIdentity {
		log.Printf("[IDENTITY] Cleaned %d hostnames: removed NULL-IPs (0.0.0.0 or ::) because valid alternate IPs were present: %s",
			len(cleanedNames), strings.Join(cleanedNames, ", "))
	}

	identSnap.Store(&identitySnapshot{
		ipToName:    freshIP,
		macToName:   freshMAC,
		nameToIPs:   freshName,
		arpaToNames: freshARPA,
	})

	if logIdentity {
		log.Printf("[IDENTITY] Maps rebuilt: %d IPs, %d MACs, %d hostnames, %d PTR records",
			len(freshIP), len(freshMAC), len(freshName), len(freshARPA))
	}
}

func getOrParse(path, kind string) (*parsedFile, bool) {
	info, err := os.Stat(path)
	if err != nil {
		if _, exists := fileCache[path]; exists {
			delete(fileCache, path)
			if logIdentity || logSystem {
				log.Printf("[IDENTITY] WARNING: File %s was removed. Clearing from memory to purge stale records.", path)
			}
			return nil, true
		}
		if logIdentity || logSystem {
			log.Printf("[IDENTITY] WARNING: Cannot stat %s: %v — skipping", path, err)
		}
		return nil, false
	}

	mtime, fsize := info.ModTime(), info.Size()
	if cached, ok := fileCache[path]; ok && cached.cachedAt.Equal(mtime) && cached.fileSize == fsize {
		return cached, false
	}

	if logIdentity {
		log.Printf("[IDENTITY] Loading/Parsing modified %s file: %s", kind, path)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		if logIdentity || logSystem {
			log.Printf("[IDENTITY] WARNING: Cannot read %s: %v — skipping", path, err)
		}
		return nil, false
	}

	var pf *parsedFile
	switch kind {
	case kindDnsmasq:
		pf = parseDnsmasqLeasesBytes(data)
	case kindIsc:
		pf = parseIscLeasesBytes(data)
	case kindKea:
		pf = parseKeaLeasesBytes(data)
	case kindOdhcpd:
		pf = parseOdhcpdLeasesBytes(data)
	default:
		pf = parseHostsBytes(data)
	}
	pf.cachedAt, pf.fileSize = mtime, fsize
	fileCache[path] = pf

	if logIdentity {
		log.Printf("[IDENTITY] Parsed %s file %s: %d IPs, %d MACs, %d hostnames",
			kind, path, len(pf.ipToName), len(pf.macToName), len(pf.nameToIPs))
	}
	return pf, true
}

func mergePartial(pf *parsedFile, freshIP, freshMAC map[string]string, freshName map[string][]netip.Addr, freshARPA map[string][]string) {
	for k, v := range pf.ipToName {
		freshIP[k] = v
	}
	for k, v := range pf.macToName {
		freshMAC[k] = v
	}
	for k, v := range pf.nameToIPs {
		if existing, ok := freshName[k]; ok {
			for _, addr := range v {
				if !slices.Contains(existing, addr) {
					existing = append(existing, addr)
				}
			}
			freshName[k] = existing
		} else {
			freshName[k] = slices.Clone(v)
		}
	}
	for k, v := range pf.arpaToNames {
		if existing, ok := freshARPA[k]; ok {
			for _, name := range v {
				if !slices.Contains(existing, name) {
					existing = append(existing, name)
				}
			}
			freshARPA[k] = existing
		} else {
			freshARPA[k] = slices.Clone(v)
		}
	}
}

func newParsedFile() *parsedFile {
	return &parsedFile{
		ipToName:    make(map[string]string),
		macToName:   make(map[string]string),
		nameToIPs:   make(map[string][]netip.Addr),
		arpaToNames: make(map[string][]string),
	}
}

func storeEntry(ip, rawName string, pf *parsedFile) string {
	cleanName := strings.TrimSuffix(rawName, ".")
	if cleanName == "" {
		return ""
	}
	parsedAddr, err := netip.ParseAddr(ip)
	if err != nil {
		return ""
	}
	parsedAddr = parsedAddr.Unmap().WithZone("")
	if !addrMatchesIPVersion(parsedAddr) {
		return ""
	}

	shortName, _, _ := strings.Cut(cleanName, ".")
	if shortName == "" {
		shortName = cleanName
	}

	fullKey := strings.ToLower(cleanName)
	isUnspec := parsedAddr.IsUnspecified()
	var canonIP string

	if !slices.Contains(pf.nameToIPs[fullKey], parsedAddr) {
		pf.nameToIPs[fullKey] = append(pf.nameToIPs[fullKey], parsedAddr)
		if !isUnspec {
			canonIP = parsedAddr.String()
			if arpa, err := dns.ReverseAddr(canonIP); err == nil {
				key := arpa[:len(arpa)-1]
				pf.arpaToNames[key] = append(pf.arpaToNames[key], cleanName)
			}
		}
	}

	if !isUnspec && !parsedAddr.IsLoopback() {
		if canonIP == "" {
			canonIP = parsedAddr.String()
		}
		pf.ipToName[canonIP] = shortName
	}
	return shortName
}

func filterNullIPs(nameToIPs map[string][]netip.Addr) []string {
	var cleaned []string
	for name, addrs := range nameToIPs {
		if len(addrs) <= 1 {
			continue
		}
		hasNull, hasValid := false, false
		for _, a := range addrs {
			if a.IsUnspecified() {
				hasNull = true
			} else {
				hasValid = true
			}
		}
		if !hasNull || !hasValid {
			continue
		}

		filtered := make([]netip.Addr, 0, len(addrs)-1)
		for _, a := range addrs {
			if !a.IsUnspecified() {
				filtered = append(filtered, a)
			}
		}
		nameToIPs[name] = filtered
		cleaned = append(cleaned, name)
	}
	return cleaned
}
