/*
File:    parental_parser.go
Version: 1.7.0
Last Updated: 01-Dec-2026 13:55 CET
Description:
  String and byte parsing for Parental Category domain lists (DOMAIN, HOSTS,
  and AdBlock `||domain^` formats).

Changes:
  1.7.0 - [FIX/PERF] Replaced per-line `[]string` slice allocations and
          duplicate `isIPOrCIDR` re-parses with callback-driven `emitCategoryLine`;
          fixed hex-prefixed IPv6 HOSTS lines (`fe80::1 host.example`) and
          rejected malformed multi-token non-HOSTS lines.
  1.6.0 - [OPTIMIZE/DEDUP] Unified IP/CIDR filtering onto `isIPOrCIDR` and
          `addrMatchesIPVersion`.
  1.5.0 - [CLEANUP] Moved `isSourceURL` to `parental_loader.go`.
  1.4.2 - [SECURITY/FIX] Preserved HOSTS-formatted domain entries regardless of
          dummy sinkhole IP family under restricted `ipVersionSupport`.
  1.4.1 - [BUG/FIX] Added `"os"` import.
  1.4.0 - [SECURITY/FIX] Used `ParsePrefixUnmapped`.
  1.3.0 - [SECURITY/FIX] Addressed IPv4-mapped IPv6 evasion.
  1.2.0 - [SECURITY/FIX] Raised scanner buffer ceiling to 2MB.
*/

package main

import (
	"bufio"
	"io"
	"net/netip"
	"os"
	"strings"
)

var serviceLabels = map[string]struct{}{
	"www": {}, "www2": {}, "www3": {}, "web": {},
	"cdn": {}, "static": {}, "assets": {}, "media": {}, "img": {}, "images": {},
	"api": {}, "app": {}, "apps": {},
	"mail": {}, "smtp": {}, "pop": {}, "pop3": {}, "imap": {}, "mx": {},
	"ftp": {}, "sftp": {},
	"vpn": {}, "proxy": {}, "gate": {},
	"ns": {}, "ns1": {}, "ns2": {}, "ns3": {}, "ns4": {},
	"download": {}, "downloads": {}, "update": {}, "updates": {},
	"secure": {}, "ssl": {},
	"dev": {}, "staging": {}, "stage": {}, "test": {}, "beta": {}, "alpha": {},
	"blog": {}, "shop": {}, "store": {}, "portal": {},
}

func stripServiceLabel(d string) (string, bool) {
	label, rest, ok := strings.Cut(d, ".")
	if !ok || rest == "" || isPublicSuffix(rest) {
		return "", false
	}
	if len(label) == 1 {
		return rest, true
	}
	_, found := serviceLabels[label]
	return rest, found
}

func isIPOrCIDR(s string) bool {
	if _, err := netip.ParseAddr(s); err == nil {
		return true
	}
	_, err := netip.ParsePrefix(s)
	return err == nil
}

func isPseudoHost(s string) bool {
	switch s {
	case "localhost", "local", "broadcasthost",
		"ip6-localhost", "ip6-loopback", "ip6-localnet",
		"ip6-mcastprefix", "ip6-allnodes", "ip6-allrouters",
		"ip6-allhosts", "0.0.0.0", "::", "127.0.0.1", "::1":
		return true
	}
	return false
}

func emitCategoryLine(line string, emit func(entry string, isAddr bool)) {
	line = strings.TrimSpace(line)
	if line == "" || line[0] == '#' || line[0] == '!' || strings.HasPrefix(line, "@@||") {
		return
	}

	if strings.HasPrefix(line, "||") {
		d, _, _ := strings.Cut(line[2:], "^")
		d = strings.TrimPrefix(d, "*.")
		if strings.ContainsAny(d, "/*? \t[]") {
			return
		}
		d = lowerTrimDot(d)
		if d != "" && !isPseudoHost(d) && !isIPOrCIDR(d) {
			emit(d, false)
		}
		return
	}

	cleanLine, _, _ := strings.Cut(line, "#")
	cleanLine = strings.TrimSpace(cleanLine)
	if cleanLine == "" {
		return
	}

	if strings.IndexAny(cleanLine, " \t") >= 0 {
		fields := strings.Fields(cleanLine)
		if len(fields) < 2 {
			return
		}
		if _, err := netip.ParseAddr(fields[0]); err != nil {
			return
		}
		for _, f := range fields[1:] {
			if strings.ContainsAny(f, "[]") {
				continue
			}
			f = lowerTrimDot(f)
			if f != "" && !isPseudoHost(f) && !isIPOrCIDR(f) {
				emit(f, false)
			}
		}
		return
	}

	if strings.ContainsAny(cleanLine, "[]") {
		return
	}
	d := lowerTrimDot(cleanLine)
	if d == "" || isPseudoHost(d) {
		return
	}

	if strings.IndexByte(d, ':') >= 0 || (d[0] >= '0' && d[0] <= '9') {
		if addr, err := netip.ParseAddr(d); err == nil {
			if addrMatchesIPVersion(addr) {
				if addr.Is4In6() {
					d = addr.Unmap().String()
				}
				emit(d, true)
			}
			return
		}
		if prefix, err := ParsePrefixUnmapped(d); err == nil {
			if addrMatchesIPVersion(prefix.Addr()) {
				emit(d, true)
			}
			return
		}
	}

	emit(d, false)
}

func parseSourceBody(r io.Reader) ([]string, int, error) {
	var lines []string
	eTLDs := 0
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64*1024), 2*1024*1024)

	for sc.Scan() {
		emitCategoryLine(sc.Text(), func(d string, isAddr bool) {
			if !isAddr && isPublicSuffix(d) {
				eTLDs++
			}
			lines = append(lines, d)
		})
	}
	return lines, eTLDs, sc.Err()
}

func parseLocalFile(path string) ([]string, int, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, 0, err
	}
	defer f.Close()
	return parseSourceBody(f)
}
