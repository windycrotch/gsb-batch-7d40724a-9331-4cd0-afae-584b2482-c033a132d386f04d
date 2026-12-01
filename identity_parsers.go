/*
File:    identity_parsers.go
Version: 1.7.0
Last Updated: 01-Dec-2026 14:02 CET
Description:
  Byte parsers for hosts, dnsmasq, ISC DHCP, Kea DHCP4 CSV, and odhcpd lease files.

Changes:
  1.7.0 - [OPTIMIZE/CLEANUP] Replaced heap byte-slice allocations (`[]byte("*")`,
          `[]byte("0")`, `[]byte("-")`, `bytes.SplitN` slice) with zero-alloc
          byte/cut comparisons across dnsmasq, ISC, Kea, and odhcpd parsers.
  1.6.0 - [OPTIMIZE/DEDUP] Extracted shared `parseLines` and `storeMAC` across
          all five parsers; moved `splitLine` here from `identity.go`.
  1.5.0 - [PERF] Periodic CPU yielding (`time.Sleep`) every 10,000 lines.
  1.4.1 - [BUG/FIX] Fixed imports after parser split.
  1.4.0 - [SECURITY/FIX] Enforced IPv4-mapped IPv6 unmapping parity.
*/

package main

import (
	"bytes"
	"net"
	"time"
)

func splitLine(data []byte) (line, rest []byte) {
	idx := bytes.IndexByte(data, '\n')
	if idx < 0 {
		return data, nil
	}
	line = data[:idx]
	if len(line) > 0 && line[len(line)-1] == '\r' {
		line = line[:len(line)-1]
	}
	return line, data[idx+1:]
}

func parseLines(data []byte, fn func(pf *parsedFile, line []byte)) *parsedFile {
	pf := newParsedFile()
	linesProcessed := 0

	for len(data) > 0 {
		line, rest := splitLine(data)
		data = rest

		line = bytes.TrimSpace(line)
		if len(line) == 0 {
			continue
		}
		fn(pf, line)

		if linesProcessed++; linesProcessed%10000 == 0 {
			time.Sleep(time.Millisecond)
		}
	}
	return pf
}

func storeMAC(pf *parsedFile, rawMAC, shortName string) {
	if shortName != "" && rawMAC != "" {
		if mac, err := net.ParseMAC(rawMAC); err == nil {
			pf.macToName[mac.String()] = shortName
		}
	}
}

func parseHostsBytes(data []byte) *parsedFile {
	return parseLines(data, func(pf *parsedFile, line []byte) {
		if line[0] == '#' {
			return
		}
		if ci := bytes.IndexByte(line, '#'); ci >= 0 {
			line = bytes.TrimSpace(line[:ci])
			if len(line) == 0 {
				return
			}
		}

		ipEnd := bytes.IndexAny(line, " \t")
		if ipEnd < 0 {
			return
		}
		ipStr := string(line[:ipEnd])
		line = bytes.TrimLeft(line[ipEnd:], " \t")

		for len(line) > 0 {
			nameEnd := bytes.IndexAny(line, " \t")
			var name []byte
			if nameEnd < 0 {
				name, line = line, nil
			} else {
				name = line[:nameEnd]
				line = bytes.TrimLeft(line[nameEnd:], " \t")
			}
			if len(name) == 0 {
				break
			}
			storeEntry(ipStr, string(name), pf)
		}
	})
}

func parseDnsmasqLeasesBytes(data []byte) *parsedFile {
	return parseLines(data, func(pf *parsedFile, line []byte) {
		fields := bytes.Fields(line)
		if len(fields) < 4 || len(fields[3]) == 0 || (len(fields[3]) == 1 && fields[3][0] == '*') {
			return
		}
		shortName := storeEntry(string(fields[2]), string(fields[3]), pf)
		storeMAC(pf, string(fields[1]), shortName)
	})
}

func parseIscLeasesBytes(data []byte) *parsedFile {
	var (
		inLease     bool
		leaseIP     string
		leaseMAC    string
		leaseName   string
		leaseActive bool
	)

	return parseLines(data, func(pf *parsedFile, line []byte) {
		if after, ok := bytes.CutPrefix(line, []byte("lease ")); ok {
			inLease, leaseMAC, leaseName, leaseActive = true, "", "", false
			leaseIP = string(bytes.TrimSpace(bytes.TrimSuffix(bytes.TrimSpace(after), []byte("{"))))
			return
		}
		if !inLease {
			return
		}
		if len(line) == 1 && line[0] == '}' {
			if leaseActive && leaseName != "" {
				storeMAC(pf, leaseMAC, storeEntry(leaseIP, leaseName, pf))
			}
			inLease = false
			return
		}
		if after, ok := bytes.CutPrefix(line, []byte("binding state ")); ok {
			state := bytes.TrimSpace(bytes.TrimSuffix(after, []byte(";")))
			leaseActive = string(state) == "active" || string(state) == "static"
			return
		}
		if after, ok := bytes.CutPrefix(line, []byte("hardware ethernet ")); ok {
			leaseMAC = string(bytes.TrimSpace(bytes.TrimSuffix(after, []byte(";"))))
			return
		}
		if after, ok := bytes.CutPrefix(line, []byte("client-hostname ")); ok {
			leaseName = string(bytes.TrimSpace(bytes.Trim(bytes.TrimSuffix(after, []byte(";")), `"`)))
		}
	})
}

func parseKeaLeasesBytes(data []byte) *parsedFile {
	firstLine := true
	return parseLines(data, func(pf *parsedFile, line []byte) {
		if firstLine {
			firstLine = false
			if bytes.HasPrefix(line, []byte("address,")) {
				return
			}
		}
		var cols [10][]byte
		rest := line
		for i := range cols {
			col, after, ok := bytes.Cut(rest, []byte(","))
			if !ok && i < 9 {
				return
			}
			cols[i] = col
			rest = after
		}
		stateBytes := bytes.TrimSpace(cols[9])
		nameBytes := bytes.TrimSpace(cols[8])
		if len(stateBytes) != 1 || stateBytes[0] != '0' || len(nameBytes) == 0 {
			return
		}
		shortName := storeEntry(string(bytes.TrimSpace(cols[0])), string(nameBytes), pf)
		storeMAC(pf, string(bytes.TrimSpace(cols[1])), shortName)
	})
}

func parseOdhcpdLeasesBytes(data []byte) *parsedFile {
	return parseLines(data, func(pf *parsedFile, line []byte) {
		if line[0] != '#' {
			return
		}
		fields := bytes.Fields(line[1:])
		if len(fields) < 6 || len(fields[3]) == 0 || (len(fields[3]) == 1 && fields[3][0] == '-') {
			return
		}

		hostname := string(fields[3])
		var shortName string
		for _, addrField := range fields[5:] {
			ipBytes, _, _ := bytes.Cut(addrField, []byte("/"))
			if sn := storeEntry(string(ipBytes), hostname, pf); sn != "" && shortName == "" {
				shortName = sn
			}
		}
		storeMAC(pf, string(fields[1]), shortName)
	})
}
