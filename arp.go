//go:build linux

/*
File:    arp.go
Version: 1.21.0
Last Updated: 30-Nov-2026 13:21 CET
Description:
  Linux-only /proc/net/arp reader for lock-free IP->MAC resolution.

Changes:
  1.21.0 - [OPTIMIZE/DEDUP] Switched background ARP polling to shared
           `startTicker` (`globals.go`) and trimmed verbose commentary.
  1.20.1 - [CLEANUP] Removed redundant explicit `file.Close()` in `scanner.Err()`.
  1.20.0 - [SECURITY/FIX] Ignored incomplete ARP entries (`Flags: 0x0`).
  1.19.1 - [PERF] Minor FD lifecycle optimization in `pollARP` error path.
  1.19.0 - [PERF] Hoisted `zeroMAC` byte slice to package level.
  1.18.0 - [SECURITY/FIX] Bound periodic ARP polling loop to `shutdownCh`.
  1.17.0 - [PERF] Zero-allocation byte scanning in `pollARP`.
  1.16.0 - [SECURITY/FIX] Aborted `arpSnap.Store()` on `scanner.Err()`.
  1.15.0 - [LOGGING] Guarded ARP warnings with `logSystem`.
  1.14.0 - [RELIABILITY] Added `scanner.Err()` evaluation after scan loop.
*/

package main

import (
	"bufio"
	"bytes"
	"log"
	"net"
	"os"
	"sync/atomic"
	"time"
)

var arpSnap atomic.Pointer[map[string]string]

var (
	zeroMAC  = []byte("00:00:00:00:00:00")
	zeroFlag = []byte("0x0")
)

func init() {
	m := make(map[string]string, 64)
	arpSnap.Store(&m)
}

func InitARP() {
	pollARP()
	startTicker(30*time.Second, pollARP)
}

func LookupMAC(ipStr string) string {
	return (*arpSnap.Load())[ipStr]
}

func pollARP() {
	file, err := os.Open("/proc/net/arp")
	if err != nil {
		if logSystem {
			log.Printf("[ARP] Warning: cannot read /proc/net/arp: %v", err)
		}
		return
	}
	defer file.Close()

	fresh := make(map[string]string, 64)
	scanner := bufio.NewScanner(file)
	scanner.Scan() // Skip header

	for scanner.Scan() {
		fields := bytes.Fields(scanner.Bytes())
		if len(fields) < 4 || bytes.Equal(fields[2], zeroFlag) || bytes.Equal(fields[3], zeroMAC) {
			continue
		}
		if parsedMAC, err := net.ParseMAC(string(fields[3])); err == nil {
			fresh[string(fields[0])] = parsedMAC.String()
		}
	}

	if err := scanner.Err(); err != nil {
		if logSystem {
			log.Printf("[ARP] Warning: error reading /proc/net/arp stream: %v. Aborting map refresh natively.", err)
		}
		return
	}

	arpSnap.Store(&fresh)
}
