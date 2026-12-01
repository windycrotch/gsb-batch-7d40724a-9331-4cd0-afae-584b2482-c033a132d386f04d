/*
File:    parental_io.go
Version: 2.5.0
Last Updated: 01-Dec-2026 13:48 CET
Description:
  Snapshot persistence and daily snapshot pruning for the sdproxy parental subsystem.

Changes:
  2.5.0 - [OPTIMIZE/CLEANUP] Used `maps.Clone` in `saveSnapshot`, skipped writing
          empty budget snapshots, validated snapshot dates via `time.Parse` in
          `pruneOldSnapshots`, and wired `parentalNow()` in `today()`.
  2.4.0 - [OPTIMIZE/DEDUP] Switched `saveSnapshot` and `loadSnapshot` onto
          `saveJSONAtomic` and `loadJSONFile` (`helpers_io.go` 1.5.0).
  2.3.0 - [SECURITY/FIX] Scoped `loadSnapshot` strictly to active `gs.remaining`
          keys, hardened `snapshotPathForKey`, and added `pruneOldSnapshots()`.
  2.2.0 - [FIX] Enabled snapshot write failure warnings when `logSystem` or
          `logParental` is active.
  2.1.0 - [SECURITY/FIX] Aligned `today()` with `cfg.Parental.TimeOffsetHours`.
  2.0.0 - [TIER 2] `saveSnapshot` moved onto `atomicWrite`.
  1.5.0 - [SECURITY/RELIABILITY] Directory fsync on renames.
  1.4.0 - [SECURITY/FIX] Failed writes purge `.tmp` artifacts.
*/

package main

import (
	"crypto/sha256"
	"encoding/hex"
	"log"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"time"
)

type snapshotData struct {
	Remaining map[string]int64 `json:"remaining"`
}

func saveSnapshot(sk string, gs *groupState) {
	gs.mu.Lock()
	rem := maps.Clone(gs.remaining)
	gs.mu.Unlock()

	if len(rem) == 0 {
		return
	}
	if err := saveJSONAtomic(snapshotPathForKey(sk), snapshotData{Remaining: rem}); err != nil && (logParental || logSystem) {
		log.Printf("[PARENTAL] WARNING: Failed to write snapshot for %q: %v", sk, err)
	}
}

func loadSnapshot(sk string, gs *groupState) {
	if len(gs.remaining) == 0 {
		return
	}
	path := snapshotPathForKey(sk)
	var data snapshotData
	if err := loadJSONFile(path, &data); err != nil {
		return
	}

	for k, v := range data.Remaining {
		if cfgMax, active := gs.remaining[k]; active {
			gs.remaining[k] = min(max(v, 0), cfgMax)
		}
	}

	if logParental {
		log.Printf("[PARENTAL] [%s] Restored budget snapshot from %s", sk, path)
	}
}

func sanitizeSnapshotKey(sk string) string {
	var b strings.Builder
	b.Grow(len(sk))
	for i := 0; i < len(sk); i++ {
		c := sk[i]
		switch {
		case (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_':
			b.WriteByte(c)
		case c == ':':
			b.WriteByte('-')
		case c == '.':
			if i+1 < len(sk) && sk[i+1] == '.' {
				b.WriteByte('_')
			} else {
				b.WriteByte('.')
			}
		default:
			b.WriteByte('_')
		}
	}
	safe := strings.Trim(b.String(), ".")
	if safe == "" {
		safe = "default"
	}
	if len(safe) > 120 {
		h := sha256.Sum256([]byte(sk))
		safe = safe[:96] + "-" + hex.EncodeToString(h[:8])
	}
	return safe
}

func snapshotPathForKey(sk string) string {
	return filepath.Join(snapshotDir(), "parental-"+sanitizeSnapshotKey(sk)+"-"+today()+".json")
}

func pruneOldSnapshots() {
	dir := snapshotDir()
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	const suffixLen = len("-2006-01-02.json")
	keepSuffix := "-" + today() + ".json"

	for _, ent := range entries {
		if ent.IsDir() {
			continue
		}
		name := ent.Name()
		if len(name) < len("parental-x")+suffixLen ||
			!strings.HasPrefix(name, "parental-") ||
			!strings.HasSuffix(name, ".json") ||
			strings.HasSuffix(name, keepSuffix) {
			continue
		}
		cut := len(name) - suffixLen
		if name[cut] != '-' {
			continue
		}
		if _, err := time.Parse("2006-01-02", name[cut+1:len(name)-len(".json")]); err == nil {
			_ = os.Remove(filepath.Join(dir, name))
		}
	}
}

func snapshotDir() string {
	if cfg.Parental.SnapshotDir != "" {
		return cfg.Parental.SnapshotDir
	}
	return "/tmp/sdproxy"
}

func today() string {
	return parentalNow().Format("2006-01-02")
}
