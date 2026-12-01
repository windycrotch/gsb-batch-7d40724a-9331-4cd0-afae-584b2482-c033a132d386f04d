/*
File:    webui_state.go
Version: 2.4.0
Last Updated: 30-Nov-2026 15:06 CET
Description:
  Group override state management, expiration ticker, and ephemeral client
  block map for the sdproxy Web UI.

Changes:
  2.4.0 - [OPTIMIZE/DEDUP] Wired shared `startTicker` for `expireGroupOverrides`.
  2.3.0 - [OPTIMIZE/DEDUP] Switched `SaveGroupOverrides` onto `saveJSONAtomic`
          with `maps.Clone` and unified current/legacy map ingestion.
  2.2.0 - [CLEANUP] Guarded runtime group-override change and expiry log lines
          with `logWebUI && !logSimple`.
  2.1.0 - [SECURITY/FIX] Pruned unknown group keys in `LoadGroupOverrides`.
  2.0.0 - [TIER 2] `SaveGroupOverrides` moved onto `atomicWrite`.
  1.8.0 - [FEAT] Added `webuiClientBlocks` ephemeral `sync.Map`.
*/

package main

import (
	"encoding/json"
	"log"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

type OverrideState struct {
	Mode       string    `json:"mode"`
	ExpiresAt  time.Time `json:"expires_at,omitempty"`
	RevertMode string    `json:"revert_mode,omitempty"`
}

var (
	groupOverride        = make(map[string]OverrideState)
	groupOverrideMu      sync.RWMutex
	expirationTickerOnce sync.Once

	webuiClientBlocks sync.Map
)

func GetGroupOverride(name string) string {
	groupOverrideMu.RLock()
	v, ok := groupOverride[strings.ToLower(name)]
	groupOverrideMu.RUnlock()
	if !ok || v.Mode == "" {
		return "DEFAULT"
	}
	return v.Mode
}

func SetGroupOverride(name, mode string, durationMinutes int) string {
	name = strings.ToLower(name)
	if _, exists := cfg.Groups[name]; !exists {
		return "DEFAULT"
	}
	groupOverrideMu.Lock()
	v, ok := groupOverride[name]
	if !ok {
		v = OverrideState{Mode: "DEFAULT"}
	}

	switch {
	case mode == "CANCEL_TIMER":
		if !v.ExpiresAt.IsZero() {
			if logWebUI && !logSimple {
				log.Printf("[WEBUI] Timer canceled for group %q. Reverted to %s.", name, v.RevertMode)
			}
			v = OverrideState{Mode: v.RevertMode}
		}
	case durationMinutes > 0:
		revert := v.RevertMode
		if v.ExpiresAt.IsZero() {
			revert = v.Mode
			if revert == "" {
				revert = "DEFAULT"
			}
		}
		v = OverrideState{
			Mode:       mode,
			ExpiresAt:  time.Now().Add(time.Duration(durationMinutes) * time.Minute),
			RevertMode: revert,
		}
		if logWebUI && !logSimple {
			log.Printf("[WEBUI] Set temporary override for group %q: %s for %dm", name, mode, durationMinutes)
		}
	default:
		v = OverrideState{Mode: mode}
		if logWebUI && !logSimple {
			log.Printf("[WEBUI] Set permanent override for group %q: %s", name, mode)
		}
	}

	groupOverride[name] = v
	resultMode := v.Mode
	groupOverrideMu.Unlock()
	SaveGroupOverrides()
	// Parental overrides feed interception decisions; drop stale cached blocks.
	bumpPolicyEpoch()
	return resultMode
}

func expireGroupOverrides() {
	now := time.Now()
	changed := false

	groupOverrideMu.Lock()
	for k, v := range groupOverride {
		if !v.ExpiresAt.IsZero() && now.After(v.ExpiresAt) {
			if logWebUI && !logSimple {
				log.Printf("[WEBUI] Temporary override for group %q expired. Reverted to %s.", k, v.RevertMode)
			}
			groupOverride[k] = OverrideState{Mode: v.RevertMode}
			changed = true
		}
	}
	groupOverrideMu.Unlock()

	if changed {
		SaveGroupOverrides()
		// Reverted overrides change interception outcomes; invalidate blocks.
		bumpPolicyEpoch()
	}
}

func overridesPath() string {
	dir := snapshotDir()
	if dir == "" {
		return ""
	}
	return filepath.Join(dir, "parental-overrides.json")
}

func SaveGroupOverrides() {
	path := overridesPath()
	if path == "" {
		return
	}

	groupOverrideMu.RLock()
	snap := maps.Clone(groupOverride)
	groupOverrideMu.RUnlock()

	if err := saveJSONAtomic(path, snap); err != nil && (logWebUI || logSystem) {
		log.Printf("[WEBUI] WARNING: failed to persist group overrides: %v", err)
	}
}

func LoadGroupOverrides() {
	defer expirationTickerOnce.Do(func() {
		startTicker(time.Second, expireGroupOverrides)
	})

	path := overridesPath()
	if path == "" {
		return
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return
	}

	storeValid := func(src map[string]OverrideState, logFmt string) {
		loaded := 0
		groupOverrideMu.Lock()
		for k, v := range src {
			kLower := strings.ToLower(k)
			if _, exists := cfg.Groups[kLower]; exists {
				groupOverride[kLower] = v
				loaded++
			}
		}
		groupOverrideMu.Unlock()
		if logWebUI {
			log.Printf(logFmt, loaded)
		}
	}

	var newFmt map[string]OverrideState
	if err := json.Unmarshal(b, &newFmt); err == nil && len(newFmt) > 0 {
		storeValid(newFmt, "[WEBUI] Loaded %d group overrides")
		return
	}

	var oldFmt map[string]string
	if err := json.Unmarshal(b, &oldFmt); err == nil {
		converted := make(map[string]OverrideState, len(oldFmt))
		for k, v := range oldFmt {
			converted[k] = OverrideState{Mode: v}
		}
		storeValid(converted, "[WEBUI] Migrated %d group overrides from legacy format")
	}
}
