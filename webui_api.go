/*
File:    webui_api.go
Version: 1.22.0
Last Updated: 30-Nov-2026 12:58 CET

Description:
  JSON API endpoints for the sdproxy web UI.

Changes:
  1.22.0 - [OPTIMIZE/DEDUP] Extracted `requireAuthedPost`, `writeAuthedJSON`,
           and `applyWebUIClientBlock`, wired `WebUILogStreamer.Subscribe` and
           shared SSE frame writing into `handleApiLogs`, and simplified
           `isLocalClientIP` via `inPrefixes`.
  1.21.0 - [FIX] Checked `webuiClientBlocks.Load(id)` before evicting at capacity.
  1.20.0 - [CRITICAL/FIX] Enforced per-write deadlines on SSE `/api/logs` writes.
  1.19.0 - [CLEANUP] Guarded routine client block notices with `logWebUI && !logSimple`.
  1.18.0 - [SECURITY/FIX] Validated group existence in `handleApiSet`.
  1.17.0 - [FEAT/FIX] Included MACs from `statClientSeen` in `getKnownClients`.
  1.16.0 - [SECURITY/FIX] Validated rule actions and domains in `handleApiRulesSet`.
  1.15.0 - [SECURITY/FIX] Thread-safe `webuiClientBlocks` `sync.Map`.
*/

package main

import (
	"encoding/json"
	"fmt"
	"log"
	"maps"
	"net"
	"net/http"
	"net/netip"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

func sendAPIError(w http.ResponseWriter, errStr string) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": errStr})
}

func sendAPISuccess(w http.ResponseWriter, extra map[string]any) {
	w.Header().Set("Content-Type", "application/json")
	res := map[string]any{"ok": true}
	maps.Copy(res, extra)
	_ = json.NewEncoder(w).Encode(res)
}

func requireAuthedPost(w http.ResponseWriter, r *http.Request, maxBytes int64) bool {
	if !isAuthed(r) {
		sendAPIError(w, "unauthorized")
		return false
	}
	if r.Method != http.MethodPost {
		sendAPIError(w, "method not allowed")
		return false
	}
	if maxBytes > 0 {
		r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	}
	return true
}

func writeAuthedJSON(w http.ResponseWriter, r *http.Request, payload any) {
	if !isAuthed(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(payload)
}

func handleApiSet(w http.ResponseWriter, r *http.Request) {
	if !requireAuthedPost(w, r, 32*1024) {
		return
	}
	if err := r.ParseForm(); err != nil {
		sendAPIError(w, "invalid form")
		return
	}

	group := strings.ToLower(strings.TrimSpace(r.FormValue("group")))
	mode := strings.ToUpper(strings.TrimSpace(r.FormValue("mode")))
	dur, _ := strconv.Atoi(r.FormValue("duration"))

	if group == "" {
		sendAPIError(w, "missing group")
		return
	}
	if _, exists := cfg.Groups[group]; !exists {
		sendAPIError(w, "unknown group")
		return
	}
	if !isValidOverrideMode(mode) {
		sendAPIError(w, "invalid mode")
		return
	}

	resultingMode := SetGroupOverride(group, mode, dur)
	sendAPISuccess(w, map[string]any{"group": group, "mode": resultingMode, "duration": dur})
}

func handleApiStats(w http.ResponseWriter, r *http.Request) {
	writeAuthedJSON(w, r, GetStats())
}

func handleApiReset(w http.ResponseWriter, r *http.Request) {
	if !requireAuthedPost(w, r, 0) {
		return
	}
	ResetStats()
	WebUILogStreamer.Clear()
	SaveLogs()
	sendAPISuccess(w, nil)
}

func handleApiLogs(w http.ResponseWriter, r *http.Request) {
	if !isAuthed(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	limit := 500
	if parsed, err := strconv.Atoi(r.URL.Query().Get("limit")); err == nil {
		limit = parsed
	}
	limit = min(max(limit, 10), logRingSize)

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "Streaming unsupported", http.StatusInternalServerError)
		return
	}

	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("Connection", "keep-alive")

	rc := http.NewResponseController(w)
	ch, history, unsub := WebUILogStreamer.Subscribe(limit)
	defer unsub()

	writeSSE := func(line string) bool {
		for _, part := range strings.Split(line, "\n") {
			if _, err := fmt.Fprintf(w, "data: %s\n", part); err != nil {
				return false
			}
		}
		_, err := fmt.Fprint(w, "\n")
		return err == nil
	}

	_ = rc.SetWriteDeadline(time.Now().Add(15 * time.Second))
	for _, line := range history {
		if !writeSSE(line) {
			return
		}
	}
	flusher.Flush()

	ctx := r.Context()
	for {
		select {
		case <-ctx.Done():
			return
		case <-shutdownCh:
			return
		case line := <-ch:
			_ = rc.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if !writeSSE(line) {
				return
			}
			flusher.Flush()
		}
	}
}

type RulesResponse struct {
	Rules  []CustomRule `json:"rules"`
	Groups []string     `json:"groups"`
}

func handleApiRulesGet(w http.ResponseWriter, r *http.Request) {
	if !isAuthed(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	groups := append([]string{"global"}, slices.Sorted(maps.Keys(cfg.Groups))...)
	writeAuthedJSON(w, r, RulesResponse{Rules: GetRules(), Groups: groups})
}

func handleApiRulesSet(w http.ResponseWriter, r *http.Request) {
	if !requireAuthedPost(w, r, 1*1024*1024) {
		return
	}

	var newRules []CustomRule
	if err := json.NewDecoder(r.Body).Decode(&newRules); err != nil {
		sendAPIError(w, "invalid payload")
		return
	}

	sanitized := make([]CustomRule, 0, len(newRules))
	for _, rule := range newRules {
		dom := normalizeDomain(rule.Domain)
		if dom == "" {
			continue
		}
		act := strings.ToUpper(strings.TrimSpace(rule.Action))
		if act != "ALLOW" && act != "BLOCK" {
			sendAPIError(w, "invalid rule action: "+rule.Action)
			return
		}
		grp := strings.ToLower(strings.TrimSpace(rule.Group))
		if grp == "" {
			grp = "global"
		}
		sanitized = append(sanitized, CustomRule{
			Domain:  dom,
			Action:  act,
			Group:   grp,
			Enabled: rule.Enabled,
		})
	}

	SetRules(sanitized)
	SaveRules()
	sendAPISuccess(w, nil)
}

func handleApiCacheGet(w http.ResponseWriter, r *http.Request) {
	writeAuthedJSON(w, r, DumpCache())
}

func handleApiGroups(w http.ResponseWriter, r *http.Request) {
	if !isAuthed(r) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	desk, mob := buildGroupsHTML()
	writeAuthedJSON(w, r, map[string]string{"desktop": desk, "mobile": mob})
}

// ---------------------------------------------------------------------------
// Client Tracking & Enforcement Interfaces
// ---------------------------------------------------------------------------

type ClientInfo struct {
	ID        string `json:"id"`
	IP        string `json:"ip"`
	MAC       string `json:"mac"`
	Name      string `json:"name"`
	IsBlocked bool   `json:"is_blocked"`
	IsRandMAC bool   `json:"is_rand_mac"`
	LastSeen  int64  `json:"last_seen"`
}

type clientSortWrapper struct {
	info ClientInfo
	addr netip.Addr
	isIP bool
}

func isLocalClientIP(ipStr string) bool {
	addr, err := netip.ParseAddr(ipStr)
	return err == nil && inPrefixes(addr.Unmap(), bogonPrefixes)
}

func isRandomizedMAC(mac string) bool {
	if len(mac) < 2 {
		return false
	}
	switch mac[1] | 0x20 {
	case '2', '6', 'a', 'e':
		return true
	}
	return false
}

func countWebUIClientBlocks() int {
	n := 0
	webuiClientBlocks.Range(func(_, _ any) bool {
		n++
		return true
	})
	return n
}

func applyWebUIClientBlock(id string, block bool, count *int) bool {
	if block {
		if _, exists := webuiClientBlocks.Load(id); exists {
			return false
		}
		c := 0
		if count != nil {
			c = *count
		} else {
			c = countWebUIClientBlocks()
		}
		if c >= 1000 {
			webuiClientBlocks.Range(func(k, _ any) bool {
				webuiClientBlocks.Delete(k)
				c--
				return false
			})
		}
		webuiClientBlocks.Store(id, true)
		if count != nil {
			*count = c + 1
		}
		return true
	}

	if _, loaded := webuiClientBlocks.LoadAndDelete(id); loaded {
		if count != nil {
			*count--
		}
		return true
	}
	return false
}

func getKnownClients() []ClientInfo {
	clientsMap := make(map[string]*ClientInfo)

	if arpMap := arpSnap.Load(); arpMap != nil {
		for ip, mac := range *arpMap {
			clientsMap[ip] = &ClientInfo{ID: ip, IP: ip, MAC: mac}
		}
	}

	byMAC := make(map[string]*ClientInfo, len(clientsMap))
	for _, c := range clientsMap {
		if c.MAC != "" {
			if _, seen := byMAC[c.MAC]; !seen {
				byMAC[c.MAC] = c
			}
		}
	}

	upsertIPName := func(ip, name string) {
		if c, ok := clientsMap[ip]; ok {
			if c.Name == "" && name != "" {
				c.Name = name
			}
		} else {
			clientsMap[ip] = &ClientInfo{ID: ip, IP: ip, Name: name}
		}
	}

	if idSnap := identSnap.Load(); idSnap != nil {
		for ip, name := range idSnap.ipToName {
			upsertIPName(ip, name)
		}
		for mac, name := range idSnap.macToName {
			if c, found := byMAC[mac]; found {
				if c.Name == "" {
					c.Name = name
				}
				continue
			}
			entry := &ClientInfo{ID: mac, MAC: mac, Name: name}
			clientsMap[mac] = entry
			byMAC[mac] = entry
		}
	}

	for _, bucket := range statTopTalkers.Export() {
		for strKey := range bucket {
			ip, name, _ := strings.Cut(strKey, "\x00")
			upsertIPName(ip, name)
		}
	}

	seenSnap := statClientSeen.Snapshot()
	for k := range seenSnap {
		if _, exists := clientsMap[k]; exists {
			continue
		}
		if _, exists := byMAC[k]; exists {
			continue
		}
		if mac, err := net.ParseMAC(k); err == nil && len(mac) == 6 {
			macStr := mac.String()
			if _, exists := byMAC[macStr]; !exists {
				entry := &ClientInfo{ID: macStr, MAC: macStr}
				clientsMap[macStr] = entry
				byMAC[macStr] = entry
			}
		}
	}

	webuiClientBlocks.Range(func(key, _ any) bool {
		kStr := key.(string)
		if c, ok := clientsMap[kStr]; ok {
			c.IsBlocked = true
		} else if c, ok := byMAC[kStr]; ok {
			c.IsBlocked = true
		} else {
			c = &ClientInfo{ID: kStr, IsBlocked: true}
			if net.ParseIP(kStr) != nil {
				c.IP = kStr
			} else {
				c.MAC = kStr
			}
			clientsMap[kStr] = c
		}
		return true
	})

	wrappers := make([]clientSortWrapper, 0, len(clientsMap))
	for _, v := range clientsMap {
		if v.IP != "" && !isLocalClientIP(v.IP) {
			continue
		}
		if v.MAC != "" {
			v.IsRandMAC = isRandomizedMAC(v.MAC)
			v.LastSeen = max(v.LastSeen, seenSnap[v.MAC])
		}
		if v.IP != "" {
			v.LastSeen = max(v.LastSeen, seenSnap[v.IP])
		}

		cw := clientSortWrapper{info: *v}
		if v.IP != "" {
			if a, err := netip.ParseAddr(v.IP); err == nil {
				cw.addr, cw.isIP = a, true
			}
		}
		wrappers = append(wrappers, cw)
	}

	sort.SliceStable(wrappers, func(i, j int) bool {
		if wrappers[i].isIP && wrappers[j].isIP {
			return wrappers[i].addr.Compare(wrappers[j].addr) < 0
		}
		if wrappers[i].isIP != wrappers[j].isIP {
			return wrappers[i].isIP
		}
		return wrappers[i].info.ID < wrappers[j].info.ID
	})

	res := make([]ClientInfo, len(wrappers))
	for i, w := range wrappers {
		res[i] = w.info
	}
	return res
}

func handleApiClients(w http.ResponseWriter, r *http.Request) {
	writeAuthedJSON(w, r, getKnownClients())
}

func handleApiClientBlock(w http.ResponseWriter, r *http.Request) {
	if !requireAuthedPost(w, r, 32*1024) {
		return
	}
	if err := r.ParseForm(); err != nil {
		sendAPIError(w, "invalid form")
		return
	}

	id := strings.TrimSpace(r.FormValue("id"))
	action := strings.ToUpper(strings.TrimSpace(r.FormValue("action")))
	if id == "" {
		sendAPIError(w, "missing id parameter")
		return
	}

	if addr, err := netip.ParseAddr(id); err == nil {
		id = addr.Unmap().String()
	} else if mac, err := net.ParseMAC(id); err == nil {
		id = mac.String()
	} else {
		sendAPIError(w, "invalid identifier format")
		return
	}

	if action != "BLOCK" && action != "UNBLOCK" {
		sendAPIError(w, "invalid action")
		return
	}

	applyWebUIClientBlock(id, action == "BLOCK", nil)
	if logWebUI && !logSimple {
		log.Printf("[WEBUI] Client %q %sed via Web UI.", id, strings.ToLower(action))
	}
	sendAPISuccess(w, nil)
}

func handleApiClientsBulkBlock(w http.ResponseWriter, r *http.Request) {
	if !requireAuthedPost(w, r, 32*1024) {
		return
	}
	if err := r.ParseForm(); err != nil {
		sendAPIError(w, "invalid form")
		return
	}

	action := strings.ToUpper(strings.TrimSpace(r.FormValue("action")))
	if action != "BLOCK" && action != "UNBLOCK" {
		sendAPIError(w, "invalid action")
		return
	}

	block := action == "BLOCK"
	count := countWebUIClientBlocks()
	modifiedCount := 0

	for _, c := range getKnownClients() {
		if (c.IsRandMAC || c.Name == "") && applyWebUIClientBlock(c.ID, block, &count) {
			modifiedCount++
		}
	}

	if logWebUI && !logSimple {
		log.Printf("[WEBUI] Bulk %s applied to %d privacy/unnamed clients natively.", action, modifiedCount)
	}
	sendAPISuccess(w, map[string]any{"modified": modifiedCount})
}
