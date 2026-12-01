/*
File:    webui_components.go
Version: 1.39.0
Last Updated: 30-Nov-2026 15:06 CET
Description:
  HTML component builders and template renderers for the sdproxy Web UI.

Changes:
  1.39.0 - [OPTIMIZE/DEDUP] Collapsed 5 boolean flags on `budgetRow` into a
           single `budgetKind` enum with shared class slugs, short-circuited
           `getDynamicHeaderClass` before locking `gs.mu` when an override mode
           is active, extracted `refreshBtnHTML` and `overrideModes`, and used
           `maps.Clone` / `slices.Sorted(maps.Keys(...))` (~110 lines removed).
  1.38.0 - [SECURITY] Escaped `durStr` in `collectBudgetRows` and `curMode` in
           `buildGroupDetail` and `renderBudgetTable`.
  1.37.0 - [FIX] Updated `buildTopNTable` filter string for `top-groups`.
  1.36.0 - [FIX] Updated `buildTopNTable` filter string for `top-upstreams` and
           `top-upstream-hosts`.
  1.35.0 - [FIX] Wrapped Desktop and Mobile `Group overrides` inside
           `buildGroupsSectionHTML()`.
  1.34.0 - [SECURITY] Hardened HTML escaping in `esc()` and `buildTopNTable`.
  1.33.0 - [UI] Added "Last Seen" column to Known Clients & Blocking table.
  1.32.0 - [UI] Added `bulk-unknown-action` controls to Client Tracking.
  1.31.0 - [UI] Added `clients-filter` search box.
  1.30.0 - [UI] Suppressed `Group overrides` HTML when no groups are configured.
*/

package main

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"
)

var overrideModes = [5]string{"DEFAULT", "LOG", "ALLOW", "FREE", "BLOCK"}

var htmlEscaper = strings.NewReplacer(
	"&", "&amp;",
	"<", "&lt;",
	">", "&gt;",
	`"`, "&#34;",
	"'", "&#39;",
)

func esc(s string) string {
	return htmlEscaper.Replace(s)
}

func refreshBtnHTML(id, title string) string {
	return `<button id="` + id + `" class="ref-btn" title="` + title + `" style="width:22px; height:22px; display:flex; align-items:center; justify-content:center;">` +
		`<svg width="12" height="12" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round"><path d="M21 12a9 9 0 1 1-9-9c2.52 0 4.93 1 6.74 2.74L21 8"></path><path d="M21 3v5h-5"></path></svg>` +
		`</button>`
}

func buildStatCardSub(id, val, subID, sub, label, subLabel string) string {
	return `<div class="stat-card">` +
		`<div class="stat-lbl">` + esc(label) + `</div>` +
		`<div class="stat-val" id="` + id + `">` + esc(val) + `</div>` +
		`<div class="stat-lbl stat-lbl-since">` + esc(subLabel) + `</div>` +
		`<div class="stat-sub" id="` + subID + `">` + sub + `</div>` +
		`</div>`
}

func buildHourlyGraph() string {
	if !cfg.WebUI.StatsGraphsEnabled {
		return ""
	}
	return `<div class="hchart-section">` +
		`<div class="section-label">&#9201; Activity &mdash; Retention Window</div>` +
		`<div class="hchart-outer">` +
		`<div class="hchart-layout">` +
		`<div class="hchart-y" id="hchart-y"><span>0</span><span>0</span><span>0</span></div>` +
		`<div id="hourly-chart" class="hchart"><span class="top10-none">Collecting data&hellip;</span></div>` +
		`</div>` +
		`<div class="hchart-legend">` +
		`<span class="hchart-dot hchart-fwd"></span>Forwarded` +
		`&nbsp;&nbsp;<span class="hchart-dot hchart-blk"></span>Blocked` +
		`</div></div></div>`
}

func buildTopNTable(title, tbodyID string, rows []TopEntry, _ int, scrollStyle string) string {
	var b strings.Builder
	b.WriteString(`<div class="top10-panel"><div class="top10-title">` + esc(title) + `</div>`)
	b.WriteString(`<div class="top10-tbl-wrap"` + scrollStyle + `><table class="top10-tbl"><tbody id="` + tbodyID + `">`)
	if len(rows) == 0 {
		b.WriteString(`<tr><td colspan="3"><span class="top10-none">No data yet</span></td></tr>`)
	} else {
		for i, row := range rows {
			rawName := row.Name
			filterStr := rawName
			switch tbodyID {
			case "top-domains", "top-blocked", "top-nxdomain":
				filterStr = "-> " + rawName + "."
			case "top-tlds":
				if !strings.HasPrefix(filterStr, ".") {
					filterStr = "." + filterStr
				}
				filterStr += "."
			}

			n := esc(rawName)
			var hintHtml string
			if row.Hint != "" {
				switch tbodyID {
				case "top-talkers":
					n = esc(row.Hint) + " (" + n + ")"
				case "top-blocked", "top-tlds", "top-block-reasons", "top-filtered-ips":
					hintHtml = `<span class="reason-badge">` + esc(row.Hint) + `</span>`
				}
			}

			linkedName := `<a href="#" class="qlog-link" data-filter="` + esc(filterStr) + `" title="View in Query Log">` + n + `</a>`
			var addRuleBtn string
			if tbodyID == "top-domains" || tbodyID == "top-blocked" || tbodyID == "top-nxdomain" {
				addRuleBtn = `<button class="top10-add-rule" data-domain="` + esc(rawName) + `" title="Add to Custom Rules">+</button>`
			}

			b.WriteString(`<tr>` +
				`<td class="top10-rank">` + strconv.Itoa(i+1) + `</td>` +
				`<td class="top10-name">` + linkedName + hintHtml + `</td>` +
				`<td class="top10-cnt">` + itoa64(row.Count) + addRuleBtn + `</td>` +
				`</tr>`)
		}
	}
	b.WriteString(`</tbody></table></div></div>`)
	return b.String()
}

func buildClientsHTML() string {
	clients := getKnownClients()

	var b strings.Builder
	if len(cfg.Groups) > 0 {
		b.WriteString(`<div class="section-divider"></div>`)
	}
	b.WriteString(`<div class="section-label" style="display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:8px;">`)
	b.WriteString(`<span>Known Clients &amp; Blocking</span>`)
	b.WriteString(`<div style="display:flex; gap:8px; align-items:center; flex-wrap:wrap;">`)
	b.WriteString(`<div style="display:flex; align-items:center; gap:4px; padding-right:8px; border-right:1px solid var(--border-light);">`)
	b.WriteString(`<select id="bulk-unknown-action" class="dur-sel" style="padding:2px 4px;"><option value="BLOCK">Block</option><option value="UNBLOCK" selected>Unblock</option></select>`)
	b.WriteString(`<button id="btn-bulk-unknown" class="pill" style="cursor:pointer; padding:3px 8px; font-size:0.8em; font-weight:600; border:none;" title="Apply to clients with randomized MACs or no hostname">Apply to Unknown</button>`)
	b.WriteString(`</div>`)
	b.WriteString(`<input type="text" id="clients-filter" class="clients-filter-input" placeholder="Filter clients...">`)
	b.WriteString(refreshBtnHTML("btn-refresh-clients", "Refresh Clients") + `</div></div>`)

	b.WriteString(`<div class="table-wrap" style="max-height: 400px; overflow-y: auto; margin-bottom: 20px;">`)
	b.WriteString(`<table><thead class="sticky-th"><tr><th style="text-align:left;">IP</th><th style="text-align:left;">MAC</th><th style="text-align:left;">Name</th><th style="text-align:left; width:120px;">Last Seen</th><th style="width:100px;">Action</th></tr></thead>`)
	b.WriteString(`<tbody id="clients-tbody">`)

	if len(clients) == 0 {
		b.WriteString(`<tr><td colspan="5" class="empty">No clients detected yet.</td></tr>`)
	} else {
		for _, c := range clients {
			btnClass, btnText, trClass := "btn-clear", "BLOCK", ""
			if c.IsBlocked {
				btnClass, btnText, trClass = "btn-cancel", "UNBLOCK", ` class="blocked-row"`
			}

			ipStr := `<span class="muted">—</span>`
			if c.IP != "" {
				ipStr = esc(c.IP)
			}

			macStr := `<span class="muted">—</span>`
			if c.MAC != "" {
				macStr = esc(c.MAC)
				if c.IsRandMAC {
					macStr += ` <span class="reason-badge" title="Randomized / Private MAC Address">Rand</span>`
				}
			}

			nameStr := `<span class="muted">—</span>`
			if c.Name != "" {
				nameStr = esc(c.Name)
			}

			seenCell := `<span class="muted" title="No queries observed from this client">never</span>`
			if c.LastSeen > 0 {
				abs := time.Unix(c.LastSeen, 0).Local().Format("02-Jan-2006 15:04:05")
				seenCell = `<span class="client-lastseen" data-ts="` + itoa64(c.LastSeen) + `" title="` + esc(abs) + `">` +
					esc(fmtLastSeenAgo(c.LastSeen)) + `</span>`
			}

			b.WriteString(`<tr data-id="` + esc(c.ID) + `"` + trClass + `>`)
			b.WriteString(`<td style="font-family:monospace; text-align:left;">` + ipStr + `</td>`)
			b.WriteString(`<td style="font-family:monospace; text-align:left;">` + macStr + `</td>`)
			b.WriteString(`<td style="text-align:left;">` + nameStr + `</td>`)
			b.WriteString(`<td style="text-align:left; white-space:nowrap; font-size:0.85em; color:var(--text-dim);">` + seenCell + `</td>`)
			b.WriteString(`<td><button class="client-block-btn ` + btnClass + `" data-id="` + esc(c.ID) + `" data-action="` + btnText + `" style="width:100%; padding: 6px; font-size:0.8em; border-radius:6px; font-weight:bold; cursor:pointer;">` + btnText + `</button></td>`)
			b.WriteString(`</tr>`)
		}
	}

	b.WriteString(`</tbody></table></div>`)
	return b.String()
}

type statusResult struct {
	text string
	cls  string
}

func computeStatus(name, sk string, grp GroupConfig) statusResult {
	if len(grp.Schedule) > 0 && !inAnyScheduleWindow(grp.Schedule) {
		return statusResult{"Blocked: outside schedule", "st-block"}
	}
	if strings.ToUpper(grp.Budget["total"]) == "BLOCK" {
		return statusResult{"Blocked: total (config)", "st-block"}
	}
	if sk == "" {
		sk = name
	}

	parentalStateMu.RLock()
	gs, ok := groupStates[sk]
	parentalStateMu.RUnlock()

	if !ok {
		if strings.ToLower(grp.BudgetTracking) == "device" {
			return statusResult{"Allowed", "st-ok"}
		}
		return statusResult{"No data yet", "st-muted"}
	}

	gs.mu.Lock()
	defer gs.mu.Unlock()

	if rem, limited := gs.remaining["total"]; limited && rem <= 0 {
		return statusResult{"Blocked: total budget exhausted", "st-block"}
	}
	for _, cat := range slices.Sorted(maps.Keys(gs.remaining)) {
		if cat != "total" && gs.remaining[cat] <= 0 {
			return statusResult{"Blocked: " + esc(cat) + " budget exhausted", "st-block"}
		}
	}
	return statusResult{"Allowed", "st-ok"}
}

func renderBadge(sr statusResult, extraClass ...string) string {
	if sr.text == "" {
		return ""
	}
	cls := "sbadge"
	if len(extraClass) > 0 && extraClass[0] != "" {
		cls += " " + extraClass[0]
	}
	return `<span class="` + cls + ` ` + sr.cls + `">` + sr.text + `</span>`
}

func getDynamicHeaderClass(curMode string, grp GroupConfig, gs *groupState) string {
	switch curMode {
	case "BLOCK":
		return " dev-hdr-block"
	case "ALLOW":
		return " dev-hdr-allow"
	case "FREE":
		return " dev-hdr-free"
	case "LOG":
		return " dev-hdr-log"
	}
	if gs == nil {
		return ""
	}

	var isRed, isOrange bool
	gs.mu.Lock()
	switch {
	case len(grp.Schedule) > 0 && !inAnyScheduleWindow(grp.Schedule):
		isRed = true
	case gs.hardBlocked["total"]:
		isRed = true
	default:
		if rem, limited := gs.remaining["total"]; limited && rem <= 0 {
			isRed = true
		} else {
			for key, rem := range gs.remaining {
				if key != "total" && rem <= 0 {
					isOrange = true
					break
				}
			}
		}
	}
	gs.mu.Unlock()

	if isRed {
		return " dev-hdr-block"
	}
	if isOrange {
		return " dev-hdr-warn"
	}
	return ""
}

func buildGroupDetail(name string, grp GroupConfig, rulesCount int, curMode string) string {
	var b strings.Builder
	b.WriteString(`<div class="detail">`)

	isDeviceTracking := strings.ToLower(grp.BudgetTracking) == "device"
	sk := ""
	if !isDeviceTracking {
		sk = name
	}
	status := computeStatus(name, sk, grp)

	upstream := `<span class="muted">inherited</span>`
	if grp.Upstream != "" {
		upstream = esc(grp.Upstream)
	}
	tracking := grp.BudgetTracking
	if tracking == "" {
		tracking = "group"
	}

	activeTrackers := 0
	var deviceKeys []string
	parentalStateMu.RLock()
	for k := range groupStates {
		if stateToGroup[k] == name {
			activeTrackers++
			if isDeviceTracking {
				deviceKeys = append(deviceKeys, k)
			}
		}
	}
	parentalStateMu.RUnlock()
	slices.Sort(deviceKeys)

	evalTime := time.Now().Local().Add(time.Duration(cfg.Parental.TimeOffsetHours) * time.Hour)
	b.WriteString(`<div class="meta">`)
	b.WriteString(`<span>Upstream: <b>` + upstream + `</b></span>`)
	b.WriteString(`<span>Tracking: <b>` + esc(tracking) + `</b></span>`)
	b.WriteString(fmt.Sprintf(`<span>Static Rules: <b>%d</b></span>`, rulesCount))
	b.WriteString(fmt.Sprintf(`<span>Active Trackers: <b>%d</b></span>`, activeTrackers))
	b.WriteString(`<span>Schedule Time: <b>` + evalTime.Format("02-Jan-2006 15:04") + `</b></span>`)
	b.WriteString(renderBadge(status, "group-badge") + `</div>`)

	if curMode != "DEFAULT" {
		var cls, desc string
		switch curMode {
		case "ALLOW":
			cls, desc = "st-allow", "All time limits, schedules, and explicit blocks are currently <b>bypassed</b>."
		case "FREE":
			cls, desc = "st-free", "Time limits and schedules are <b>suspended</b>. Explicit category blocks still apply natively."
		case "BLOCK":
			cls, desc = "st-block", "Internet access is <b>completely cut</b> for this group."
		case "LOG":
			cls, desc = "st-log", "Log-only mode. All restrictions are bypassed, but categorical queries are heavily logged."
		}
		if cls != "" {
			b.WriteString(`<div class="override-banner ` + cls + `">&#9888; <strong>OVERRIDE (` + esc(curMode) + `):</strong> ` + desc + `</div>`)
		}
	}

	if len(grp.Schedule) > 0 {
		b.WriteString(`<div class="sched-pills">`)
		for _, s := range grp.Schedule {
			b.WriteString(`<span class="pill">` + esc(s) + `</span>`)
		}
		b.WriteString(`</div>`)
	}

	if isDeviceTracking {
		if len(deviceKeys) == 0 {
			b.WriteString(`<div class="muted-line" style="margin-top: 10px;">No device activity yet. Budgets will populate dynamically when clients execute queries.</div>`)
		} else {
			for _, dk := range deviceKeys {
				parentalStateMu.RLock()
				gs, ok := groupStates[dk]
				parentalStateMu.RUnlock()
				if !ok {
					continue
				}

				gs.mu.Lock()
				live := maps.Clone(gs.remaining)
				lastIP, lastName := gs.lastClientIP, gs.lastClientName
				gs.mu.Unlock()

				hdrClass := getDynamicHeaderClass(curMode, grp, gs)
				deviceID := dk
				if _, after, hasSlash := strings.Cut(dk, "/"); hasSlash {
					deviceID = after
				}

				label := deviceID
				if lastName != "" && lastName != deviceID {
					if lastIP != "" && lastIP != deviceID {
						label = fmt.Sprintf("%s (%s, %s)", lastName, deviceID, lastIP)
					} else {
						label = fmt.Sprintf("%s (%s)", lastName, deviceID)
					}
				} else if lastIP != "" && lastIP != deviceID {
					label = fmt.Sprintf("%s (%s)", deviceID, lastIP)
				}

				b.WriteString(`<details class="dev-section" data-device="` + esc(dk) + `">`)
				b.WriteString(`<summary class="dev-hdr` + hdrClass + `"><div style="display:flex; align-items:center;"><span class="dev-name">` + esc(label) + `</span></div></summary>`)
				b.WriteString(`<div class="dev-table-wrap">` + renderBudgetTable(collectBudgetRows(grp, live), curMode) + `</div>`)
				b.WriteString(`</details>`)
			}
		}
	} else {
		parentalStateMu.RLock()
		gs, ok := groupStates[name]
		parentalStateMu.RUnlock()

		var live map[string]int64
		if ok {
			gs.mu.Lock()
			live = maps.Clone(gs.remaining)
			gs.mu.Unlock()
		}

		hdrClass := getDynamicHeaderClass(curMode, grp, gs)
		b.WriteString(`<div class="dev-section" style="margin-top: 10px;">`)
		b.WriteString(`<div class="dev-hdr` + hdrClass + `"><div style="display:flex; align-items:center;"><span class="dev-name">Group Budget</span></div></div>`)
		b.WriteString(`<div class="dev-table-wrap">` + renderBudgetTable(collectBudgetRows(grp, live), curMode) + `</div>`)
		b.WriteString(`</div>`)
	}

	b.WriteString(`</div>`)
	return b.String()
}

func buildMobileCard(name, cur, detail, durSel string) string {
	bc, bl := "st-ok", "Default (normal)"
	switch cur {
	case "LOG":
		bc, bl = "st-log", "Override: LOG \u2014 log-only bypass"
	case "ALLOW":
		bc, bl = "st-allow", "Override: ALLOW \u2014 bypass all restrictions"
	case "FREE":
		bc, bl = "st-free", "Override: FREE \u2014 suspend time/sched limits"
	case "BLOCK":
		bc, bl = "st-block", "Override: BLOCK \u2014 internet cut"
	}

	var b strings.Builder
	b.WriteString(`<div class="card" data-group="` + esc(name) + `">`)
	b.WriteString(`<div class="card-header">`)
	b.WriteString(`<span class="card-name">` + esc(name) + `</span>`)
	b.WriteString(`<span id="timer_m_` + esc(name) + `" class="timer-badge hidden" data-group="` + esc(name) + `" title="Cancel timer"></span>`)
	b.WriteString(`<span class="sbadge group-badge ` + bc + `">` + bl + `</span>`)
	b.WriteString(`</div>`)

	b.WriteString(`<div style="padding: 8px 14px; border-bottom: 1px solid var(--border-light); display: flex; flex-direction: column; gap: 4px;">`)
	b.WriteString(`<div style="display: flex; justify-content: space-between; align-items: center; font-size: 0.85em;"><span>Override Duration:</span>` + durSel + `</div>`)
	b.WriteString(`<div style="font-size: 0.75em; color: var(--text-hint); text-align: right;">(Set duration first, then select mode)</div>`)
	b.WriteString(`</div>`)

	b.WriteString(`<div class="radio-grid">`)
	for _, mode := range overrideModes {
		chk := ""
		if cur == mode {
			chk = " checked"
		}
		b.WriteString(`<label class="radio-btn mode-` + strings.ToLower(mode) + `">` +
			`<input type="radio" name="m_` + esc(name) + `" value="` + mode + `"` + chk + `> ` +
			mode + `</label>`)
	}
	b.WriteString(`</div>`)

	b.WriteString(`<details data-group="` + esc(name) + `"><summary class="detail-toggle">Details</summary>`)
	b.WriteString(detail + `</details></div>`)
	return b.String()
}

type budgetKind uint8

const (
	bkNormal budgetKind = iota
	bkAllow
	bkBlock
	bkFree
	bkLog
	bkUntrigger
)

var budgetKindSlugs = [...]string{
	bkAllow:     "allow",
	bkBlock:     "block",
	bkFree:      "free",
	bkLog:       "log",
	bkUntrigger: "untrigger",
}

type budgetRow struct {
	key        string
	configured string
	remaining  string
	kind       budgetKind
	exhausted  bool
}

func collectBudgetRows(grp GroupConfig, liveRemaining map[string]int64) []budgetRow {
	if len(grp.Budget) == 0 {
		return nil
	}
	keys := slices.Sorted(maps.Keys(grp.Budget))
	rows := make([]budgetRow, 0, len(keys))

	for _, k := range keys {
		raw := grp.Budget[k]
		upper := strings.ToUpper(raw)
		row := budgetRow{key: k, configured: raw, remaining: "—"}

		switch {
		case upper == "ALLOW":
			row.kind = bkAllow
		case upper == "BLOCK":
			row.kind = bkBlock
		case upper == "FREE":
			row.kind = bkFree
		case upper == "LOG":
			row.kind = bkLog
		case strings.HasPrefix(upper, "UNTRIGGER"):
			row.kind = bkUntrigger
			durStr := ""
			if len(raw) > 9 {
				durStr = strings.TrimSpace(raw[9:])
			}
			if durStr == "" {
				durStr = "5m"
			}
			row.remaining = "trigger (" + esc(durStr) + ")"
		case liveRemaining != nil:
			if rem, ok := liveRemaining[k]; ok {
				if rem <= 0 {
					row.exhausted, row.remaining = true, "exhausted"
				} else {
					row.remaining = fmtSeconds(rem)
				}
			}
		}
		rows = append(rows, row)
	}
	return rows
}

func renderBudgetTable(rows []budgetRow, curMode string) string {
	if len(rows) == 0 {
		return `<div class="muted-line">no budget entries</div>`
	}
	var b strings.Builder
	b.WriteString(`<table class="btable"><thead><tr><th>Category</th><th>Limit</th><th>Remaining</th></tr></thead><tbody>`)
	escMode := esc(curMode)

	for _, r := range rows {
		remStr := r.remaining
		switch r.kind {
		case bkNormal:
			if curMode == "ALLOW" || curMode == "FREE" || curMode == "LOG" {
				remStr = `<span class="muted">suspended (` + escMode + `)</span>`
				r.exhausted = false
			} else if curMode == "BLOCK" {
				remStr = `<span class="muted">blocked (` + escMode + `)</span>`
				r.exhausted = false
			}
		case bkBlock:
			if curMode == "ALLOW" || curMode == "LOG" {
				remStr = `<span class="muted">bypassed (` + escMode + `)</span>`
			}
		case bkAllow:
			if curMode == "BLOCK" {
				remStr = `<span class="muted">blocked (` + escMode + `)</span>`
			}
		}

		var remCls, cfgCls string
		if r.exhausted {
			remCls = ` class="rem-exhausted"`
		} else if r.kind != bkNormal {
			slug := budgetKindSlugs[r.kind]
			remCls = ` class="rem-` + slug + `"`
			cfgCls = ` class="cfg-` + slug + `"`
		}

		b.WriteString(`<tr><td class="bkey">` + esc(r.key) + `</td><td` + cfgCls + `>` + esc(r.configured) + `</td><td` + remCls + `>` + remStr + `</td></tr>`)
	}
	b.WriteString(`</tbody></table>`)
	return b.String()
}

func buildGroupsHTML() (string, string) {
	if len(cfg.Groups) == 0 {
		return "", ""
	}

	names := slices.Sorted(maps.Keys(cfg.Groups))
	parentalStateMu.RLock()
	clientCount := maps.Clone(ParentalGroupClients)
	parentalStateMu.RUnlock()

	var tableRows, mobileCards strings.Builder

	for _, name := range names {
		grp := cfg.Groups[name]

		groupOverrideMu.RLock()
		ovState := groupOverride[name]
		groupOverrideMu.RUnlock()

		cur := ovState.Mode
		if cur == "" {
			tot := strings.ToUpper(grp.Budget["total"])
			if tot == "FREE" || tot == "LOG" || tot == "ALLOW" || tot == "BLOCK" {
				cur = tot
			} else {
				cur = "DEFAULT"
			}
		}

		detail := buildGroupDetail(name, grp, clientCount[name], cur)
		escName := esc(name)

		durSel := `<select name="duration_` + escName + `" class="dur-sel" data-group="` + escName + `">` +
			`<option value="0">Forever</option>` +
			`<option value="15">15 min</option>` +
			`<option value="30">30 min</option>` +
			`<option value="60">1 hour</option>` +
			`<option value="120">2 hours</option>` +
			`<option value="1440">24 hours</option>` +
			`</select>`

		var radios strings.Builder
		for _, mode := range overrideModes {
			chk := ""
			if cur == mode {
				chk = " checked"
			}
			radios.WriteString(`<td><label class="mode-` + strings.ToLower(mode) + `">` +
				`<input type="radio" name="` + escName + `" value="` + mode + `"` + chk + `> ` + mode + `</label></td>`)
		}

		tableRows.WriteString(
			`<tr class="group-row" data-group="` + escName + `">` +
				`<td class="name-cell"><details data-group="` + escName + `">` +
				`<summary class="group-name">` + escName +
				` <span id="timer_` + escName + `" class="timer-badge hidden" data-group="` + escName + `" title="Cancel timer"></span>` +
				`</summary>` + detail + `</details></td>` +
				radios.String() + `<td>` + durSel + `</td></tr>`)

		mobileCards.WriteString(buildMobileCard(name, cur, detail, durSel))
	}

	return tableRows.String(), mobileCards.String()
}

func buildGroupsSectionHTML() string {
	deskRows, mobCards := buildGroupsHTML()
	if deskRows == "" && mobCards == "" {
		return ""
	}
	return `<div id="desk-form">` +
		`<div class="section-label" style="display:flex; justify-content:space-between; align-items:center;">` +
		`<span>Group overrides</span>` + refreshBtnHTML("btn-refresh-groups", "Refresh Groups") + `</div>` +
		`<div class="table-wrap"><table><thead><tr>` +
		`<th>Group <span class="th-hint">(click to expand)</span></th>` +
		`<th>DEFAULT</th><th>LOG</th><th>ALLOW</th><th>FREE</th><th>BLOCK</th>` +
		`<th>Duration <span style="display:block; font-size:0.85em; font-weight:400; color:var(--text-hint); text-transform:none; letter-spacing:0; margin-top:2px;">(Set duration first, then select mode)</span></th>` +
		`</tr></thead><tbody id="desk-groups-tbody">` + deskRows + `</tbody></table></div>` +
		`<div class="legend-bar">` +
		`<b>DEFAULT</b> normal &nbsp;·&nbsp; <b class="c-log">LOG</b> log-only &nbsp;·&nbsp; ` +
		`<b class="c-allow">ALLOW</b> bypass all &nbsp;·&nbsp; <b class="c-free">FREE</b> suspend limits &nbsp;·&nbsp; ` +
		`<b class="c-block">BLOCK</b> cut internet</div></div>` +

		`<div id="mob-form">` +
		`<div class="section-label" style="display:flex; justify-content:space-between; align-items:center;">` +
		`<span>Group overrides</span>` + refreshBtnHTML("btn-refresh-groups-mob", "Refresh Groups") + `</div>` +
		`<div class="cards" id="mob-groups-cards">` + mobCards + `</div></div>`
}

func mainPage(title, body string) string {
	return `<!doctype html><html lang="en"><head>` +
		`<meta charset="utf-8">` +
		`<meta name="viewport" content="width=device-width,initial-scale=1">` +
		`<title>` + esc(title) + `</title>` +
		`<script>` +
		`(function(){var t=localStorage.getItem('sdp_theme')||'auto';` +
		`if(t!=='auto')document.documentElement.setAttribute('data-theme',t);})();` +
		`</script>` +
		`<style>` + css + `</style>` +
		`</head><body>` +
		`<div class="wrap">` + body + `</div>` +
		`<div class="toast" id="sdp-toast"></div>` +

		`<div id="qlog-modal" class="modal">` +
		`<div class="modal-content" id="qlog-modal-content">` +
		`<div class="resizer n"></div><div class="resizer e"></div><div class="resizer s"></div><div class="resizer w"></div>` +
		`<div class="resizer nw"></div><div class="resizer ne"></div><div class="resizer sw"></div><div class="resizer se"></div>` +
		`<div class="modal-header" id="qlog-modal-header" title="Drag to move, double-click to maximize">` +
		`<div class="modal-header-top"><h3>Live Query Log</h3><button id="qlog-close">&times;</button></div>` +
		`<div class="modal-header-bot">` +
		`<div style="display:flex; align-items:center; gap:8px; flex:1; min-width:200px; max-width:450px;">` +
		`<div class="filter-box" style="flex:1; min-width:0; max-width:none;">` +
		`<input type="text" id="qlog-filter" placeholder="Filter (grep)...">` +
		`<button id="qlog-clear" class="hidden" title="Clear filter">&times;</button>` +
		`</div>` +
		`<label class="filter-invert" title="Show entries NOT matching the filter"><input type="checkbox" id="qlog-invert"> Invert</label>` +
		`</div>` +
		`<div class="log-meta">` +
		`<span>Last</span>` +
		`<button id="qlog-limit-minus" class="limit-btn" title="Decrease limit">&minus;</button>` +
		`<input type="number" id="qlog-limit" value="500" min="10" max="5000" step="50" class="limit-input" title="Number of lines to keep">` +
		`<button id="qlog-limit-plus" class="limit-btn" title="Increase limit">&#43;</button>` +
		`<span>messages</span>` +
		`<span id="qlog-time-range" class="time-range-txt"></span>` +
		`</div>` +
		`<button id="qlog-tail" class="hidden">Live &#x2193;</button>` +
		`<div class="zoom-controls">` +
		`<button id="qlog-zoom-out" title="Decrease font size (Zoom Out)">&minus;</button>` +
		`<button id="qlog-zoom-reset" title="Default font size (Reset)">=</button>` +
		`<button id="qlog-zoom-in" title="Increase font size (Zoom In)">&#43;</button>` +
		`</div>` +
		`</div></div>` +
		`<div class="modal-body" id="qlog-lines"></div>` +
		`</div></div>` +

		`<div id="rules-modal" class="modal">` +
		`<div class="modal-content" style="max-width: 650px; left: 50%; top: 5vh; transform: translateX(-50%); height: 85vh;">` +
		`<div class="modal-header">` +
		`<div class="modal-header-top">` +
		`<h3>Custom Rules</h3>` +
		`<button id="rules-close" style="background:none;border:none;font-size:1.6em;cursor:pointer;color:var(--text-muted);">&times;</button>` +
		`</div>` +
		`<p style="font-size:0.85em; color:var(--text-dim); margin-top:6px;">Allowlist or blocklist specific domains (including subdomains) per-group or globally.</p>` +
		`</div>` +
		`<div class="modal-body" style="background:var(--bg-body); color:var(--text-main); font-family:inherit; font-size: 0.9em; padding: 0; display: flex; flex-direction: column; overflow: hidden;">` +
		`<div class="table-wrap" style="border-radius:0; box-shadow:none; border:none; flex: 1; overflow-y: auto;">` +
		`<table class="rules-table" style="border-radius:0; border:none; width: 100%;">` +
		`<thead class="sticky-th"><tr><th style="text-align:left;">Domain</th><th>Group</th><th>Action</th><th>Active</th><th></th></tr></thead>` +
		`<tbody id="rules-tbody"></tbody>` +
		`</table></div>` +
		`<div style="padding:16px;"><button id="btn-add-rule" class="pill" style="cursor:pointer; padding:6px 12px;">+ Add Rule</button></div>` +
		`</div>` +
		`<div style="padding:14px 16px; border-top:1px solid var(--border-light); background:var(--bg-alt); display:flex; justify-content:flex-end; gap:10px;">` +
		`<button id="rules-cancel" class="btn-cancel" style="padding:8px 16px;">Cancel</button>` +
		`<button id="rules-save" class="btn-clear" style="padding:8px 16px; background:var(--accent); color:#fff;">Save Changes</button>` +
		`</div></div></div>` +

		`<div id="cache-modal" class="modal">` +
		`<div class="modal-content" id="cache-modal-content">` +
		`<div class="modal-header" id="cache-modal-header">` +
		`<div class="modal-header-top">` +
		`<h3>Cache Inspector</h3>` +
		`<div style="display:flex; gap: 12px; align-items: center;">` +
		`<button id="btn-cache-refresh" class="pill" style="cursor:pointer; padding:4px 10px;">Refresh</button>` +
		`<button id="cache-close" style="background:none;border:none;font-size:1.6em;cursor:pointer;color:var(--text-muted); line-height: 1;">&times;</button>` +
		`</div></div>` +
		`<div class="modal-header-bot">` +
		`<div style="display:flex; align-items:center; gap:8px; flex:1; min-width:200px; max-width:450px;">` +
		`<div class="filter-box" style="flex:1; min-width:0; max-width:none;">` +
		`<input type="text" id="cache-filter" placeholder="Filter cache (grep)...">` +
		`<button id="cache-clear" class="hidden" title="Clear filter">&times;</button>` +
		`</div>` +
		`<label class="filter-invert" title="Show entries NOT matching the filter"><input type="checkbox" id="cache-invert"> Invert</label>` +
		`</div></div></div>` +
		`<div class="modal-body" style="background:var(--bg-body); color:var(--text-main); font-family:inherit; font-size: 0.9em; padding: 0; display: flex; flex-direction: column; overflow: hidden;">` +
		`<div class="table-wrap" style="border-radius:0; box-shadow:none; border:none; flex: 1; overflow-y: auto;">` +
		`<table class="rules-table" style="border-radius:0; border:none; width: 100%; table-layout: fixed;">` +
		`<thead class="sticky-th"><tr>` +
		`<th class="sortable-th" data-sort="qname" style="text-align:left; width: 28%;">Domain (QNAME)<span class="sort-icon"></span></th>` +
		`<th class="sortable-th" data-sort="qtype" style="text-align:center; width: 5%;">Type<span class="sort-icon"></span></th>` +
		`<th class="sortable-th" data-sort="route" style="text-align:center; width: 12%;">Upstream<span class="sort-icon"></span></th>` +
		`<th class="sortable-th" data-sort="response" style="text-align:left; width: 32%;">Response<span class="sort-icon"></span></th>` +
		`<th class="sortable-th" data-sort="hits" style="text-align:center; width: 5%;">Hits<span class="sort-icon"></span></th>` +
		`<th class="sortable-th" data-sort="cachedat" style="text-align:center; width: 10%;">Cached At<span class="sort-icon"></span></th>` +
		`<th class="sortable-th" data-sort="ttl" style="text-align:center; width: 5%;">TTL<span class="sort-icon"></span></th>` +
		`<th style="text-align:center; width: 3%;"></th>` +
		`</tr></thead><tbody id="cache-tbody"></tbody></table></div></div></div></div>` +

		`<div id="reset-modal" class="modal">` +
		`<div class="confirm-modal-content">` +
		`<h3>Reset Statistics</h3>` +
		`<p>Are you sure you want to reset all statistics, historic data, query logs, and top lists?</p>` +
		`<p style="color: var(--block-text); font-weight: 600; margin-top: 8px;">This action cannot be undone.</p>` +
		`<div class="confirm-btns">` +
		`<button id="reset-cancel" class="btn-cancel">CANCEL</button>` +
		`<button id="reset-confirm" class="btn-clear">CLEAR</button>` +
		`</div></div></div>` +

		`<script>` + uiScript + `</script>` +
		`</body></html>`
}
