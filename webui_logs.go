/*
File:    webui_logs.go
Version: 2.5.0
Last Updated: 30-Nov-2026 12:55 CET

Description:
  Live log streaming (SSE) and persistence for the sdproxy web UI.

Changes:
  2.5.0 - [OPTIMIZE/DEDUP] Extracted `appendLocked`, `snapshotLocked`,
          `Subscribe`, and `isExpiredLogLine` on `logBroadcaster` to deduplicate
          ring-buffer management and retention pruning across `Write`, `SaveLogs`,
          `LoadLogs`, and `handleApiLogs`.
  2.4.0 - [CRITICAL/FIX] Decoupled `WebUILogStreamer.mu` from I/O operations to
          prevent hot-path logging deadlocks.
  2.3.0 - [FIX] Excluded historic `[WEBUI] Loaded ...` startup lines on `LoadLogs`.
  2.2.0 - [PERF] O(1) lexicographical timestamp boundary comparison.
  2.1.0 - [PERF/FIX] Streamed JSON encoding/decoding.
  2.0.0 - [TIER 2] `SaveLogs` moved onto `atomicWriteBuf`.
*/

package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

const logRingSize = 5000

type logBroadcaster struct {
	mu      sync.Mutex
	clients map[chan string]struct{}
	ring    []string
	ringIdx int
}

var WebUILogStreamer = &logBroadcaster{
	clients: make(map[chan string]struct{}),
	ring:    make([]string, 0, logRingSize),
}

func (b *logBroadcaster) appendLocked(line string) {
	if len(b.ring) < logRingSize {
		b.ring = append(b.ring, line)
	} else {
		b.ring[b.ringIdx] = line
		b.ringIdx = (b.ringIdx + 1) % logRingSize
	}
}

func (b *logBroadcaster) snapshotLocked(limit int) []string {
	count := len(b.ring)
	if limit > 0 && count > limit {
		count = limit
	}
	if count == 0 {
		return nil
	}
	if len(b.ring) < logRingSize {
		return slices.Clone(b.ring[len(b.ring)-count:])
	}
	out := make([]string, 0, count)
	startIdx := (b.ringIdx + logRingSize - count) % logRingSize
	if startIdx < b.ringIdx {
		out = append(out, b.ring[startIdx:b.ringIdx]...)
	} else {
		out = append(out, b.ring[startIdx:]...)
		out = append(out, b.ring[:b.ringIdx]...)
	}
	return out
}

func (b *logBroadcaster) Subscribe(limit int) (chan string, []string, func()) {
	ch := make(chan string, limit)
	b.mu.Lock()
	history := b.snapshotLocked(limit)
	b.clients[ch] = struct{}{}
	b.mu.Unlock()

	unsub := func() {
		b.mu.Lock()
		delete(b.clients, ch)
		b.mu.Unlock()
	}
	return ch, history, unsub
}

func (b *logBroadcaster) Write(p []byte) (n int, err error) {
	msg := strings.TrimSuffix(string(p), "\n")
	if cfg.Logging.StripTime {
		msg = time.Now().Format("2006/01/02 15:04:05 ") + msg
	}

	b.mu.Lock()
	b.appendLocked(msg)
	for c := range b.clients {
		select {
		case c <- msg:
		default:
		}
	}
	b.mu.Unlock()
	return len(p), nil
}

func (b *logBroadcaster) Clear() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.ring = make([]string, 0, logRingSize)
	b.ringIdx = 0
}

func logsPath() string {
	dir := historyDir()
	if dir == "" {
		return ""
	}
	return filepath.Join(dir, "webui_logs.json")
}

func isExpiredLogLine(line, minTimeStr string) bool {
	return len(line) > 19 && line[4] == '/' && line[7] == '/' && line[19] == ' ' && line[:19] < minTimeStr
}

func SaveLogs() {
	if !cfg.WebUI.Enabled {
		return
	}
	path := logsPath()
	if path == "" {
		return
	}

	WebUILogStreamer.mu.Lock()
	out := WebUILogStreamer.snapshotLocked(0)
	WebUILogStreamer.mu.Unlock()

	minTimeStr := time.Now().Add(-time.Duration(retentionHours()) * time.Hour).Format("2006/01/02 15:04:05")
	filtered := make([]string, 0, len(out))
	for _, line := range out {
		if !isExpiredLogLine(line, minTimeStr) {
			filtered = append(filtered, line)
		}
	}

	err := atomicWriteBuf(path, 0644, func(bw *bufio.Writer) error {
		return json.NewEncoder(bw).Encode(filtered)
	})
	if err != nil && (logWebUI || logSystem) {
		fmt.Fprintf(os.Stderr, "[WEBUI] WARNING: failed to persist logs: %v\n", err)
	}
}

func LoadLogs() {
	if !cfg.WebUI.Enabled {
		return
	}
	path := logsPath()
	if path == "" {
		return
	}

	f, err := os.Open(path)
	if err != nil {
		return
	}
	defer f.Close()

	var logs []string
	if err := json.NewDecoder(bufio.NewReaderSize(f, 64*1024)).Decode(&logs); err != nil {
		if logWebUI || logSystem {
			log.Printf("[WEBUI] Failed to load log history: %v", err)
		}
		return
	}

	minTimeStr := time.Now().Add(-time.Duration(retentionHours()) * time.Hour).Format("2006/01/02 15:04:05")
	restored := 0

	WebUILogStreamer.mu.Lock()
	for _, line := range logs {
		if isExpiredLogLine(line, minTimeStr) {
			continue
		}
		if strings.Contains(line, "[WEBUI] Loaded ") && strings.HasSuffix(line, " historical log lines") {
			continue
		}
		restored++
		WebUILogStreamer.appendLocked(line)
	}
	WebUILogStreamer.mu.Unlock()

	if logWebUI {
		log.Printf("[WEBUI] Loaded %d historical log lines", restored)
	}
}
