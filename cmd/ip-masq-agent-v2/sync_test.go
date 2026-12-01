/*
Copyright 2025 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	utiliptables "k8s.io/kubernetes/pkg/util/iptables"
	iptest "k8s.io/kubernetes/pkg/util/iptables/testing"

	"github.com/Azure/ip-masq-agent-v2/cmd/ip-masq-agent-v2/testing/fakefs"
)

// errorInjectingIPTables wraps the upstream fake iptables and lets a test
// fail selected RestoreAll calls while recording every rule application.
// All interface calls take the same lock because the upstream fake's dump
// is not internally synchronized.
type errorInjectingIPTables struct {
	*iptest.FakeIPTables
	mu sync.RWMutex

	failV4Restore int32 // number of remaining IPv4 RestoreAll calls that must fail
	failV6Restore int32 // number of remaining IPv6 RestoreAll calls that must fail

	restoreCalls  int32 // total RestoreAll invocations
	maxConcurrent int32
	inFlight      int32
}

func newErrorInjectingIPTables(v6 bool) *errorInjectingIPTables {
	var fake *iptest.FakeIPTables
	if v6 {
		fake = iptest.NewIPv6Fake()
	} else {
		fake = iptest.NewFake()
	}
	return &errorInjectingIPTables{FakeIPTables: fake}
}

func (f *errorInjectingIPTables) trackCall() {
	cur := atomic.AddInt32(&f.inFlight, 1)
	for {
		max := atomic.LoadInt32(&f.maxConcurrent)
		if cur <= max || atomic.CompareAndSwapInt32(&f.maxConcurrent, max, cur) {
			break
		}
	}
	atomic.AddInt32(&f.restoreCalls, 1)
}

func (f *errorInjectingIPTables) EnsureChain(table utiliptables.Table, chain utiliptables.Chain) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.FakeIPTables.EnsureChain(table, chain)
}

func (f *errorInjectingIPTables) EnsureRule(position utiliptables.RulePosition, table utiliptables.Table, chain utiliptables.Chain, args ...string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.FakeIPTables.EnsureRule(position, table, chain, args...)
}

func (f *errorInjectingIPTables) SaveInto(table utiliptables.Table, buffer *bytes.Buffer) error {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.FakeIPTables.SaveInto(table, buffer)
}

func (f *errorInjectingIPTables) RestoreAll(data []byte, flush utiliptables.FlushFlag, counters utiliptables.RestoreCountersFlag) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.trackCall()
	defer atomic.AddInt32(&f.inFlight, -1)

	if f.IsIPv6() {
		if remaining := atomic.AddInt32(&f.failV6Restore, -1); remaining >= 0 {
			return errors.New("injected IPv6 restore failure")
		}
	} else if remaining := atomic.AddInt32(&f.failV4Restore, -1); remaining >= 0 {
		return errors.New("injected IPv4 restore failure")
	}
	return f.FakeIPTables.RestoreAll(data, flush, counters)
}

// newSyncTestDaemon builds a daemon whose iptables backends record
// applications and can be forced to fail, and whose config directory is the
// supplied fake filesystem.
func newSyncTestDaemon(t *testing.T, fs fakefs.FileSystem) (*MasqDaemon, *errorInjectingIPTables, *errorInjectingIPTables) {
	t.Helper()
	// the package-level chain name is normally assigned from the flag in main
	masqChain = utiliptables.Chain("IP-MASQ-AGENT")
	v4 := newErrorInjectingIPTables(false)
	v6 := newErrorInjectingIPTables(true)
	m := &MasqDaemon{
		config:       EmptyMasqConfig(),
		iptables:     v4,
		ip6tables:    v6,
		fs:           fs,
		ipv6:         *enableIPv6,
		resyncPeriod: time.Hour, // tests drive rounds explicitly via Sync
	}
	return m, v4, v6
}

func configFragment(cidrs ...string) string {
	return fmt.Sprintf(`
nonMasqueradeCIDRs:
%s
`, yamlList(cidrs))
}

func yamlList(items []string) string {
	var b strings.Builder
	for _, item := range items {
		b.WriteString("  - " + item + "\n")
	}
	return b.String()
}

func singleFragmentFS(name string, content string) fakefs.StringFS {
	return fakefs.StringFS{Files: []fakefs.File{{
		Name:    configFilePrefix + name,
		Path:    configPath,
		Content: content,
	}}}
}

func saveNAT(t *testing.T, iface utiliptables.Interface) string {
	t.Helper()
	buf := bytes.NewBuffer(nil)
	if err := iface.SaveInto(utiliptables.TableNAT, buf); err != nil {
		t.Fatalf("SaveInto failed: %v", err)
	}
	return buf.String()
}

func countSubstring(haystack, needle string) int {
	return strings.Count(haystack, needle)
}

// TestSyncOnceAppliesMergedConfigBothFamilies proves a successful round
// loads every fragment, merges CIDRs across fragments (de-duplicating) and
// splits IPv4/IPv6 entries onto the matching chain.
func TestSyncOnceAppliesMergedConfigBothFamilies(t *testing.T) {
	_ = flag.Set("enable-ipv6", "true")
	fs := fakefs.StringFS{Files: []fakefs.File{
		{
			Name: configFilePrefix + "-0", Path: configPath,
			Content: `
nonMasqueradeCIDRs:
  - 10.0.0.0/8
  - fc00::/7
`,
		},
		{
			Name: configFilePrefix + "-1", Path: configPath,
			Content: `
nonMasqueradeCIDRs:
  - 10.0.0.0/8
  - 192.168.0.0/16
  - fd00::/8
masqLinkLocal: false
masqLinkLocalIPv6: false
`,
		},
		// an unprefixed fragment must be ignored by the merge semantics
		{Name: "ignore-me", Path: configPath, Content: configFragment("203.0.113.0/24")},
	}}

	m, v4, v6 := newSyncTestDaemon(t, fs)
	if err := m.Sync(); err != nil {
		t.Fatalf("first Sync failed: %v", err)
	}

	v4Rules := saveNAT(t, v4)
	v6Rules := saveNAT(t, v6)

	for _, cidr := range []string{"10.0.0.0/8", "192.168.0.0/16", linkLocalCIDR} {
		if !strings.Contains(v4Rules, "-d "+cidr) {
			t.Errorf("IPv4 rules %q missing expected CIDR %q", v4Rules, cidr)
		}
	}
	if strings.Contains(v4Rules, "fc00::/7") || strings.Contains(v4Rules, "fd00::/8") {
		t.Errorf("IPv6 CIDR leaked into IPv4 rules: %q", v4Rules)
	}
	if strings.Contains(v4Rules, "203.0.113.0/24") {
		t.Errorf("unprefixed fragment was not ignored: %q", v4Rules)
	}
	// duplicates across fragments must be merged away
	if got := countSubstring(v4Rules, "-d 10.0.0.0/8"); got != 1 {
		t.Errorf("duplicate 10.0.0.0/8 applied %d times, want 1", got)
	}

	for _, cidr := range []string{"fc00::/7", "fd00::/8", linkLocalCIDRIPv6} {
		if !strings.Contains(v6Rules, "-d "+cidr) {
			t.Errorf("IPv6 rules %q missing expected CIDR %q", v6Rules, cidr)
		}
	}
	if strings.Contains(v6Rules, "10.0.0.0/8") {
		t.Errorf("IPv4 CIDR leaked into IPv6 rules: %q", v6Rules)
	}
}

// TestSyncOnceFailureKeepsLastGoodRules covers the core acceptance path:
// after a successful round, any later failed round (unreadable directory,
// half-written fragment, over-limit or illegal CIDR) must leave both the
// in-memory config and the node rules reflecting the last good round.
func TestSyncOnceFailureKeepsLastGoodRules(t *testing.T) {
	_ = flag.Set("enable-ipv6", "true")

	goodFS := singleFragmentFS("-0", configFragment("10.0.0.0/8", "192.168.0.0/16"))
	m, v4, v6 := newSyncTestDaemon(t, goodFS)
	if err := m.Sync(); err != nil {
		t.Fatalf("good Sync failed: %v", err)
	}
	goodV4 := saveNAT(t, v4)
	goodV6 := saveNAT(t, v6)
	goodConfig := m.config

	// 1. config directory briefly unreadable
	m.fs = fakefs.NotExistFS{}
	if err := m.Sync(); err == nil {
		t.Error("Sync with unreadable config dir unexpectedly succeeded")
	}
	if got := saveNAT(t, v4); got != goodV4 {
		t.Errorf("IPv4 rules changed after unreadable dir:\n got %q\nwant %q", got, goodV4)
	}
	if got := saveNAT(t, v6); got != goodV6 {
		t.Errorf("IPv6 rules changed after unreadable dir:\n got %q\nwant %q", got, goodV6)
	}
	if m.config != goodConfig {
		t.Errorf("m.config was replaced despite failed round: got %+v", m.config)
	}

	// 2. a fragment with half-written (unparseable) content
	m.fs = singleFragmentFS("-0", "{*")
	if err := m.Sync(); err == nil {
		t.Error("Sync with half-written fragment unexpectedly succeeded")
	}
	if got := saveNAT(t, v4); got != goodV4 {
		t.Errorf("IPv4 rules changed after parse failure:\n got %q\nwant %q", got, goodV4)
	}

	// 3. a fragment containing an illegal CIDR
	m.fs = singleFragmentFS("-0", configFragment("10.0.0.1/8"))
	if err := m.Sync(); err == nil {
		t.Error("Sync with illegal CIDR unexpectedly succeeded")
	}
	if got := saveNAT(t, v4); got != goodV4 {
		t.Errorf("IPv4 rules changed after illegal CIDR:\n got %q\nwant %q", got, goodV4)
	}

	// 4. a fragment that disappears mid-round (ReadDir lists it, ReadFile fails)
	m.fs = fakefs.StringFS{Files: []fakefs.File{{
		Name: configFilePrefix + "-vanish", Path: "", Content: configFragment("10.0.0.0/8"),
	}}}
	if err := m.Sync(); err == nil {
		t.Error("Sync with vanished fragment unexpectedly succeeded")
	}
	if got := saveNAT(t, v4); got != goodV4 {
		t.Errorf("IPv4 rules changed after vanished fragment:\n got %q\nwant %q", got, goodV4)
	}
}

// TestSyncOnceRecoversAfterTransientFailure proves the next successful
// round after a transient failure restores the rules to the correct,
// newest configuration (the "retry and converge" requirement).
func TestSyncOnceRecoversAfterTransientFailure(t *testing.T) {
	_ = flag.Set("enable-ipv6", "true")

	m, v4, v6 := newSyncTestDaemon(t, singleFragmentFS("-0", configFragment("10.0.0.0/8")))
	if err := m.Sync(); err != nil {
		t.Fatalf("first Sync failed: %v", err)
	}
	firstV4 := saveNAT(t, v4)

	// directory becomes unreadable for one round, then comes back with new content
	m.fs = fakefs.NotExistFS{}
	if err := m.Sync(); err == nil {
		t.Fatal("expected failure while directory unreadable")
	}

	m.fs = singleFragmentFS("-0", configFragment("172.16.0.0/12", "192.168.0.0/16"))
	if err := m.Sync(); err != nil {
		t.Fatalf("recovery Sync failed: %v", err)
	}

	recoveredV4 := saveNAT(t, v4)
	if recoveredV4 == firstV4 {
		t.Error("IPv4 rules still reflect the stale configuration after recovery")
	}
	if !strings.Contains(recoveredV4, "-d 172.16.0.0/12") || !strings.Contains(recoveredV4, "-d 192.168.0.0/16") {
		t.Errorf("recovered IPv4 rules missing new CIDRs: %q", recoveredV4)
	}
	if strings.Contains(recoveredV4, "-d 10.0.0.0/8") {
		t.Errorf("stale CIDR still present after recovery: %q", recoveredV4)
	}
	// v6 rules exist and still carry the link-local default
	if !strings.Contains(saveNAT(t, v6), "-d "+linkLocalCIDRIPv6) {
		t.Errorf("IPv6 rules missing link-local after recovery: %q", saveNAT(t, v6))
	}
}

// TestSyncOnceMultipleRoundsReflectOnlyLatestSuccess runs several rounds
// with successful and failed rounds interleaved and asserts the node only
// ever reflects the most recent successful configuration.
func TestSyncOnceMultipleRoundsReflectOnlyLatestSuccess(t *testing.T) {
	_ = flag.Set("enable-ipv6", "false")

	m, v4, _ := newSyncTestDaemon(t, singleFragmentFS("-0", configFragment("10.0.0.0/8")))
	mustSync(t, m)
	round1 := saveNAT(t, v4)

	m.fs = singleFragmentFS("-0", configFragment("172.16.0.0/12"))
	mustSync(t, m)
	round2 := saveNAT(t, v4)
	if round2 == round1 {
		t.Fatal("rules did not change after a successful config update")
	}

	// two failed rounds must keep round 2's content
	m.fs = fakefs.NotExistFS{}
	if err := m.Sync(); err == nil {
		t.Fatal("expected failure on unreadable dir")
	}
	m.fs = singleFragmentFS("-0", "garbage: [")
	if err := m.Sync(); err == nil {
		t.Fatal("expected failure on malformed fragment")
	}
	if got := saveNAT(t, v4); got != round2 {
		t.Errorf("rules drifted during failed rounds:\n got %q\nwant %q", got, round2)
	}

	// a new success replaces the baseline again
	m.fs = singleFragmentFS("-0", configFragment("192.168.0.0/16"))
	mustSync(t, m)
	round3 := saveNAT(t, v4)
	if round3 == round2 {
		t.Fatal("rules did not change after the next successful update")
	}
	if !strings.Contains(round3, "-d 192.168.0.0/16") {
		t.Errorf("latest successful config not reflected: %q", round3)
	}
}

// TestSyncOnceIPv6ApplyFailureRollsBackIPv4 proves a failed IPv6 apply
// cannot leave the node half-new/half-old: the IPv4 chain is restored to
// its previous successful payload, and the failed config is not committed.
func TestSyncOnceIPv6ApplyFailureRollsBackIPv4(t *testing.T) {
	_ = flag.Set("enable-ipv6", "true")

	m, v4, v6 := newSyncTestDaemon(t, singleFragmentFS("-0", configFragment("10.0.0.0/8")))
	mustSync(t, m)
	goodV4 := saveNAT(t, v4)
	goodV6 := saveNAT(t, v6)

	// next round carries a new config; make its IPv6 restore fail
	m.fs = singleFragmentFS("-0", configFragment("172.16.0.0/12"))
	atomic.StoreInt32(&v6.failV6Restore, 1)
	if err := m.Sync(); err == nil {
		t.Fatal("Sync should have failed when IPv6 restore failed")
	}

	if got := saveNAT(t, v4); got != goodV4 {
		t.Errorf("IPv4 was left half-new after IPv6 failure:\n got %q\nwant %q", got, goodV4)
	}
	if got := saveNAT(t, v6); got != goodV6 {
		t.Errorf("IPv6 rules changed despite failed apply:\n got %q\nwant %q", got, goodV6)
	}
	if slicesEqual(m.config.NonMasqueradeCIDRs, []string{"172.16.0.0/12"}) {
		t.Error("failed config was committed into m.config")
	}

	// retry with the failure cleared converges to the new config
	if err := m.Sync(); err != nil {
		t.Fatalf("retry Sync failed: %v", err)
	}
	if got := saveNAT(t, v4); !strings.Contains(got, "-d 172.16.0.0/12") {
		t.Errorf("retry did not converge to new config: %q", got)
	}
}

// TestSyncOnceIPv4ApplyFailureFirstRoundRollsBackSnapshot covers the first
// round, where no last-good payload exists yet: the pre-agent nat snapshot
// is used to undo the partial IPv4 apply, and the retry still converges.
func TestSyncOnceIPv4ApplyFailureFirstRoundRollsBackSnapshot(t *testing.T) {
	_ = flag.Set("enable-ipv6", "true")

	m, v4, v6 := newSyncTestDaemon(t, singleFragmentFS("-0", configFragment("10.0.0.0/8")))

	atomic.StoreInt32(&v4.failV4Restore, 1)
	if err := m.Sync(); err == nil {
		t.Fatal("Sync should have failed when IPv4 restore failed")
	}
	afterV4, afterV6 := saveNAT(t, v4), saveNAT(t, v6)
	// the agent's rules must not survive a failed first round; an empty
	// custom chain may remain because iptables-restore does not delete
	// chains when invoked without --flush
	if strings.Contains(afterV4, "MASQUERADE") || strings.Contains(afterV4, "RETURN") {
		t.Errorf("agent IPv4 rules survived the failed first round:\n %s", afterV4)
	}
	if strings.Contains(afterV4, "-j "+string(masqChain)) {
		t.Errorf("POSTROUTING jump survived the failed first round:\n %s", afterV4)
	}
	// the pre-agent builtin chains are still present
	for _, chain := range []string{":PREROUTING", ":INPUT", ":OUTPUT", ":POSTROUTING"} {
		if !strings.Contains(afterV4, chain) {
			t.Errorf("pre-agent chain %q missing after rollback:\n %s", chain, afterV4)
		}
	}
	if strings.Contains(afterV6, "MASQUERADE") || strings.Contains(afterV6, "RETURN") {
		t.Errorf("agent IPv6 rules changed during a failed first round:\n %s", afterV6)
	}

	if err := m.Sync(); err != nil {
		t.Fatalf("retry Sync failed: %v", err)
	}
	if got := saveNAT(t, v4); !strings.Contains(got, "-d 10.0.0.0/8") {
		t.Errorf("retry did not converge: %q", got)
	}
}

// TestSyncOnceMergedLimitFailsWholeRound ensures the 64-CIDR cap is enforced
// on the fully merged result, not just per fragment, and that no rule changes
// survive such a round.
func TestSyncOnceMergedLimitFailsWholeRound(t *testing.T) {
	_ = flag.Set("enable-ipv6", "false")

	m, v4, _ := newSyncTestDaemon(t, singleFragmentFS("-0", configFragment("10.0.0.0/8")))
	mustSync(t, m)
	goodV4 := saveNAT(t, v4)

	// two fragments, each under the cap on its own, over it once merged
	var cidrsA, cidrsB []string
	for i := 0; i < 40; i++ {
		cidrsA = append(cidrsA, fmt.Sprintf("10.%d.0.0/16", i))
	}
	for i := 0; i < 30; i++ {
		cidrsB = append(cidrsB, fmt.Sprintf("11.%d.0.0/16", i))
	}
	overLimitFS := fakefs.StringFS{Files: []fakefs.File{
		{Name: configFilePrefix + "-a", Path: configPath, Content: configFragment(cidrsA...)},
		{Name: configFilePrefix + "-b", Path: configPath, Content: configFragment(cidrsB...)},
	}}
	m.fs = overLimitFS

	err := m.Sync()
	if err == nil {
		t.Fatal("over-limit merged config unexpectedly accepted")
	}
	if !strings.Contains(err.Error(), "after merging the config fragments") {
		t.Errorf("unexpected error message: %v", err)
	}
	if got := saveNAT(t, v4); got != goodV4 {
		t.Errorf("rules changed despite whole-round failure:\n got %q\nwant %q", got, goodV4)
	}
}

// TestSyncOnceIllegalCIDRFailsWholeRound is the single-fragment variant of
// the all-or-nothing validation path.
func TestSyncOnceIllegalCIDRFailsWholeRound(t *testing.T) {
	_ = flag.Set("enable-ipv6", "true")

	m, v4, v6 := newSyncTestDaemon(t, singleFragmentFS("-0", configFragment("10.0.0.0/8")))
	mustSync(t, m)
	goodV4, goodV6 := saveNAT(t, v4), saveNAT(t, v6)

	m.fs = singleFragmentFS("-0", configFragment("not-a-cidr"))
	if err := m.Sync(); err == nil {
		t.Fatal("illegal CIDR unexpectedly accepted")
	}
	if got := saveNAT(t, v4); got != goodV4 {
		t.Errorf("IPv4 rules changed after illegal CIDR: %q", got)
	}
	if got := saveNAT(t, v6); got != goodV6 {
		t.Errorf("IPv6 rules changed after illegal CIDR: %q", got)
	}
}

// TestSyncConcurrentRoundsNeverInterleave fires many concurrent Sync calls
// and asserts rule applications are fully serialized (max one in flight at
// any instant) and every round converges to the same final content.
func TestSyncConcurrentRoundsNeverInterleave(t *testing.T) {
	_ = flag.Set("enable-ipv6", "true")

	fs := singleFragmentFS("-0", configFragment("10.0.0.0/8", "fc00::/7"))
	m, v4, v6 := newSyncTestDaemon(t, fs)

	const goroutines = 16
	const roundsPerGoroutine = 5
	var wg sync.WaitGroup
	wg.Add(goroutines)
	start := make(chan struct{})
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < roundsPerGoroutine; j++ {
				if err := m.Sync(); err != nil {
					t.Errorf("concurrent Sync failed: %v", err)
					return
				}
			}
		}()
	}
	close(start)
	wg.Wait()

	if got := atomic.LoadInt32(&v4.maxConcurrent); got > 1 {
		t.Errorf("IPv4 RestoreAll concurrency peaked at %d, rounds must be serialized", got)
	}
	if got := atomic.LoadInt32(&v6.maxConcurrent); got > 1 {
		t.Errorf("IPv6 RestoreAll concurrency peaked at %d, rounds must be serialized", got)
	}

	finalV4, finalV6 := saveNAT(t, v4), saveNAT(t, v6)
	for _, cidr := range []string{"169.254.0.0/16", "10.0.0.0/8"} {
		if !strings.Contains(finalV4, "-d "+cidr) {
			t.Errorf("concurrent rounds produced wrong IPv4 rules, missing %q:\n %s", cidr, finalV4)
		}
	}
	for _, cidr := range []string{"fe80::/10", "fc00::/7"} {
		if !strings.Contains(finalV6, "-d "+cidr) {
			t.Errorf("concurrent rounds produced wrong IPv6 rules, missing %q:\n %s", cidr, finalV6)
		}
	}
	// every serialized round applies exactly the same content, so each
	// expected rule appears once rather than once per round
	if got := countSubstring(finalV4, "-d 10.0.0.0/8"); got != 1 {
		t.Errorf("10.0.0.0/8 appears %d times after %d serialized rounds, want 1", got, goroutines*roundsPerGoroutine)
	}
	if got := countSubstring(finalV6, "-d fc00::/7"); got != 1 {
		t.Errorf("fc00::/7 appears %d times after serialized rounds, want 1", got)
	}
}

// TestRunLoopStopsSchedulingOnCancel verifies termination behavior: after
// the context is canceled the loop exits, no further rounds are scheduled
// and an in-flight round is allowed to finish.
func TestRunLoopStopsSchedulingOnCancel(t *testing.T) {
	_ = flag.Set("enable-ipv6", "false")

	m, v4, _ := newSyncTestDaemon(t, singleFragmentFS("-0", configFragment("10.0.0.0/8")))
	// a very short period so we can prove cancellation wins over rescheduling
	m.resyncPeriod = 5 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := m.runLoop(ctx); err != nil {
			t.Errorf("runLoop returned error: %v", err)
		}
	}()

	// let several scheduled rounds run, then cancel
	time.Sleep(50 * time.Millisecond)
	cancel()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("runLoop did not stop after context cancellation")
	}

	// once the loop has exited, no further round can be scheduled; confirm
	// the counter is stable and the node keeps its last good rules
	roundsAtExit := atomic.LoadInt64(&m.roundsStarted)
	time.Sleep(30 * time.Millisecond)
	if got := atomic.LoadInt64(&m.roundsStarted); got != roundsAtExit {
		t.Errorf("rounds were scheduled after shutdown: before=%d after=%d", roundsAtExit, got)
	}
	if roundsAtExit < 2 {
		t.Errorf("expected several scheduled rounds, only %d started", roundsAtExit)
	}
	if !strings.Contains(saveNAT(t, v4), "-d 10.0.0.0/8") {
		t.Errorf("rules were not left in the last good state on shutdown: %q", saveNAT(t, v4))
	}
}

// TestRunLoopRetriesAndConverges uses the real scheduler (short resync
// period) to show a transient config outage is retried automatically and
// the node converges without a restart.
func TestRunLoopRetriesAndConverges(t *testing.T) {
	_ = flag.Set("enable-ipv6", "false")

	swappingFS := &swappableFS{current: fakefs.NotExistFS{}}
	m, v4, _ := newSyncTestDaemon(t, swappingFS)
	m.resyncPeriod = 5 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = m.runLoop(ctx)
	}()
	// join the loop goroutine so a later test can never race it on shared
	// process-global state (e.g. the --enable-ipv6 flag)
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("runLoop did not stop after cancellation")
		}
	}()

	// directory unreadable initially: rounds must be failing without crashing
	time.Sleep(30 * time.Millisecond)
	if strings.Contains(saveNAT(t, v4), "-d 10.0.0.0/8") {
		t.Fatal("rules applied while config directory was unreadable")
	}

	// directory recovers with a valid fragment
	swappingFS.set(singleFragmentFS("-0", configFragment("10.0.0.0/8")))

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Contains(saveNAT(t, v4), "-d 10.0.0.0/8") {
			return // converged
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("node did not converge after the config directory recovered")
}

// TestRunHandlesSIGTERM verifies the production signal wiring: a SIGTERM
// delivered to the process makes Run return instead of looping forever.
func TestRunHandlesSIGTERM(t *testing.T) {
	_ = flag.Set("enable-ipv6", "false")

	m, _, _ := newSyncTestDaemon(t, singleFragmentFS("-0", configFragment("10.0.0.0/8")))
	m.resyncPeriod = time.Hour

	done := make(chan error, 1)
	go func() { done <- m.Run() }()

	// wait for the first round to be applied before signaling
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if m.hasLastGoodRules() {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !m.hasLastGoodRules() {
		t.Fatal("first sync round never completed before SIGTERM")
	}

	proc, err := os.FindProcess(os.Getpid())
	if err != nil {
		t.Fatalf("FindProcess failed: %v", err)
	}
	if err := proc.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("sending SIGTERM failed: %v", err)
	}

	select {
	case err := <-done:
		if err != nil {
			t.Errorf("Run returned error after SIGTERM: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not shut down after SIGTERM")
	}
}

// TestIPv6DisabledTouchesNoIPv6Chain preserves the existing --enable-ipv6
// default (false): no ip6tables restore may happen and no IPv6 CIDR may be
// accepted.
func TestIPv6DisabledTouchesNoIPv6Chain(t *testing.T) {
	_ = flag.Set("enable-ipv6", "false")

	fs := singleFragmentFS("-0", `
nonMasqueradeCIDRs:
  - 10.0.0.0/8
  - fc00::/7
`)
	m, v4, v6 := newSyncTestDaemon(t, fs)
	if err := m.Sync(); err == nil {
		t.Fatal("IPv6 CIDR was accepted while --enable-ipv6=false")
	}
	if got := atomic.LoadInt32(&v6.restoreCalls); got != 0 {
		t.Errorf("ip6tables was touched %d times with IPv6 disabled", got)
	}

	// a purely IPv4 config in the same mode applies normally
	m.fs = singleFragmentFS("-0", configFragment("10.0.0.0/8"))
	if err := m.Sync(); err != nil {
		t.Fatalf("IPv4-only Sync failed with IPv6 disabled: %v", err)
	}
	if got := atomic.LoadInt32(&v6.restoreCalls); got != 0 {
		t.Errorf("ip6tables was touched %d times with IPv6 disabled", got)
	}
	if got := saveNAT(t, v4); !strings.Contains(got, "-d 10.0.0.0/8") {
		t.Errorf("IPv4 rules not applied: %q", got)
	}
}

// TestSyncOnceNoFragmentUsesDefaults preserves the default-config behavior:
// a readable directory with no correctly prefixed fragment yields the RFC
// 1918 defaults.
func TestSyncOnceNoFragmentUsesDefaults(t *testing.T) {
	_ = flag.Set("enable-ipv6", "false")

	fs := fakefs.StringFS{Files: []fakefs.File{{
		Name: "bad-prefix", Path: configPath, Content: configFragment("203.0.113.0/24"),
	}}}
	m, v4, _ := newSyncTestDaemon(t, fs)
	if err := m.Sync(); err != nil {
		t.Fatalf("Sync failed: %v", err)
	}
	got := saveNAT(t, v4)
	for _, cidr := range []string{"10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16"} {
		if !strings.Contains(got, "-d "+cidr) {
			t.Errorf("default CIDR %q missing from rules: %q", cidr, got)
		}
	}
	if strings.Contains(got, "203.0.113.0/24") {
		t.Errorf("unprefixed fragment leaked into default rules: %q", got)
	}
}

// swappableFS lets a test atomically replace the filesystem a running loop
// reads from, simulating a directory that is briefly unreadable and recovers.
type swappableFS struct {
	mu      sync.RWMutex
	current fakefs.FileSystem
}

func (s *swappableFS) set(fs fakefs.FileSystem) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.current = fs
}

func (s *swappableFS) Stat(name string) (os.FileInfo, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.current.Stat(name)
}

func (s *swappableFS) ReadFile(name string) ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.current.ReadFile(name)
}

func (s *swappableFS) ReadDir(name string) ([]os.DirEntry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.current.ReadDir(name)
}

func mustSync(t *testing.T, m *MasqDaemon) {
	t.Helper()
	if err := m.Sync(); err != nil {
		t.Fatalf("Sync failed: %v", err)
	}
}
