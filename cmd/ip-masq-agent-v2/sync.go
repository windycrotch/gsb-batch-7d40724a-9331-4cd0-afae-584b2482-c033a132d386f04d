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
	"fmt"
	"os/signal"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"k8s.io/klog/v2"
	utiliptables "k8s.io/kubernetes/pkg/util/iptables"
)

// Run starts the resync loop and blocks until the daemon is asked to stop.
//
// A sync round is a single convergent unit: a complete configuration is
// loaded first, and only then are the IPv4 and IPv6 chains replaced. If any
// step fails, the node keeps the rules of the previous successful round and
// the failed round is retried on the next tick. A round that is in progress
// when a termination signal arrives is allowed to finish, after which the
// loop exits without scheduling another round.
func (m *MasqDaemon) Run() error {
	// SIGTERM is what Kubernetes sends on pod shutdown; SIGINT is useful
	// when running the agent interactively.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	return m.runLoop(ctx)
}

// runLoop drives sync rounds on the resync interval until ctx is canceled.
// It is split out from Run so the shutdown behavior can be exercised in
// tests without sending real process signals.
func (m *MasqDaemon) runLoop(ctx context.Context) error {
	ticker := time.NewTicker(m.resyncPeriod)
	defer ticker.Stop()

	for {
		// Run the first round immediately, then reconfigure/heal from any
		// rule decay on every resync tick. Checking ctx before each round
		// means a shutdown that arrives during a round's sleep is honored
		// before another round starts.
		select {
		case <-ctx.Done():
			klog.Info("shutdown requested, stopping resync scheduling")
			return nil
		default:
		}
		atomic.AddInt64(&m.roundsStarted, 1)
		if err := m.Sync(); err != nil {
			// A failed round is not fatal: the previous good configuration
			// stays in effect and the next round retries it.
			klog.Errorf("sync round failed, keeping the last successfully applied rules: %v", err)
		}

		select {
		case <-ctx.Done():
			klog.Info("shutdown requested, stopping resync scheduling")
			return nil
		case <-ticker.C:
		}
	}
}

// hasLastGoodRules reports whether at least one round has completed and
// last-good rule payloads are available. Safe for concurrent callers.
func (m *MasqDaemon) hasLastGoodRules() bool {
	m.lastGoodMu.RLock()
	defer m.lastGoodMu.RUnlock()
	return m.lastGoodV4 != nil
}

// Sync performs one convergent sync round. It is safe to call concurrently:
// rounds are serialized so two rounds can never interleave writes to the
// same chain.
func (m *MasqDaemon) Sync() error {
	m.syncMu.Lock()
	defer m.syncMu.Unlock()
	return m.syncOnce()
}

// syncOnce must be called with syncMu held.
//
// The ordering is deliberately all-or-nothing:
//  1. Load and fully merge/validate the new configuration. A failure here
//     happens before any rule is touched, so the node keeps its current
//     rules automatically.
//  2. Render both the IPv4 and IPv6 iptables-restore payloads from the new
//     configuration. Rendering is pure computation.
//  3. Replace the IPv4 chain and then the IPv6 chain. If the IPv6 apply
//     fails, roll the IPv4 chain back to the previously applied payload
//     (or the pre-agent snapshot on the first round) so the node is never
//     left half-new/half-old.
//
// Only when every step succeeds is m.config and the last-good payload set
// replaced, making the new configuration the baseline that future failed
// rounds fall back to.
func (m *MasqDaemon) syncOnce() error {
	// Step 1: build a complete new configuration without mutating m.config.
	newConfig, err := m.loadConfig()
	if err != nil {
		return err
	}

	// Step 2: render both families before touching any rule.
	v4Payload := buildMasqRulesIPv4(newConfig)
	var v6Payload []byte
	if m.ipv6 {
		v6Payload = buildMasqRulesIPv6(newConfig)
	}

	// Remember the rules that predate the agent, once, so the very first
	// failed round can also be rolled back.
	if err := m.captureInitialRules(); err != nil {
		return err
	}

	// Step 3a: apply IPv4.
	if err := m.applyMasqRulesIPv4(v4Payload); err != nil {
		if rbErr := m.rollbackRules(); rbErr != nil {
			klog.Errorf("failed to roll back rules after an IPv4 apply failure: %v", rbErr)
		}
		return err
	}

	// Step 3b: apply IPv6 and roll back IPv4 on failure.
	if m.ipv6 {
		if err := m.applyMasqRulesIPv6(v6Payload); err != nil {
			if rbErr := m.rollbackRules(); rbErr != nil {
				klog.Errorf("failed to roll back rules after an IPv6 apply failure: %v", rbErr)
			}
			return err
		}
	}

	// Both families are now on the new configuration; commit it as the
	// last-known-good state.
	m.lastGoodMu.Lock()
	m.lastGoodV4 = v4Payload
	m.lastGoodV6 = v6Payload
	m.lastGoodMu.Unlock()
	m.config = newConfig
	return nil
}

// loadConfig reads and merges every config fragment into a complete new
// MasqConfig. It never mutates daemon state: on success the caller decides
// when the returned configuration becomes the active one.
func (m *MasqDaemon) loadConfig() (*MasqConfig, error) {
	c := EmptyMasqConfig()

	files, err := m.fs.ReadDir(configPath)
	if err != nil {
		return nil, err
	}

	var configAdded bool
	for _, file := range files {
		if !strings.HasPrefix(file.Name(), configFilePrefix) {
			continue
		}
		klog.V(2).Infof("syncing config file %q at %q", file.Name(), configPath)
		raw, err := m.fs.ReadFile(filepath.Join(configPath, file.Name()))
		if err != nil {
			return nil, err
		}

		fragment, err := parseConfigFragment(file.Name(), raw)
		if err != nil {
			return nil, err
		}

		c.merge(fragment)
		configAdded = true
	}

	if !configAdded {
		// no valid config files found, use defaults
		c = DefaultMasqConfig()
		klog.V(2).Infof("no valid config files found at %q, using default values", configPath)
	}

	// Enforce the cap on the fully merged configuration: when many
	// fragments are combined the total can exceed the per-fragment cap
	// checked in validate, and such a round must fail wholesale.
	if n := len(c.NonMasqueradeCIDRs); n > maxNonMasqueradeCIDRs {
		return nil, fmt.Errorf("the daemon can only accept up to %d CIDRs (excluding link-local) after merging the config fragments, but got %d CIDRs (excluding link local)", maxNonMasqueradeCIDRs, n)
	}

	return c, nil
}

// captureInitialRules snapshots each family's nat table once, before the
// agent has applied any rule of its own. The snapshot is the rollback
// target for a failed first round.
func (m *MasqDaemon) captureInitialRules() error {
	m.snapshotMu.Lock()
	defer m.snapshotMu.Unlock()

	if len(m.initialV4) == 0 {
		buf := bytes.NewBuffer(nil)
		if err := m.iptables.SaveInto(utiliptables.TableNAT, buf); err != nil {
			return err
		}
		m.initialV4 = buf.Bytes()
	}

	if m.ipv6 && len(m.initialV6) == 0 {
		buf := bytes.NewBuffer(nil)
		if err := m.ip6tables.SaveInto(utiliptables.TableNAT, buf); err != nil {
			return err
		}
		m.initialV6 = buf.Bytes()
	}
	return nil
}

// rollbackRules restores the last successfully applied payload for each
// family, falling back to the pre-agent snapshot on the first round. A
// family without any rollback target is left untouched.
func (m *MasqDaemon) rollbackRules() error {
	m.lastGoodMu.RLock()
	goodV4, goodV6 := m.lastGoodV4, m.lastGoodV6
	m.lastGoodMu.RUnlock()

	var errs []error
	payload := goodV4
	if payload == nil {
		m.snapshotMu.Lock()
		payload = m.initialV4
		m.snapshotMu.Unlock()
	}
	if payload != nil {
		if err := m.iptables.RestoreAll(payload, utiliptables.NoFlushTables, utiliptables.NoRestoreCounters); err != nil {
			errs = append(errs, err)
		}
	}

	if m.ipv6 {
		payload = goodV6
		if payload == nil {
			m.snapshotMu.Lock()
			payload = m.initialV6
			m.snapshotMu.Unlock()
		}
		if payload != nil {
			if err := m.ip6tables.RestoreAll(payload, utiliptables.NoFlushTables, utiliptables.NoRestoreCounters); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}
