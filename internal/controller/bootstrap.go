// Copyright 2026 The Casdoor Authors. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package controller

import (
	"sync"
	"time"

	"github.com/casdoor/casdoor-operator/internal/casdoor"
)

// bootstrapGuard limits how often the operator signs in as built-in/admin for a Casdoor
// instance. Casdoor locks the administrator account after a handful of wrong passwords, so
// event-driven reconciles (status updates, owned deployment events, secret watches) must not
// turn into a login storm. The guard also notices a corrected admin password: when the password
// fingerprint changes, the backoff is discarded and the next reconcile signs in immediately.
type bootstrapGuard struct {
	mu     sync.Mutex
	states map[string]*bootstrapState
}

type bootstrapState struct {
	// fingerprint identifies the admin password value that was last attempted.
	fingerprint string
	// inFlight is true while a bootstrap attempt for this instance is running.
	inFlight bool
	// nextRetry is the earliest time another attempt with the same fingerprint is allowed.
	nextRetry time.Time
}

func newBootstrapGuard() *bootstrapGuard {
	return &bootstrapGuard{states: map[string]*bootstrapState{}}
}

// Acquire returns (wait, false) when an attempt must be postponed. When the caller may attempt
// bootstrap now it returns (0, true) and marks the attempt in flight; the caller must then call
// Finish exactly once. A changed fingerprint resets the previous backoff so a corrected password
// is tried without waiting.
func (g *bootstrapGuard) Acquire(key string, fingerprint string, now time.Time) (time.Duration, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()

	state := g.states[key]
	if state == nil {
		state = &bootstrapState{}
		g.states[key] = state
	}
	if state.inFlight {
		// A concurrent reconcile is already bootstrapping this instance; do not duplicate it.
		return bootstrapUnreachableRetryPeriod, false
	}
	if state.fingerprint != fingerprint {
		state.fingerprint = fingerprint
		state.nextRetry = time.Time{}
	}
	if now.Before(state.nextRetry) {
		return state.nextRetry.Sub(now), false
	}
	state.inFlight = true
	return 0, true
}

// Finish records the outcome of an acquired attempt and arms the appropriate backoff. A nil
// error clears the state so a later missing credentials secret (for example after the Secret was
// deleted) can be bootstrapped again immediately.
func (g *bootstrapGuard) Finish(key string, fingerprint string, now time.Time, err error, authBackoff, unreachableBackoff time.Duration) {
	g.mu.Lock()
	defer g.mu.Unlock()

	state := g.states[key]
	if state == nil {
		state = &bootstrapState{}
		g.states[key] = state
	}
	state.inFlight = false
	state.fingerprint = fingerprint
	if err == nil {
		delete(g.states, key)
		return
	}
	if casdoor.IsUnreachable(err) {
		state.nextRetry = now.Add(unreachableBackoff)
	} else {
		// A rejected login (wrong admin password) is the lockout hazard: retry no sooner than
		// bootstrapRetryPeriod so the account is never driven to the lock threshold.
		state.nextRetry = now.Add(authBackoff)
	}
}
