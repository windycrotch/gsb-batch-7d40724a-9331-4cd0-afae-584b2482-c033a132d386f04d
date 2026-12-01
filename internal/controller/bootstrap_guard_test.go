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
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/casdoor/casdoor-operator/internal/casdoor"
)

func TestBootstrapGuardBackoffSpacingAndPasswordChange(t *testing.T) {
	guard := newBootstrapGuard()
	base := time.Unix(1700000000, 0)
	now := base
	wrongPassword := errors.New("sign in as built-in/admin: password or code is incorrect")

	if wait, allowed := guard.Acquire("ns/cd", "fingerprint-1", now); !allowed || wait != 0 {
		t.Fatalf("first acquire should be allowed immediately, got wait=%v allowed=%v", wait, allowed)
	}
	guard.Finish("ns/cd", "fingerprint-1", now, wrongPassword, bootstrapRetryPeriod, bootstrapUnreachableRetryPeriod)

	// The same wrong password must stay throttled for the full bootstrapRetryPeriod.
	now = base.Add(bootstrapRetryPeriod - time.Second)
	if wait, allowed := guard.Acquire("ns/cd", "fingerprint-1", now); allowed {
		t.Fatal("acquire inside the backoff window must be denied")
	} else if wait <= 0 || wait > time.Second {
		t.Fatalf("expected roughly 1s remaining wait, got %v", wait)
	}

	// Once the period elapses, the slow retry is allowed.
	now = base.Add(bootstrapRetryPeriod)
	if _, allowed := guard.Acquire("ns/cd", "fingerprint-1", now); !allowed {
		t.Fatal("acquire after the backoff must be allowed")
	}
	guard.Finish("ns/cd", "fingerprint-1", now, nil, bootstrapRetryPeriod, bootstrapUnreachableRetryPeriod)

	// A corrected password (new fingerprint) bypasses an armed backoff immediately.
	guard.Acquire("ns/cd-2", "old-password", base)
	guard.Finish("ns/cd-2", "old-password", base, wrongPassword, bootstrapRetryPeriod, bootstrapUnreachableRetryPeriod)
	now = base.Add(time.Second)
	if _, allowed := guard.Acquire("ns/cd-2", "new-password", now); !allowed {
		t.Fatal("a changed admin password must reset the backoff and allow immediate retry")
	}
}

func TestBootstrapGuardTransientFailureUsesShortBackoff(t *testing.T) {
	guard := newBootstrapGuard()
	base := time.Unix(1700000000, 0)
	unreachable := &casdoor.HTTPError{Method: "POST", Path: "/api/login", StatusCode: 503, Body: "unavailable"}

	guard.Acquire("ns/cd", "fp", base)
	guard.Finish("ns/cd", "fp", base, unreachable, bootstrapRetryPeriod, bootstrapUnreachableRetryPeriod)

	now := base.Add(bootstrapUnreachableRetryPeriod - time.Millisecond)
	if _, allowed := guard.Acquire("ns/cd", "fp", now); allowed {
		t.Fatal("transient failure should use the short unreachable backoff")
	}
	now = base.Add(bootstrapUnreachableRetryPeriod)
	if _, allowed := guard.Acquire("ns/cd", "fp", now); !allowed {
		t.Fatal("transient backoff should expire after bootstrapUnreachableRetryPeriod")
	}
}

func TestBootstrapGuardSingleWinnerUnderConcurrentAcquire(t *testing.T) {
	guard := newBootstrapGuard()
	const goroutines = 64

	var winners int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if _, allowed := guard.Acquire("ns/cd", "fp", time.Now()); allowed {
				atomic.AddInt32(&winners, 1)
			}
		}()
	}
	close(start)
	wg.Wait()

	if winners != 1 {
		t.Fatalf("exactly one concurrent bootstrap acquire must win, got %d", winners)
	}

	// While the winner is in flight, further acquires are rejected as duplicates.
	if _, allowed := guard.Acquire("ns/cd", "fp", time.Now()); allowed {
		t.Fatal("acquire while a bootstrap is in flight must be denied")
	}
}
