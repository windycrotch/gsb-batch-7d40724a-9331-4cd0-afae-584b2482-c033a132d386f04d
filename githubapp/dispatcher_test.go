// Copyright 2019 Palantir Technologies, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package githubapp

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha1"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

const (
	testHookSecret = "secrethooksecret"
)

func TestEventDispatcher(t *testing.T) {
	tests := map[string]struct {
		Handler TestEventHandler
		Options []DispatcherOption
		Event   string
		Invalid bool

		ResponseCode int
		ResponseBody string
		CallCount    int
	}{
		"unhandledEvent": {
			Handler: TestEventHandler{
				Types: []string{"pull_request"},
			},
			Event:        "issue_comment",
			ResponseCode: 202,
		},
		"pingIsHandled": {
			Handler: TestEventHandler{
				Types: []string{"pull_request"},
			},
			Event:        "ping",
			ResponseCode: 200,
		},
		"callsRegisteredHandler": {
			Handler: TestEventHandler{
				Types: []string{"pull_request"},
			},
			Event:        "pull_request",
			ResponseCode: 200,
			CallCount:    1,
		},
		"defaultErrorHandlerReturns500OnError": {
			Handler: TestEventHandler{
				Types: []string{"pull_request"},
				Fn: func(ctx context.Context, eventType, deliveryID string, payload []byte) error {
					return errors.New("handler failure")
				},
			},
			Event:        "pull_request",
			ResponseCode: 500,
			ResponseBody: "Internal Server Error\n",
			CallCount:    1,
		},
		"defaultErrorHandlerReturns400OnInvalid": {
			Handler: TestEventHandler{
				Types: []string{"pull_request"},
			},
			Event:        "pull_request",
			Invalid:      true,
			ResponseCode: 400,
			ResponseBody: "Invalid webhook headers or payload\n",
		},
		"callsCustomErrorCallback": {
			Handler: TestEventHandler{
				Types: []string{"pull_request"},
				Fn: func(ctx context.Context, eventType, deliveryID string, payload []byte) error {
					return errors.New("handler failure")
				},
			},
			Options: []DispatcherOption{
				WithErrorCallback(func(w http.ResponseWriter, r *http.Request, err error) {
					http.Error(w, "Already processed this pull request!", 409)
				}),
			},
			Event:        "pull_request",
			ResponseCode: 409,
			ResponseBody: "Already processed this pull request!\n",
			CallCount:    1,
		},
		"callsCustomResponseCallbackHandled": {
			Handler: TestEventHandler{
				Types: []string{"pull_request"},
			},
			Options: []DispatcherOption{
				WithResponseCallback(func(w http.ResponseWriter, r *http.Request, event string, handled bool) {
					if handled {
						http.Error(w, fmt.Sprintf("Created an entry for the %s event!", event), 201)
					} else {
						http.Error(w, fmt.Sprintf("No handler for the %s event!", event), 404)
					}
				}),
			},
			Event:        "pull_request",
			ResponseCode: 201,
			ResponseBody: "Created an entry for the pull_request event!\n",
			CallCount:    1,
		},
		"callsCustomResponseCallbackNotHandled": {
			Handler: TestEventHandler{
				Types: []string{"pull_request"},
			},
			Options: []DispatcherOption{
				WithResponseCallback(func(w http.ResponseWriter, r *http.Request, event string, handled bool) {
					if handled {
						http.Error(w, fmt.Sprintf("Created an entry for the %s event!", event), 201)
					} else {
						http.Error(w, fmt.Sprintf("No handler for the %s event!", event), 404)
					}
				}),
			},
			Event:        "issue_comment",
			ResponseCode: 404,
			ResponseBody: "No handler for the issue_comment event!\n",
		},
		"callsHandlerResponder": {
			Handler: TestEventHandler{
				Types: []string{"pull_request"},
				Fn: func(ctx context.Context, eventType, deliveryID string, payload []byte) error {
					SetResponder(ctx, func(w http.ResponseWriter, r *http.Request) {
						http.Error(w, "I'm a teapot!", 418)
					})
					return nil
				},
			},
			Event:        "pull_request",
			ResponseCode: 418,
			ResponseBody: "I'm a teapot!\n",
			CallCount:    1,
		},
	}

	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			h := test.Handler
			d := NewEventDispatcher([]EventHandler{&h}, testHookSecret, test.Options...)

			req := newHookRequest(test.Event, name, !test.Invalid)
			res := httptest.NewRecorder()
			d.ServeHTTP(res, req)

			if test.ResponseCode != res.Code {
				t.Errorf("incorrect response code: expected %d, actual %d", test.ResponseCode, res.Code)
			}
			if test.ResponseBody != res.Body.String() {
				t.Errorf("incorrect response body:\nexpected: %q\n  actual: %q", test.ResponseBody, res.Body.String())
			}
			if test.CallCount != h.Count {
				t.Errorf("incorrect call count: expected %d, actual %d", test.CallCount, h.Count)
			}
		})
	}
}

func TestSetAndGetResponder(t *testing.T) {
	t.Run("setPanicsOutsideOfDispatcher", func(t *testing.T) {
		defer func() {
			if err := recover(); err == nil {
				t.Errorf("expected SetResponder to panic, but it did not!")
			}
		}()

		ctx := context.Background()
		SetResponder(ctx, func(w http.ResponseWriter, r *http.Request) {})
	})
}

// blockingHandler holds every Handle call until Release is called, counting
// calls and recording delivery IDs. Block and Release may be reused.
type blockingHandler struct {
	mu      sync.Mutex
	cond    *sync.Cond
	blocked bool
	calls   int
	ids     []string
	err     error
}

func (h *blockingHandler) Handles() []string { return []string{"pull_request"} }

func (h *blockingHandler) Handle(ctx context.Context, eventType, deliveryID string, payload []byte) error {
	h.mu.Lock()
	h.calls++
	h.ids = append(h.ids, deliveryID)
	blocked := h.blocked
	h.mu.Unlock()

	if blocked {
		h.mu.Lock()
		for h.blocked {
			h.cond.Wait()
		}
		h.mu.Unlock()
	}
	return h.err
}

// Block makes every subsequent Handle call wait until Release is called.
func (h *blockingHandler) Block() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.cond == nil {
		h.cond = sync.NewCond(&h.mu)
	}
	h.blocked = true
}

// Release unblocks waiting Handle calls.
func (h *blockingHandler) Release() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.cond == nil {
		h.cond = sync.NewCond(&h.mu)
	}
	h.blocked = false
	h.cond.Broadcast()
}

func (h *blockingHandler) CallCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.calls
}

func TestEventDispatcherSchedulerResponses(t *testing.T) {
	const timeout = 5 * time.Second

	t.Run("syncModePreservesStatusCodes", func(t *testing.T) {
		// Synchronous semantics must be unchanged: handler errors -> 500,
		// unregistered events -> 202, ping -> 200.
		h := TestEventHandler{
			Types: []string{"pull_request"},
			Fn: func(ctx context.Context, eventType, deliveryID string, payload []byte) error {
				return errors.New("handler failure")
			},
		}
		d := NewEventDispatcher([]EventHandler{&h}, testHookSecret)

		res := httptest.NewRecorder()
		d.ServeHTTP(res, newHookRequest("pull_request", "sync-err", true))
		if res.Code != http.StatusInternalServerError {
			t.Errorf("sync handler error: expected 500, got %d", res.Code)
		}

		res = httptest.NewRecorder()
		d.ServeHTTP(res, newHookRequest("issue_comment", "sync-unhandled", true))
		if res.Code != http.StatusAccepted {
			t.Errorf("unregistered event: expected 202, got %d", res.Code)
		}

		res = httptest.NewRecorder()
		d.ServeHTTP(res, newHookRequest("ping", "sync-ping", true))
		if res.Code != http.StatusOK {
			t.Errorf("ping: expected 200, got %d", res.Code)
		}
	})

	t.Run("asyncHandlerErrorDoesNotChangeResponse", func(t *testing.T) {
		var errorCount atomic.Int32
		h := &blockingHandler{
			err: errors.New("async boom"),
		}
		scheduler := QueueAsyncScheduler(4, 2, WithAsyncErrorCallback(func(ctx context.Context, d Dispatch, err error) {
			errorCount.Add(1)
		}))
		d := NewEventDispatcher([]EventHandler{h}, testHookSecret, WithScheduler(scheduler))

		res := httptest.NewRecorder()
		d.ServeHTTP(res, newHookRequest("pull_request", "async-err", true))
		// The response is sent after scheduling, before the handler runs.
		if res.Code != http.StatusOK {
			t.Fatalf("expected 200 regardless of handler error, got %d", res.Code)
		}

		waitUntil(t, timeout, func() bool { return errorCount.Load() == 1 },
			"handler error was not reported through the error callback")
	})

	t.Run("capacityRejectionReturns503AndNeverExecutes", func(t *testing.T) {
		h := &blockingHandler{}
		h.Block()
		scheduler := QueueAsyncScheduler(1, 1)
		d := NewEventDispatcher([]EventHandler{h}, testHookSecret, WithScheduler(scheduler))

		// Occupy the single worker, then fill the buffered slot, before
		// expecting a capacity rejection.
		res := httptest.NewRecorder()
		d.ServeHTTP(res, newHookRequest("pull_request", "cap-1", true))
		if res.Code != http.StatusOK {
			t.Fatalf("first request: expected 200, got %d", res.Code)
		}
		waitUntil(t, timeout, func() bool { return h.CallCount() == 1 }, "first delivery did not start")

		res = httptest.NewRecorder()
		d.ServeHTTP(res, newHookRequest("pull_request", "cap-queued", true))
		if res.Code != http.StatusOK {
			t.Fatalf("queued request: expected 200, got %d", res.Code)
		}

		res = httptest.NewRecorder()
		d.ServeHTTP(res, newHookRequest("pull_request", "cap-rejected", true))
		if res.Code != http.StatusServiceUnavailable {
			t.Fatalf("saturated queue: expected 503, got %d", res.Code)
		}

		h.Release()
		waitUntil(t, timeout, func() bool { return h.CallCount() == 2 },
			"accepted deliveries did not finish")
		if h.CallCount() != 2 {
			t.Fatalf("rejected delivery must not execute, got %d calls", h.CallCount())
		}
	})

	t.Run("duplicateDeliveryReturns409AndDoesNotRunConcurrently", func(t *testing.T) {
		var rec lifecycleRecorder
		h := &blockingHandler{}
		h.Block()
		scheduler := QueueAsyncScheduler(8, 2, WithLifecycleCallback(rec.callback())).(*queueScheduler)
		d := NewEventDispatcher([]EventHandler{h}, testHookSecret, WithScheduler(scheduler))

		res := httptest.NewRecorder()
		d.ServeHTTP(res, newHookRequest("pull_request", "same-delivery", true))
		if res.Code != http.StatusOK {
			t.Fatalf("first delivery: expected 200, got %d", res.Code)
		}
		waitUntil(t, timeout, func() bool { return h.CallCount() == 1 }, "first delivery did not start")

		// The same delivery ID arriving while the first execution is in flight.
		res = httptest.NewRecorder()
		d.ServeHTTP(res, newHookRequest("pull_request", "same-delivery", true))
		if res.Code != http.StatusConflict {
			t.Fatalf("duplicate in flight: expected 409, got %d", res.Code)
		}
		if h.CallCount() != 1 {
			t.Fatalf("duplicate delivery ran concurrently: %d calls", h.CallCount())
		}

		h.Release()
		// Wait until the delivery ID is fully released before redelivering.
		waitUntilIdle(t, timeout, &scheduler.scheduler)

		// After completion, a redelivery with the same ID runs as a new event.
		h.Block()
		res = httptest.NewRecorder()
		d.ServeHTTP(res, newHookRequest("pull_request", "same-delivery", true))
		if res.Code != http.StatusOK {
			t.Fatalf("redelivery after completion: expected 200, got %d", res.Code)
		}
		waitUntil(t, timeout, func() bool { return h.CallCount() == 2 }, "redelivery did not execute")
		h.Release()
	})

	t.Run("shutdownReturns503DistinctFromCapacityAndMarksNotExecuted", func(t *testing.T) {
		var rec lifecycleRecorder
		h := &blockingHandler{}
		h.Block()
		scheduler := QueueAsyncScheduler(8, 1, WithLifecycleCallback(rec.callback())).(*queueScheduler)
		d := NewEventDispatcher([]EventHandler{h}, testHookSecret, WithScheduler(scheduler))

		// Fill the worker and the queue with accepted deliveries.
		res := httptest.NewRecorder()
		d.ServeHTTP(res, newHookRequest("pull_request", "queued-1", true))
		res = httptest.NewRecorder()
		d.ServeHTTP(res, newHookRequest("pull_request", "queued-2", true))
		waitUntil(t, timeout, func() bool { return h.CallCount() == 1 }, "first delivery did not start")

		// Shut down with an already-expired context so queued work cannot start.
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		scheduler.Shutdown(ctx)

		// A request during shutdown must be reported as a shutdown condition,
		// not ordinary capacity pressure.
		res = httptest.NewRecorder()
		d.ServeHTTP(res, newHookRequest("pull_request", "during-shutdown", true))
		if res.Code != http.StatusServiceUnavailable {
			t.Fatalf("shutdown request: expected 503, got %d", res.Code)
		}
		if body := res.Body.String(); !strings.Contains(body, "shutting down") {
			t.Fatalf("expected shutdown-specific body, got %q", body)
		}

		// The still-queued delivery must be explicitly marked not executed.
		waitUntil(t, timeout, func() bool { return rec.count(LifecycleNotExecuted) >= 1 },
			"queued delivery was not marked as not executed")
		if h.CallCount() != 1 {
			t.Fatalf("only the in-flight delivery may run, got %d calls", h.CallCount())
		}

		// Release the blocked in-flight handler so its goroutine can finish.
		h.Release()
	})
}

func newHookRequest(eventType, id string, signed bool) *http.Request {
	body := fmt.Appendf(nil, `{"type":"%s"}`, eventType)

	req := httptest.NewRequest(http.MethodPost, "/api/github/hook", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Github-Event", eventType)
	req.Header.Set("X-Github-Delivery", id)

	if signed {
		mac := hmac.New(sha1.New, []byte(testHookSecret))
		mac.Write(body)
		req.Header.Set("X-Hub-Signature", fmt.Sprintf("sha1=%x", mac.Sum(nil)))
	}

	log := zerolog.New(os.Stdout)
	req = req.WithContext(log.WithContext(req.Context()))

	return req
}

type TestEventHandler struct {
	Types []string
	Fn    func(context.Context, string, string, []byte) error
	Count int
}

func (h *TestEventHandler) Handles() []string {
	return h.Types
}

func (h *TestEventHandler) Handle(ctx context.Context, eventType, deliveryID string, payload []byte) error {
	h.Count++
	if h.Fn != nil {
		return h.Fn(ctx, eventType, deliveryID, payload)
	}
	return nil
}
