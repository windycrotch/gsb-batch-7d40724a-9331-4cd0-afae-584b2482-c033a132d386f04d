// Copyright 2018, Goomba.io project Authors. All rights reserved.
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements.  See the NOTICE file distributed with this
// work for additional information regarding copyright ownership.  The ASF
// licenses this file to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.  See the
// License for the specific language governing permissions and limitations
// under the License.

package server_test

import (
	"errors"
	"fmt"
	"io/ioutil"
	"os"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/goombaio/goomba/server"
	"github.com/goombaio/goomba/service"
)

// sentinel errors used by the lifecycle tests.
var (
	errStart    = errors.New("start failure")
	errRollback = errors.New("rollback failure")
	errRestart  = errors.New("restart failure")
	errStop     = errors.New("stop failure")
)

// fakeService is a controllable service used by the lifecycle tests. It records
// every lifecycle call and can be configured to fail or block.
type fakeService struct {
	name string

	mu      sync.Mutex
	calls   []string
	active  int
	overlap bool

	startErr   error
	restartErr error
	stopErr    error

	// startBlock, when non-nil, makes Start block until it is closed.
	// startEntered, when non-nil, is closed once as soon as Start is entered.
	startBlock   chan struct{}
	startEntered chan struct{}

	// stopBlock, when non-nil, makes Stop block until it is closed.
	// stopEntered, when non-nil, is closed once as soon as Stop is entered.
	stopBlock   chan struct{}
	stopEntered chan struct{}

	startOnce sync.Once
	stopOnce  sync.Once
}

func newFakeService(name string) *fakeService {
	return &fakeService{name: name}
}

// enter records the entry of a lifecycle call and detects whether the same
// service is used concurrently.
func (f *fakeService) enter(call string) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.active++
	if f.active > 1 {
		f.overlap = true
	}

	f.calls = append(f.calls, call)
}

func (f *fakeService) leave() {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.active--
}

// Start implements service.Service.
func (f *fakeService) Start() error {
	f.enter("start")

	defer f.leave()

	if f.startEntered != nil {
		f.startOnce.Do(func() { close(f.startEntered) })
	}

	if f.startBlock != nil {
		<-f.startBlock
	}

	f.mu.Lock()
	err := f.startErr
	f.mu.Unlock()

	return err
}

// Restart implements service.Service.
func (f *fakeService) Restart() error {
	f.enter("restart")

	defer f.leave()

	f.mu.Lock()
	err := f.restartErr
	f.mu.Unlock()

	return err
}

// Stop implements service.Service.
func (f *fakeService) Stop() error {
	f.enter("stop")

	defer f.leave()

	if f.stopEntered != nil {
		f.stopOnce.Do(func() { close(f.stopEntered) })
	}

	if f.stopBlock != nil {
		<-f.stopBlock
	}

	f.mu.Lock()
	err := f.stopErr
	f.mu.Unlock()

	return err
}

// String implements fmt.Stringer.
func (f *fakeService) String() string {
	return f.name
}

func (f *fakeService) setStartErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.startErr = err
}

func (f *fakeService) setRestartErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.restartErr = err
}

func (f *fakeService) setStopErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.stopErr = err
}

func (f *fakeService) callCount(call string) int {
	f.mu.Lock()
	defer f.mu.Unlock()

	count := 0

	for _, c := range f.calls {
		if c == call {
			count++
		}
	}

	return count
}

func (f *fakeService) hadOverlap() bool {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.overlap
}

func newTestServer(t *testing.T, services ...service.Service) *server.Server {
	t.Helper()

	config := server.DefaultConfig()
	config.LogOutput = ioutil.Discard

	s := server.NewServer(config)

	for _, registered := range services {
		if err := s.RegisterService(registered); err != nil {
			t.Fatalf("unexpected register error: %v", err)
		}
	}

	return s
}

func TestServerStartStartsAllServices(t *testing.T) {
	first := newFakeService("first")
	second := newFakeService("second")

	s := newTestServer(t, first, second)

	if err := s.Start(); err != nil {
		t.Fatalf("expected no error but got %v", err)
	}

	if got := first.callCount("start"); got != 1 {
		t.Fatalf("expected first service to be started once but got %d", got)
	}

	if got := second.callCount("start"); got != 1 {
		t.Fatalf("expected second service to be started once but got %d", got)
	}
}

func TestServerStartRollsBackOnFailure(t *testing.T) {
	first := newFakeService("first")
	second := newFakeService("second")

	second.setStartErr(errStart)

	s := newTestServer(t, first, second)

	err := s.Start()
	if err == nil {
		t.Fatal("expected an error but got nil")
	}

	if !errors.Is(err, errStart) {
		t.Fatalf("expected error to wrap the start failure but got %v", err)
	}

	if got := first.callCount("start"); got != 1 {
		t.Fatalf("expected first service to be started once but got %d", got)
	}

	if got := first.callCount("stop"); got != 1 {
		t.Fatalf("expected first service to be rolled back (stopped once) but got %d", got)
	}

	if got := second.callCount("stop"); got != 0 {
		t.Fatalf("expected failed service not to be stopped but got %d stops", got)
	}
}

func TestServerStartRollbackFailureReportsBothErrors(t *testing.T) {
	first := newFakeService("first")
	second := newFakeService("second")

	first.setStopErr(errRollback)
	second.setStartErr(errStart)

	s := newTestServer(t, first, second)

	err := s.Start()
	if err == nil {
		t.Fatal("expected an error but got nil")
	}

	if !errors.Is(err, errStart) {
		t.Fatalf("expected error to wrap the start failure but got %v", err)
	}

	if !errors.Is(err, errRollback) {
		t.Fatalf("expected error to wrap the rollback failure but got %v", err)
	}

	if got := first.callCount("stop"); got != 1 {
		t.Fatalf("expected first service to be stopped once during rollback but got %d", got)
	}
}

func TestServerStartRollbackStopsEveryStartedService(t *testing.T) {
	first := newFakeService("first")
	second := newFakeService("second")
	failing := newFakeService("failing")

	first.setStopErr(errRollback)
	failing.setStartErr(errStart)

	s := newTestServer(t, first, second, failing)

	err := s.Start()
	if err == nil {
		t.Fatal("expected an error but got nil")
	}

	if !errors.Is(err, errStart) {
		t.Fatalf("expected error to wrap the start failure but got %v", err)
	}

	if !errors.Is(err, errRollback) {
		t.Fatalf("expected error to wrap the rollback failure but got %v", err)
	}

	// Even though stopping "first" failed, "second" must have been stopped.
	if got := second.callCount("stop"); got != 1 {
		t.Fatalf("expected second service to be stopped once during rollback but got %d", got)
	}
}

func TestServerRestartAttemptsEveryService(t *testing.T) {
	first := newFakeService("first")
	second := newFakeService("second")

	first.setRestartErr(errRestart)

	s := newTestServer(t, first, second)

	if err := s.Start(); err != nil {
		t.Fatalf("expected no error but got %v", err)
	}

	err := s.Restart()
	if err == nil {
		t.Fatal("expected an error but got nil")
	}

	if !errors.Is(err, errRestart) {
		t.Fatalf("expected error to wrap the restart failure but got %v", err)
	}

	if got := first.callCount("restart"); got != 1 {
		t.Fatalf("expected first service to be restarted once but got %d", got)
	}

	if got := second.callCount("restart"); got != 1 {
		t.Fatalf("expected second service to be restarted once but got %d", got)
	}
}

func TestServerRestartStartsStoppedServices(t *testing.T) {
	first := newFakeService("first")
	second := newFakeService("second")

	s := newTestServer(t, first, second)

	if err := s.Start(); err != nil {
		t.Fatalf("expected no error but got %v", err)
	}

	// Stop the services: a subsequent restart must bring them back up.
	second.setStopErr(errStop)

	if err := s.Stop(); err != nil && !errors.Is(err, errStop) {
		t.Fatalf("expected error to wrap the stop failure but got %v", err)
	}

	// The first service stopped successfully while the second failed to stop,
	// so it is still tracked as running. HUP must start the stopped service
	// and restart the one still running.
	if err := s.Restart(); err != nil {
		t.Fatalf("expected no restart error but got %v", err)
	}

	if got := first.callCount("start"); got != 2 {
		t.Fatalf("expected first service to be started twice (initial + HUP) but got %d", got)
	}

	if got := first.callCount("restart"); got != 0 {
		t.Fatalf("expected first service not to be restarted while stopped but got %d", got)
	}

	if got := second.callCount("restart"); got != 1 {
		t.Fatalf("expected second service to be restarted once (still running) but got %d", got)
	}

	if got := second.callCount("start"); got != 1 {
		t.Fatalf("expected second service to keep its initial start only but got %d", got)
	}
}

func TestServerStopAttemptsEveryService(t *testing.T) {
	first := newFakeService("first")
	second := newFakeService("second")

	first.setStopErr(errStop)

	s := newTestServer(t, first, second)

	if err := s.Start(); err != nil {
		t.Fatalf("expected no error but got %v", err)
	}

	err := s.Stop()
	if err == nil {
		t.Fatal("expected an error but got nil")
	}

	if !errors.Is(err, errStop) {
		t.Fatalf("expected error to wrap the stop failure but got %v", err)
	}

	if got := first.callCount("stop"); got != 1 {
		t.Fatalf("expected first service to be stopped once but got %d", got)
	}

	if got := second.callCount("stop"); got != 1 {
		t.Fatalf("expected second service to be stopped once but got %d", got)
	}
}

func TestServerHandleSignalRestartFailureExitsNonZero(t *testing.T) {
	first := newFakeService("first")
	second := newFakeService("second")

	first.setRestartErr(errRestart)

	s := newTestServer(t, first, second)

	if err := s.Start(); err != nil {
		t.Fatalf("expected no error but got %v", err)
	}

	code, exit := s.HandleSignal(syscall.SIGHUP)
	if !exit {
		t.Fatal("expected the server to exit after a failed restart")
	}

	if code == 0 {
		t.Fatal("expected a non zero exit code after a failed restart")
	}

	// All services must still have been asked to restart.
	if got := second.callCount("restart"); got != 1 {
		t.Fatalf("expected second service to be restarted once but got %d", got)
	}
}

func TestServerHandleSignalRestartSuccessKeepsRunning(t *testing.T) {
	first := newFakeService("first")
	second := newFakeService("second")

	s := newTestServer(t, first, second)

	if err := s.Start(); err != nil {
		t.Fatalf("expected no error but got %v", err)
	}

	code, exit := s.HandleSignal(syscall.SIGHUP)
	if exit {
		t.Fatal("expected the server to keep running after a successful restart")
	}

	if code != 0 {
		t.Fatalf("expected exit code 0 but got %d", code)
	}

	if got := first.callCount("restart"); got != 1 {
		t.Fatalf("expected first service to be restarted once but got %d", got)
	}

	if got := second.callCount("restart"); got != 1 {
		t.Fatalf("expected second service to be restarted once but got %d", got)
	}
}

func TestServerHandleStopSignals(t *testing.T) {
	for _, sig := range []struct {
		name  string
		value os.Signal
	}{
		{"SIGINT", syscall.SIGINT},
		{"SIGTERM", syscall.SIGTERM},
		{"SIGQUIT", syscall.SIGQUIT},
	} {
		sig := sig

		t.Run(sig.name+"_stop_failure_exits_non_zero", func(t *testing.T) {
			first := newFakeService("first")
			second := newFakeService("second")

			first.setStopErr(errStop)

			s := newTestServer(t, first, second)

			if err := s.Start(); err != nil {
				t.Fatalf("expected no error but got %v", err)
			}

			code, exit := s.HandleSignal(sig.value)
			if !exit {
				t.Fatal("expected the server to exit after a stop signal")
			}

			if code == 0 {
				t.Fatal("expected a non zero exit code after a failed stop")
			}

			if got := second.callCount("stop"); got != 1 {
				t.Fatalf("expected the remaining service to be stopped once but got %d", got)
			}
		})

		t.Run(sig.name+"_success_exits_zero", func(t *testing.T) {
			first := newFakeService("first")
			second := newFakeService("second")

			s := newTestServer(t, first, second)

			if err := s.Start(); err != nil {
				t.Fatalf("expected no error but got %v", err)
			}

			code, exit := s.HandleSignal(sig.value)
			if !exit {
				t.Fatal("expected the server to exit after a stop signal")
			}

			if code != 0 {
				t.Fatalf("expected exit code 0 but got %d", code)
			}

			if got := first.callCount("stop"); got != 1 {
				t.Fatalf("expected first service to be stopped once but got %d", got)
			}

			if got := second.callCount("stop"); got != 1 {
				t.Fatalf("expected second service to be stopped once but got %d", got)
			}
		})
	}
}

func TestServerServicesReturnsCopy(t *testing.T) {
	first := newFakeService("first")

	s := newTestServer(t, first)

	services := s.Services()
	if len(services) != 1 {
		t.Fatalf("expected 1 service but got %d", len(services))
	}

	// Mutating the returned slice must not affect the internal registry.
	services[0] = newFakeService("intruder")

	if got := s.Services()[0].String(); got != "first" {
		t.Fatalf("internal registry was modified through Services(): got %q", got)
	}

	// Registering a new service must use the internal registry, not the
	// caller's slice.
	second := newFakeService("second")
	if err := s.RegisterService(second); err != nil {
		t.Fatalf("unexpected register error: %v", err)
	}

	services = s.Services()
	if len(services) != 2 {
		t.Fatalf("expected 2 services but got %d", len(services))
	}

	if services[0].String() != "first" || services[1].String() != "second" {
		t.Fatalf("unexpected registry %q, %q", services[0].String(), services[1].String())
	}
}

func TestServerSignalDuringStartDoesNotOverlap(t *testing.T) {
	first := newFakeService("first")
	second := newFakeService("second")

	// The first service blocks in Start until released, so a signal is
	// guaranteed to arrive while Start is still in progress. Services are
	// started sequentially, so only the first one is entered at that point.
	first.startBlock = make(chan struct{})
	first.startEntered = make(chan struct{})

	s := newTestServer(t, first, second)

	startDone := make(chan error, 1)
	go func() {
		startDone <- s.Start()
	}()

	<-first.startEntered

	// The signal arrives while Start is still in progress. It must wait for
	// Start to finish rather than stop a service concurrently.
	stopDone := make(chan struct{}, 1)
	go func() {
		s.HandleSignal(syscall.SIGTERM)
		stopDone <- struct{}{}
	}()

	// Make sure the signal handling has not completed before Start is
	// released: it must be waiting for the lifecycle lock.
	select {
	case <-stopDone:
		t.Fatal("signal handling completed before Start finished")
	case <-time.After(time.Second):
	}

	close(first.startBlock)

	if err := <-startDone; err != nil {
		t.Fatalf("expected no start error but got %v", err)
	}

	<-stopDone

	if first.hadOverlap() || second.hadOverlap() {
		t.Fatal("the same service was started and stopped concurrently")
	}

	if got := first.callCount("start"); got != 1 {
		t.Fatalf("expected first service to be started once but got %d", got)
	}

	if got := second.callCount("start"); got != 1 {
		t.Fatalf("expected second service to be started once but got %d", got)
	}

	if got := first.callCount("stop"); got != 1 {
		t.Fatalf("expected first service to be stopped once but got %d", got)
	}

	if got := second.callCount("stop"); got != 1 {
		t.Fatalf("expected second service to be stopped once but got %d", got)
	}
}

func TestServerRepeatedStopSignalsDoNotOverlap(t *testing.T) {
	first := newFakeService("first")
	second := newFakeService("second")

	first.stopBlock = make(chan struct{})
	first.stopEntered = make(chan struct{})

	s := newTestServer(t, first, second)

	if err := s.Start(); err != nil {
		t.Fatalf("expected no error but got %v", err)
	}

	results := make(chan struct{}, 2)

	go func() {
		s.HandleSignal(syscall.SIGTERM)
		results <- struct{}{}
	}()

	<-first.stopEntered

	// A second stop signal arrives while the first Stop is still running.
	go func() {
		s.HandleSignal(syscall.SIGINT)
		results <- struct{}{}
	}()

	close(first.stopBlock)

	<-results
	<-results

	if first.hadOverlap() || second.hadOverlap() {
		t.Fatal("the same service was stopped concurrently by repeated signals")
	}

	// The first Stop was blocked, so it can only have returned once; the
	// second signal must have stopped the services again, never concurrently.
	if got := first.callCount("stop"); got != 2 {
		t.Fatalf("expected first service to be stopped twice sequentially but got %d", got)
	}
}

func TestServerConcurrentRegisterAndServices(t *testing.T) {
	config := server.DefaultConfig()
	config.LogOutput = ioutil.Discard

	s := server.NewServer(config)

	var wg sync.WaitGroup

	for i := 0; i < 20; i++ {
		i := i

		wg.Add(1)

		go func() {
			defer wg.Done()

			if err := s.RegisterService(newFakeService(fmt.Sprintf("service-%d", i))); err != nil {
				t.Errorf("unexpected register error: %v", err)
			}
		}()

		wg.Add(1)

		go func() {
			defer wg.Done()

			for j := 0; j < 50; j++ {
				services := s.Services()

				for _, registered := range services {
					if registered == nil {
						t.Error("unexpected nil service")
					}
				}
			}
		}()
	}

	wg.Wait()

	if got := len(s.Services()); got != 20 {
		t.Fatalf("expected 20 services but got %d", got)
	}
}

func TestServerStopFailureErrorMentionsService(t *testing.T) {
	first := newFakeService("first")
	first.setStopErr(errStop)

	second := newFakeService("second")
	second.setStopErr(errStop)

	s := newTestServer(t, first, second)

	if err := s.Start(); err != nil {
		t.Fatalf("expected no error but got %v", err)
	}

	err := s.Stop()
	if err == nil {
		t.Fatal("expected an error but got nil")
	}

	// When several services fail, the combined error names the services and
	// still preserves the underlying errors.
	if !strings.Contains(err.Error(), "first") || !strings.Contains(err.Error(), "second") {
		t.Fatalf("expected error to mention the failing services but got %v", err)
	}

	if !errors.Is(err, errStop) {
		t.Fatalf("expected error to wrap the stop failure but got %v", err)
	}
}

func TestServerStopSingleFailureReturnsServiceError(t *testing.T) {
	first := newFakeService("first")
	first.setStopErr(errStop)

	s := newTestServer(t, first)

	if err := s.Start(); err != nil {
		t.Fatalf("expected no error but got %v", err)
	}

	err := s.Stop()
	if err == nil {
		t.Fatal("expected an error but got nil")
	}

	// A single failure is propagated verbatim so callers can compare it
	// directly.
	if err != errStop {
		t.Fatalf("expected the exact stop error to be returned but got %v", err)
	}
}
