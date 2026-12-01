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

package server

import (
	"errors"
	"io/ioutil"
	"sync"
	"syscall"
	"testing"

	"github.com/goombaio/goomba/service"
)

// exitFakeService is a service whose Stop can fail.
type exitFakeService struct {
	stopErr error
}

func (s *exitFakeService) Start() error   { return nil }
func (s *exitFakeService) Restart() error { return nil }
func (s *exitFakeService) Stop() error    { return s.stopErr }
func (s *exitFakeService) String() string { return "exit-fake" }

func TestServeSignalsExitsThroughExitFunc(t *testing.T) {
	config := DefaultConfig()
	config.LogOutput = ioutil.Discard

	s := NewServer(config)

	stopErr := errors.New("stop failure")

	if err := s.RegisterService(&exitFakeService{stopErr: stopErr}); err != nil {
		t.Fatalf("unexpected register error: %v", err)
	}

	if err := s.Start(); err != nil {
		t.Fatalf("expected no error but got %v", err)
	}

	var (
		mu       sync.Mutex
		exitCode = -1
	)

	exited := make(chan struct{})

	s.ExitFunc = func(code int) {
		mu.Lock()
		exitCode = code
		mu.Unlock()

		close(exited)
	}

	// Deliver a SIGTERM through the channel the server itself subscribed to,
	// exercising the signal goroutine and the exit code path.
	ch := s.signalChan

	select {
	case ch <- syscall.SIGTERM:
	default:
		t.Fatal("could not deliver the signal to the server")
	}

	<-exited

	mu.Lock()
	code := exitCode
	mu.Unlock()

	if code != 1 {
		t.Fatalf("expected the process to exit with code 1 but got %d", code)
	}
}

func TestServeSignalsSuccessfulStopExitsZero(t *testing.T) {
	config := DefaultConfig()
	config.LogOutput = ioutil.Discard

	s := NewServer(config)

	if err := s.RegisterService(service.NewNoopService(service.DefaultConfig())); err != nil {
		t.Fatalf("unexpected register error: %v", err)
	}

	if err := s.Start(); err != nil {
		t.Fatalf("expected no error but got %v", err)
	}

	var exitCode = -1

	exited := make(chan struct{})

	s.ExitFunc = func(code int) {
		exitCode = code
		close(exited)
	}

	select {
	case s.signalChan <- syscall.SIGINT:
	default:
		t.Fatal("could not deliver the signal to the server")
	}

	<-exited

	if exitCode != 0 {
		t.Fatalf("expected the process to exit with code 0 but got %d", exitCode)
	}
}

func TestStartSubscribesSignalsOnlyOnce(t *testing.T) {
	config := DefaultConfig()
	config.LogOutput = ioutil.Discard

	s := NewServer(config)

	if err := s.Start(); err != nil {
		t.Fatalf("expected no error but got %v", err)
	}

	ch := s.signalChan
	if ch == nil {
		t.Fatal("expected Start to subscribe to signals")
	}

	// A second Start must reuse the same channel rather than re-subscribing.
	if err := s.Start(); err != nil {
		t.Fatalf("expected no error but got %v", err)
	}

	if s.signalChan != ch {
		t.Fatal("expected Start to reuse the signal channel")
	}
}
