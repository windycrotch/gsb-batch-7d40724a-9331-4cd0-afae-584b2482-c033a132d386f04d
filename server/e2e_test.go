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
	"io/ioutil"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"
	"time"

	"github.com/goombaio/goomba/server"
)

// Environment variables used by the process level tests. When
// GOOMBA_E2E_SERVE is set the test binary runs a real server instead of the
// tests, so the actual process exit code can be observed after a real signal.
const (
	e2eServeEnv  = "GOOMBA_E2E_SERVE"
	e2eFailEnv   = "GOOMBA_E2E_FAIL"
	e2eFailStop  = "stop"
	e2eFailStart = "start"
	e2eFailRest  = "restart"
)

// TestMain lets this package act as the target of the process level tests.
func TestMain(m *testing.M) {
	if os.Getenv(e2eServeEnv) != "" {
		serveForE2E()
		return
	}

	os.Exit(m.Run())
}

// e2eService is a service whose lifecycle calls can be configured to fail.
type e2eService struct {
	failStart   bool
	failRestart bool
	failStop    bool
}

func (s *e2eService) Start() error {
	if s.failStart {
		return errors.New("e2e start failure")
	}

	return nil
}

func (s *e2eService) Restart() error {
	if s.failRestart {
		return errors.New("e2e restart failure")
	}

	return nil
}

func (s *e2eService) Stop() error {
	if s.failStop {
		return errors.New("e2e stop failure")
	}

	return nil
}

func (s *e2eService) String() string { return "e2e-service" }

// serveForE2E runs an actual server until a signal arrives, exactly like the
// production `goomba server start` command (including the exit code semantics).
func serveForE2E() {
	config := server.DefaultConfig()
	config.LogOutput = ioutil.Discard

	s := server.NewServer(config)

	five := &e2eService{}

	switch os.Getenv(e2eFailEnv) {
	case e2eFailStop:
		five.failStop = true
	case e2eFailStart:
		five.failStart = true
	case e2eFailRest:
		five.failRestart = true
	}

	// Mirror a node managing several services: some healthy, one configurable.
	if err := s.RegisterService(&e2eService{}); err != nil {
		os.Exit(3)
	}

	if err := s.RegisterService(five); err != nil {
		os.Exit(3)
	}

	if err := s.RegisterService(&e2eService{}); err != nil {
		os.Exit(3)
	}

	if err := s.Start(); err != nil {
		os.Stderr.WriteString("start error: " + err.Error() + "\n")
		os.Exit(2)
	}

	select {}
}

// TestGoombaServerStartBinaryTerminatesCleanly builds the real `goomba` command
// and runs `goomba server start`, then sends SIGTERM. This exercises the
// production CLI entry point end to end: the process must not hang after a
// signal and must end with a zero exit status.
//
// Skipped on Windows (which cannot deliver SIGTERM/SIGINT to a process) and in
// -short mode.
func TestGoombaServerStartBinaryTerminatesCleanly(t *testing.T) {
	skipUnlessUnix(t)

	binary := buildGoombaBinary(t)

	cmd := exec.Command(binary, "server", "start")
	cmd.Stdout = ioutil.Discard
	cmd.Stderr = ioutil.Discard

	runAndSignal(t, cmd, syscall.SIGTERM, 0)
}

// TestServerProcessSignalExitCodes runs the test binary itself as a real server
// process and verifies that the process exit code reflects the lifecycle
// outcome: zero when everything stops cleanly, non zero when a stop or a restart
// fails.
func TestServerProcessSignalExitCodes(t *testing.T) {
	skipUnlessUnix(t)

	procs := []struct {
		name     string
		failMode string
		signal   syscall.Signal
		wantCode int
	}{
		{"terminate_clean", "", syscall.SIGTERM, 0},
		{"terminate_stop_failure", e2eFailStop, syscall.SIGTERM, 1},
		{"quit_stop_failure", e2eFailStop, syscall.SIGQUIT, 1},
		{"interrupt_stop_failure", e2eFailStop, syscall.SIGINT, 1},
		{"hungup_restart_failure", e2eFailRest, syscall.SIGHUP, 1},
	}

	binary := buildTestBinary(t)

	for _, p := range procs {
		p := p

		t.Run(p.name, func(t *testing.T) {
			cmd := exec.Command(binary)
			cmd.Env = append(os.Environ(),
				e2eServeEnv+"=1",
				e2eFailEnv+"="+p.failMode,
			)
			cmd.Stdout = ioutil.Discard
			cmd.Stderr = ioutil.Discard

			runAndSignal(t, cmd, p.signal, p.wantCode)
		})
	}
}

// TestServerProcessStartFailureExitsNonZero verifies that a service failing to
// start makes the production process exit with a non zero status.
func TestServerProcessStartFailureExitsNonZero(t *testing.T) {
	skipUnlessUnix(t)

	binary := buildTestBinary(t)

	cmd := exec.Command(binary)
	cmd.Env = append(os.Environ(),
		e2eServeEnv+"=1",
		e2eFailEnv+"="+e2eFailStart,
	)
	cmd.Stdout = ioutil.Discard
	cmd.Stderr = ioutil.Discard

	done := make(chan error, 1)

	if err := cmd.Start(); err != nil {
		t.Fatalf("could not start the server process: %v", err)
	}

	go func() {
		done <- cmd.Wait()
	}()

	select {
	case waitErr := <-done:
		var exitErr *exec.ExitError
		if !errors.As(waitErr, &exitErr) {
			t.Fatalf("expected the process to exit with a failure but got %v", waitErr)
		}

		if exitErr.ExitCode() == 0 {
			t.Fatal("expected a non zero exit code for a failed start")
		}
	case <-time.After(15 * time.Second):
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()

		t.Fatal("the server process did not exit after a start failure")
	}
}

// runAndSignal starts cmd, lets it install its signal handler, sends sig and
// asserts the process exits with wantCode.
func runAndSignal(t *testing.T, cmd *exec.Cmd, sig syscall.Signal, wantCode int) {
	t.Helper()

	if err := cmd.Start(); err != nil {
		t.Fatalf("could not start the server process: %v", err)
	}

	// Give the process time to start and subscribe to signals.
	time.Sleep(1500 * time.Millisecond)

	if err := cmd.Process.Signal(sig); err != nil {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()

		t.Fatalf("could not send %v: %v", sig, err)
	}

	done := make(chan error, 1)

	go func() {
		done <- cmd.Wait()
	}()

	select {
	case waitErr := <-done:
		code := 0
		if waitErr != nil {
			var exitErr *exec.ExitError
			if !errors.As(waitErr, &exitErr) {
				t.Fatalf("unexpected wait error: %v", waitErr)
			}

			code = exitErr.ExitCode()
		}

		if code != wantCode {
			t.Fatalf("expected exit code %d but got %d", wantCode, code)
		}
	case <-time.After(15 * time.Second):
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()

		t.Fatalf("the server process did not exit after %v", sig)
	}
}

func skipUnlessUnix(t *testing.T) {
	t.Helper()

	if runtime.GOOS == "windows" {
		t.Skip("Windows does not support delivering SIGTERM/SIGINT to a process")
	}

	if testing.Short() {
		t.Skip("skipping process signal test in short mode")
	}
}

// buildTestBinary compiles the current test package into a binary. TestMain
// above makes it behave as a server when GOOMBA_E2E_SERVE is set.
func buildTestBinary(t *testing.T) string {
	t.Helper()

	binaryPath := filepath.Join(t.TempDir(), "goomba-e2e")

	cmd := exec.Command("go", "test", "-c", "-o", binaryPath, ".")
	cmd.Dir = "."

	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Skipf("could not build the process test binary: %v\n%s", err, output)
	}

	return binaryPath
}

// buildGoombaBinary compiles the goomba main package into a temporary directory.
func buildGoombaBinary(t *testing.T) string {
	t.Helper()

	binaryPath := filepath.Join(t.TempDir(), "goomba")

	cmd := exec.Command("go", "build", "-o", binaryPath, "github.com/goombaio/goomba/cmd/goomba")
	cmd.Dir = ".."

	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Skipf("could not build the goomba binary: %v\n%s", err, output)
	}

	return binaryPath
}
