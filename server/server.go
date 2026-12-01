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
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/goombaio/ansicolor"
	"github.com/goombaio/goomba/service"
	"github.com/goombaio/log"
)

// signalBufferSize is the capacity of the channel used to queue operating
// system signals. It is larger than one so that signals arriving while a
// lifecycle operation is still running (for example repeated interrupts while
// services are being stopped) are not silently dropped by signal.Notify.
const signalBufferSize = 16

// Server type represents the main server responsible to start, stop or restart
// services as needed.
type Server struct {
	// Server configuration
	config *Config

	// Unique GUID for the cluster node.
	// Used for traceability, metrics, monitoring, etc ...
	GUID string

	// Name of the cluster node.
	Name string

	// services are the services this server managees
	services []service.Service

	// running keeps track of which services have been started successfully.
	// It is parallel to services and guarded by mu.
	running []bool

	// started is true once Start has been attempted at least once. Before
	// that the running state of the services is unknown, so Restart asks all
	// of them to restart.
	started bool

	// mu guards the services registry, the running state and the signal
	// channel. It is only held for short periods of time, never while calling
	// into a service.
	mu sync.RWMutex

	// opMu serializes the lifecycle operations (Start, Restart and Stop) so
	// that the same service can never be started or stopped concurrently.
	opMu sync.Mutex

	// logger is the custom log.Logger for the server
	logger *log.ContextLogger

	// logMu serializes calls to logger, whose implementation is not safe for
	// concurrent writers.
	logMu sync.Mutex

	// signalChan is the channel where os signals are delivered. It is
	// created (and signal.Notify is called) synchronously at the beginning of
	// Start so that signals arriving while services are still starting are
	// queued instead of killing the process with the default action.
	signalChan chan os.Signal

	// signalOnce makes sure only a single goroutine consumes the signal
	// channel, no matter how many times Start is called.
	signalOnce sync.Once

	// ExitFunc terminates the process once a signal has decided its exit
	// code. It defaults to os.Exit. Replacing it (for example in tests) makes
	// the exit code observable without terminating the calling process.
	ExitFunc func(int)
}

// NewServer creates a new server given a configuration.
func NewServer(config *Config) *Server {
	s := &Server{
		config: config,

		GUID: config.GUID,
		Name: config.Name,

		logger: log.NewContextLogger(config.LogOutput),

		services: make([]service.Service, 0),
		running:  make([]bool, 0),

		ExitFunc: os.Exit,
	}

	s.logger.AddPrefix(ansicolor.ColorTrueColors(fmt.Sprintf("%T", s), 39, 174, 96, 15, 15, 15))
	s.logger.AddPrefix(ansicolor.ColorTrueColors(time.Now().Format(time.RFC850), 41, 128, 185, 15, 15, 15))

	s.logger.Log("New server", "-", s.String())

	return s
}

// log records a server event. The underlying context logger is not safe for
// concurrent use, so all the calls are serialized.
func (s *Server) log(keyvals ...interface{}) {
	s.logMu.Lock()
	defer s.logMu.Unlock()

	_ = s.logger.Log(keyvals...)
}

// Start starts a server and its belonging services.
//
// Services are started one after another. If a service fails to start, the
// services that were already started are stopped again (rolled back) in reverse
// order, so the server never stays in a half started state. The error is
// returned to the caller, and if the rollback itself fails the returned error
// reports both the start failure and the rollback failure.
//
// Start does not block waiting for signals. Signals are subscribed before any
// service is touched (so a signal arriving while Start is in progress is
// queued instead of taking its default action), but they are processed only
// after Start has finished. This guarantees the same service is never started
// and stopped at the same time.
func (s *Server) Start() error {
	// Subscribe to the signals before touching any service. The subscription
	// itself is cheap and synchronous; the delivery is buffered.
	signalChan := s.subscribeSignals()

	s.opMu.Lock()
	defer s.opMu.Unlock()

	// Now that no other lifecycle operation can run, start the single
	// goroutine that handles the queued signals. It will block on opMu until
	// this operation is done, so signals never interleave with Start.
	s.signalOnce.Do(func() {
		go s.serveSignals(signalChan)
	})

	s.log("Start server", "-", s.String())

	services, running := s.snapshot()

	started := make([]int, 0, len(services))
	var startErr error
	var failedService service.Service

	for i, registeredService := range services {
		if err := registeredService.Start(); err != nil {
			running[i] = false
			startErr = err
			failedService = registeredService
			break
		}

		running[i] = true
		started = append(started, i)
	}

	s.setStarted(true)

	if startErr != nil {
		rollbackErr := s.rollback(services, running, started)
		s.setRunning(running)

		s.log("Start server failed", "-",
			fmt.Sprintf("service %q failed to start: %v", failedService.String(), startErr))

		if rollbackErr != nil {
			// Both the start failure and the rollback failure must be
			// visible to the caller.
			return fmt.Errorf(
				"service %q failed to start: %w; %w",
				failedService.String(),
				startErr,
				rollbackErr,
			)
		}

		// The exact error returned by the service is propagated verbatim
		// so callers can inspect it (for example with errors.Is).
		return startErr
	}

	s.setRunning(running)

	return nil
}

// rollback stops the services that were successfully started, in reverse order.
// Every one of them is attempted even when an earlier Stop fails, so no service
// is left running unnoticed. The running state is updated in place; the caller
// is responsible for persisting it.
func (s *Server) rollback(services []service.Service, running []bool, started []int) error {
	var rollbackErrs []error
	var rollbackFailures []service.Service

	for j := len(started) - 1; j >= 0; j-- {
		idx := started[j]

		if err := services[idx].Stop(); err != nil {
			// The service could not be stopped, so it must still be
			// considered running.
			running[idx] = true
			rollbackErrs = append(rollbackErrs, err)
			rollbackFailures = append(rollbackFailures, services[idx])

			continue
		}

		running[idx] = false
	}

	if len(rollbackErrs) > 0 {
		return fmt.Errorf("rollback failed: %w",
			joinServiceErrors("failed to stop during rollback", rollbackFailures, rollbackErrs))
	}

	return nil
}

// Restart reloads and restarts a server and its belonging services.
//
// Every registered service is handled exactly once. Services that are currently
// running are restarted, while services the server knows to be stopped are
// started again (for example after a previous Stop), so that a SIGHUP brings
// the whole node back to a running state and not just the services that
// happened to be running. A failure in one service does not prevent the
// remaining services from being handled; all the errors are joined in the
// returned error.
func (s *Server) Restart() error {
	s.opMu.Lock()
	defer s.opMu.Unlock()

	s.log("Restart server", "-", s.String())

	services, running := s.snapshot()
	started := s.hasStarted()

	var restartErrs []error
	var restartFailures []service.Service

	for i, registeredService := range services {
		if started && !running[i] {
			// The service is known to be stopped: SIGHUP must bring it
			// back up instead of only asking it to restart itself.
			if err := registeredService.Start(); err != nil {
				running[i] = false
				restartErrs = append(restartErrs, err)
				restartFailures = append(restartFailures, registeredService)

				continue
			}

			running[i] = true
			continue
		}

		if err := registeredService.Restart(); err != nil {
			running[i] = false
			restartErrs = append(restartErrs, err)
			restartFailures = append(restartFailures, registeredService)

			continue
		}

		running[i] = true
	}

	s.setRunning(running)

	if len(restartErrs) > 0 {
		return joinServiceErrors("failed to restart", restartFailures, restartErrs)
	}

	return nil
}

// Stop stops a server belonging services and the server itself.
//
// Every registered service is attempted to be stopped, even if an earlier one
// fails, so no service is left behind. The returned error reports all the
// services that could not be stopped.
func (s *Server) Stop() error {
	s.opMu.Lock()
	defer s.opMu.Unlock()

	s.log("Stop server", "-", s.String())

	services, running := s.snapshot()

	var stopErrs []error
	var stopFailures []service.Service

	for i, registeredService := range services {
		if err := registeredService.Stop(); err != nil {
			running[i] = true
			stopErrs = append(stopErrs, err)
			stopFailures = append(stopFailures, registeredService)

			continue
		}

		running[i] = false
	}

	s.setRunning(running)

	if len(stopErrs) > 0 {
		return joinServiceErrors("failed to stop", stopFailures, stopErrs)
	}

	return nil
}

// joinServiceErrors combines the errors returned by several services into a
// single error. When only one service failed its error is returned verbatim so
// callers can compare it directly (and match it with errors.Is). When several
// failed, each error is annotated with the service it belongs to and the
// service errors are preserved through %w (so errors.Is / errors.As still work).
func joinServiceErrors(action string, services []service.Service, errs []error) error {
	if len(errs) == 1 {
		return errs[0]
	}

	joined := make([]error, 0, len(errs))

	for i, err := range errs {
		joined = append(joined, fmt.Errorf("service %q %s: %w", services[i].String(), action, err))
	}

	return errors.Join(joined...)
}

// Services returns the service list managed by this server.
//
// The returned slice is a copy: callers can reorder or replace its elements
// without altering the server's internal registry.
func (s *Server) Services() []service.Service {
	s.mu.RLock()
	defer s.mu.RUnlock()

	services := make([]service.Service, len(s.services))
	copy(services, s.services)

	return services
}

// snapshot returns a copy of the registered services and their running state.
// The returned slices can be used without holding the lock because RegisterService
// only appends to the registry.
func (s *Server) snapshot() ([]service.Service, []bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	services := make([]service.Service, len(s.services))
	copy(services, s.services)

	running := make([]bool, len(s.running))
	copy(running, s.running)

	return services, running
}

// hasStarted reports whether Start has been attempted at least once.
func (s *Server) hasStarted() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return s.started
}

// setStarted records that Start has been attempted at least once.
func (s *Server) setStarted(started bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.started = started
}

// setRunning writes back the running state gathered by a lifecycle operation.
func (s *Server) setRunning(running []bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	copy(s.running, running)
}

// subscribeSignals subscribes to the operating system signals exactly once and
// returns the channel where they are queued.
func (s *Server) subscribeSignals() chan os.Signal {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.signalChan != nil {
		return s.signalChan
	}

	signalChan := make(chan os.Signal, signalBufferSize)
	signal.Notify(signalChan, syscall.SIGHUP, syscall.SIGINT, syscall.SIGTERM, syscall.SIGQUIT)
	s.signalChan = signalChan

	return signalChan
}

// serveSignals processes signals until one of them makes the server exit.
func (s *Server) serveSignals(signalChan <-chan os.Signal) {
	for sig := range signalChan {
		code, exit := s.HandleSignal(sig)
		if exit {
			exitFunc := s.ExitFunc
			if exitFunc == nil {
				exitFunc = os.Exit
			}

			exitFunc(code)

			return
		}
	}
}

// HandleSignal reacts to a single signal delivered to the server, returning the
// process exit code and whether the process must exit after handling it.
//
// It is exported so the signal handling policy can be exercised (and its exit
// code observed) without having to deliver a real operating system signal.
func (s *Server) HandleSignal(sig os.Signal) (code int, exit bool) {
	switch sig {
	// kill -SIGHUP XXXX
	case syscall.SIGHUP:
		s.log("hungup")

		if err := s.Restart(); err != nil {
			s.log("Restart failed", "-", err.Error())

			return 1, true
		}

		return 0, false

	// kill -SIGINT XXXX or Ctrl+c
	case syscall.SIGINT:
		s.log("interrupt")

		return s.handleStopSignal()

	// kill -SIGTERM XXXX
	case syscall.SIGTERM:
		s.log("force stop")

		return s.handleStopSignal()

	// kill -SIGQUIT XXXX
	case syscall.SIGQUIT:
		s.log("stop and core dump")

		return s.handleStopSignal()

	default:
		s.log("Unknown signal.")
		_ = s.Stop()

		return 1, true
	}
}

// handleStopSignal stops all services and reports whether any stop failed.
func (s *Server) handleStopSignal() (int, bool) {
	if err := s.Stop(); err != nil {
		s.log("Stop failed", "-", err.Error())

		return 1, true
	}

	return 0, true
}

// RegisterService registers a service in this server, this server then will
// will control servicep's lifecycle.
func (s *Server) RegisterService(service service.Service) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.services = append(s.services, service)
	s.running = append(s.running, false)

	s.log("Register service", "-", service.String())

	return nil
}

// String implements fmt.Stringer interface and returns the string
// representation of this type.
func (s *Server) String() string {
	str := fmt.Sprintf("Name: %s - GUID: %s", s.Name, s.GUID)

	return str
}
