// Copyright 2020 the go-etl Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package taskgroup

import (
	"context"
	"fmt"
	"sync"

	"github.com/Breeze0806/go-etl/config"
	coreconst "github.com/Breeze0806/go-etl/datax/common/config/core"
	"github.com/Breeze0806/go-etl/datax/common/plugin/loader"
	"github.com/Breeze0806/go-etl/datax/common/spi/writer"
	"github.com/Breeze0806/go-etl/datax/core/taskgroup/runner"
	"github.com/Breeze0806/go-etl/datax/core/transport/channel"
	"github.com/Breeze0806/go-etl/datax/core/transport/exchange"
	"github.com/pingcap/errors"
	"go.uber.org/atomic"
)

type taskExecer struct {
	Err error

	taskConf     *config.JSON // Task JSON Configuration - Configuration for a task in JSON format
	taskID       int64        // Task ID - Unique identifier for the task
	ctx          context.Context
	channel      *channel.Channel // Log Channel - Channel used for passing records between the runners of one round
	writerRunner runner.Runner    // Write Runner - Component responsible for writing operations in the task
	readerRunner runner.Runner    // Read Runner - Component responsible for reading operations in the task
	wg           sync.WaitGroup
	errors       chan error

	destroy      sync.Once
	key          string
	exchanger    *exchange.RecordExchanger
	cancalMutex  sync.Mutex         // Since the cancel function can be called by multiple threads, locking is required
	roundCtx     context.Context    // Context of the current execution round
	cancel       context.CancelFunc // Cancel Function - Function used to cancel the current round's execution
	channelMu    sync.RWMutex       // Guards the channel pointer published by prepareRound to Stats
	attemptCount *atomic.Int32      // Execution Count - Number of rounds the task has been executed
}

// newTaskExecer - Creates a new task executor based on the context (ctx), task configuration (taskConf), prefix key (prefixKey),
// and attempt count (attemptCount). It will report an error if the task ID does not exist, or if the configured writer or reader does not exist.

func newTaskExecer(ctx context.Context, taskConf *config.JSON,
	jobID, taskGroupID int64, attemptCount int) (t *taskExecer, err error) {
	t = &taskExecer{
		taskConf:     taskConf,
		errors:       make(chan error, 2),
		ctx:          ctx,
		attemptCount: atomic.NewInt32(int32(attemptCount)),
	}
	t.channel = channel.NewChannel(ctx, taskConf)

	t.taskID, err = taskConf.GetInt64(coreconst.TaskID)
	if err != nil {
		return nil, err
	}
	t.key = fmt.Sprintf("%v-%v-%v", jobID, taskGroupID, t.taskID)
	readName, writeName := "", ""
	readName, err = taskConf.GetString(coreconst.JobReaderName)
	if err != nil {
		return nil, err
	}

	writeName, err = taskConf.GetString(coreconst.JobWriterName)
	if err != nil {
		return nil, err
	}

	var readConf, writeConf *config.JSON
	readConf, err = taskConf.GetConfig(coreconst.JobReaderParameter)
	if err != nil {
		return nil, err
	}

	writeConf, err = taskConf.GetConfig(coreconst.JobWriterParameter)
	if err != nil {
		return nil, err
	}

	readTask, ok := loader.LoadReaderTask(readName)
	if !ok {
		return nil, errors.Errorf("reader task name (%v) does not exist", readName)
	}
	readTask.SetJobID(jobID)
	readTask.SetTaskGroupID(taskGroupID)
	readTask.SetTaskID(t.taskID)
	readTask.SetPluginJobConf(readConf)
	readTask.SetPeerPluginName(writeName)
	readTask.SetPeerPluginJobConf(writeConf)
	t.exchanger = exchange.NewRecordExchangerWithoutTransformer(t.channel)
	t.readerRunner = runner.NewReader(readTask, t.exchanger, t.key)

	writeTask, ok := loader.LoadWriterTask(writeName)
	if !ok {
		return nil, errors.Errorf("writer task name (%v) does not exist", writeName)
	}
	writeTask.SetJobID(jobID)
	writeTask.SetTaskGroupID(taskGroupID)
	writeTask.SetTaskID(t.taskID)
	writeTask.SetPluginJobConf(writeConf)
	writeTask.SetPeerPluginName(readName)
	writeTask.SetPeerPluginJobConf(readConf)
	t.writerRunner = runner.NewWriter(writeTask, t.exchanger, t.key)

	return
}

// prepareRound allocates a completely isolated execution epoch for one round:
// a cancellable round context (derived from the task group context), a fresh
// record channel with zeroed statistics and a fresh runner-result channel.
// The shared exchanger is rebound to the new channel and its shutdown flag is
// cleared. Consequently a retry round can never consume records or inherit
// statistics increments left by the previous round. The previous round must
// have been stopped and shut down before prepareRound is called again.
func (t *taskExecer) prepareRound() {
	roundCtx, cancel := context.WithCancel(t.ctx)

	t.cancalMutex.Lock()
	if t.cancel != nil {
		// Make sure a stale round cancellation cannot leave resources
		// running; Shutdown normally already invoked it.
		t.cancel()
	}
	t.roundCtx = roundCtx
	t.cancel = cancel
	t.cancalMutex.Unlock()

	t.errors = make(chan error, 2)

	ch := channel.NewChannel(roundCtx, t.taskConf)
	t.channelMu.Lock()
	t.channel = ch
	t.channelMu.Unlock()

	t.exchanger.ResetChannel(ch)
}

// roundContext returns the context for the current round, creating one if
// Start is invoked directly without a preceding Do/prepareRound.
func (t *taskExecer) roundContext() context.Context {
	t.cancalMutex.Lock()
	defer t.cancalMutex.Unlock()
	if t.roundCtx == nil {
		t.roundCtx, t.cancel = context.WithCancel(t.ctx)
	}
	return t.roundCtx
}

// Start - Executes the read runner and write runner in separate goroutines
func (t *taskExecer) Start() {
	ctx := t.roundContext()

	log.Debugf("taskExecer %v start to run writer", t.key)
	t.wg.Add(1)
	var writerWg sync.WaitGroup
	writerWg.Add(1)
	go func() {
		defer t.wg.Done()
		writerWg.Done()
		if err := t.writerRunner.Run(ctx); err != nil {
			log.Errorf("writer task(%v) fail, err: %v", t.Key(), err)
			t.errors <- err
		} else {
			t.errors <- nil
		}
	}()
	writerWg.Wait()

	log.Debugf("taskExecer %v start to run reader", t.key)
	var readerWg sync.WaitGroup
	t.wg.Add(1)
	readerWg.Add(1)
	go func() {
		defer t.wg.Done()
		readerWg.Done()
		if err := t.readerRunner.Run(ctx); err != nil {
			log.Errorf("reader task(%v) fail, err: %v", t.Key(), err)
			t.errors <- err
		} else {
			t.errors <- nil
		}
	}()
	readerWg.Wait()
}

// AttemptCount - Number of attempts made to execute the task
func (t *taskExecer) AttemptCount() int32 {
	return t.attemptCount.Load()
}

// Do - The execution function for exactly one round of the task.
// It returns as soon as either runner fails (so the container can shut the
// round down and cancel the other runner) or both runners report success.
// The attempt counter is incremented once per round.
func (t *taskExecer) Do() (err error) {
	// If the task group context is already canceled, never start another
	// round: this closes the race between a retry wait completing and the
	// group being canceled.
	if err = t.ctx.Err(); err != nil {
		log.Debugf("taskExecer %v do skipped, context already canceled: %v", t.key, err)
		return err
	}
	log.Debugf("taskExecer %v start to do", t.key)
	defer func() {
		t.attemptCount.Inc()
		log.Debugf("taskExecer %v end to do", t.key)
	}()

	// Fresh channel/exchanger/result epoch for this round.
	t.prepareRound()
	// Execute Read-Write Runner - Executes the runner responsible for both reading and writing operations
	t.Start()
	log.Debugf("taskExecer %v do wait runner stop", t.key)
	cnt := 0
	for {
		select {
		case err := <-t.errors:
			if err != nil {
				return err
			}
			cnt++
			if cnt == 2 {
				return nil
			}
		case <-t.ctx.Done():
			// The task group was canceled while the round was running.
			return t.ctx.Err()
		}
	}
}

// Key - A keyword or identifier used in the context of the task
func (t *taskExecer) Key() string {
	return t.key
}

// WriterSupportsFailover - Indicates whether the writer supports failover or error retry mechanisms
func (t *taskExecer) WriterSuportFailOverport() bool {
	task, ok := t.writerRunner.Plugin().(writer.Task)
	if !ok {
		return false
	}
	return task.SupportFailOver()
}

// Shutdown terminates the current round and guarantees that both the reader
// and writer runners are closed. It cancels the round context (which also
// unblocks records blocked on the round-bound channel), waits for the runner
// goroutines to exit, and then invokes Shutdown on both runners. It is safe
// to call after a round has finished and may be invoked more than once.
func (t *taskExecer) Shutdown() {
	log.Debugf("taskExecer %v starts to shutdown", t.key)
	defer log.Debugf("taskExecer %v ends to shutdown", t.key)

	t.cancalMutex.Lock()
	cancel := t.cancel
	t.cancalMutex.Unlock()
	if cancel != nil {
		cancel()
	}

	log.Debugf("taskExecer %v shutdown wait runner stop", t.key)
	t.wg.Wait()

	log.Debugf("taskExecer %v shutdown reader", t.key)
	if err := t.readerRunner.Shutdown(); err != nil {
		log.Errorf("taskExecer %v reader runner shutdown fail, err: %v", t.key, err)
	}

	log.Debugf("taskExecer %v shutdown writer", t.key)
	if err := t.writerRunner.Shutdown(); err != nil {
		log.Errorf("taskExecer %v writer runner shutdown fail, err: %v", t.key, err)
	}
}

// Stats - Information or metrics related to the task's execution
type Stats struct {
	TaskID  int64             `json:"taskID"`
	Channel channel.StatsJSON `json:"channel"`
}

// Get Stats - Retrieves the statistical information related to the task's execution
func (t *taskExecer) Stats() Stats {
	t.channelMu.RLock()
	ch := t.channel
	t.channelMu.RUnlock()
	return Stats{
		TaskID:  t.taskID,
		Channel: ch.StatsJSON(),
	}
}
