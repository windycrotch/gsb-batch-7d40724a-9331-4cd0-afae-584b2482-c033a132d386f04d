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
	"strings"
	"sync"
	"time"

	"github.com/Breeze0806/go-etl/config"
	coreconst "github.com/Breeze0806/go-etl/datax/common/config/core"
	"github.com/Breeze0806/go-etl/datax/core"
	"github.com/Breeze0806/go-etl/datax/core/statistics/container"
	"github.com/Breeze0806/go-etl/element"
	"github.com/Breeze0806/go-etl/schedule"
	"github.com/pingcap/errors"
)

// Container represents the environment for a group of tasks.
type Container struct {
	*core.BaseCotainer

	Err error

	jobID          int64
	taskGroupID    int64
	scheduler      *schedule.TaskSchduler
	wg             sync.WaitGroup
	tasks          *taskManager
	ctx            context.Context
	reportInterval time.Duration
	retryInterval  time.Duration
	sleepInterval  time.Duration
	retryMaxCount  int32
}

// NewContainer creates a task group container based on the JSON configuration conf.
// If jobID or taskGroupID is invalid, an error will be reported.
func NewContainer(ctx context.Context, conf *config.JSON) (c *Container, err error) {
	c = &Container{
		BaseCotainer: core.NewBaseCotainer(),
		tasks:        newTaskManager(),
		ctx:          ctx,
	}
	c.SetConfig(conf)
	c.SetMetrics(container.NewMetrics())
	c.jobID, err = c.Config().GetInt64(coreconst.DataxCoreContainerJobID)
	if err != nil {
		return nil, err
	}
	c.taskGroupID, err = c.Config().GetInt64(coreconst.DataxCoreContainerTaskGroupID)
	if err != nil {
		return nil, err
	}
	c.Metrics().Set("taskGroupID", c.taskGroupID)
	c.reportInterval = time.Duration(
		c.Config().GetInt64OrDefaullt(coreconst.DataxCoreContainerTaskGroupReportinterval, 1)) * time.Second
	c.sleepInterval = time.Duration(
		c.Config().GetInt64OrDefaullt(coreconst.DataxCoreContainerTaskGroupSleepinterval, 1)) * time.Second
	c.retryInterval = time.Duration(
		c.Config().GetInt64OrDefaullt(coreconst.DataxCoreContainerTaskFailoverRetryintervalinmsec, 1000)) * time.Millisecond
	c.retryMaxCount = int32(c.Config().GetInt64OrDefaullt(coreconst.DataxCoreContainerTaskFailoverMaxretrytimes, 1))
	log.Infof("datax job(%v) taskgruop(%v) reportInterval: %v retryInterval: %v retryMaxCount: %v config: %v",
		c.jobID, c.taskGroupID, c.reportInterval, c.retryInterval, c.retryMaxCount, conf)
	return
}

// JobID refers to the unique identifier for a job.
func (c *Container) JobID() int64 {
	return c.jobID
}

// TaskGroupID refers to the unique identifier for a group of tasks.
func (c *Container) TaskGroupID() int64 {
	return c.taskGroupID
}

// Do represents the execution action.
func (c *Container) Do() error {
	return c.Start()
}

// Start initiates the execution of tasks using the task scheduler based on the JSON configurations.
func (c *Container) Start() (err error) {
	log.Infof("datax job(%v) taskgruop(%v)  start", c.jobID, c.taskGroupID)
	defer log.Infof("datax job(%v) taskgruop(%v)  end", c.jobID, c.taskGroupID)
	var taskConfigs []*config.JSON
	if taskConfigs, err = c.Config().GetConfigArray(coreconst.DataxJobContent); err != nil {
		return err
	}
	c.scheduler = schedule.NewTaskSchduler(
		int(c.Config().GetInt64OrDefaullt(coreconst.DataxCoreContainerTaskGroupMaxWorkerNumber, 4)), len(taskConfigs))
	defer c.scheduler.Stop()
	log.Infof("datax job(%v) taskgruop(%v) manager config", c.jobID, c.taskGroupID)
	for i := range taskConfigs {
		var taskExecer *taskExecer

		taskExecer, err = newTaskExecer(c.ctx, taskConfigs[i], c.jobID, c.taskGroupID, 0)
		if err != nil {
			return err
		}
		// Add the task executor to the pending execution queue.
		c.tasks.pushRemain(taskExecer)
	}
	log.Infof("datax job(%v) taskgruop(%v) start tasks", c.jobID, c.taskGroupID)
	var tasks []*taskExecer
	for i := 0; i < len(taskConfigs); i++ {
		// Move tasks from the pending execution queue to the running queue.
		te, ok := c.tasks.popRemainAndAddRun()
		if !ok {
			continue
		}
		tasks = append(tasks, te)
		// Begin the execution of tasks.
		if err = c.startTaskExecer(te); err != nil {
			return
		}
	}
	log.Infof("datax job(%v) taskgruop(%v) manage tasks", c.jobID, c.taskGroupID)
	ticker := time.NewTicker(c.sleepInterval)
	defer ticker.Stop()
QueueLoop:
	// The task queue is not empty.
	for !c.tasks.isRunsEmpty() {
		for !c.tasks.isEmpty() {
			select {
			case <-c.ctx.Done():
				break QueueLoop
			default:
			}
			// Move tasks from the pending execution queue to the running queue.
			te, ok := c.tasks.popRemainAndAddRun()
			if !ok {
				select {
				case <-ticker.C:
				case <-c.ctx.Done():
					break QueueLoop
				}
				continue
			}
			// Never start another round once the group context is canceled.
			if c.ctx.Err() != nil {
				c.tasks.removeRun(te)
				break QueueLoop
			}
			if err = c.startTaskExecer(te); err != nil {
				return
			}
		}
		select {
		case <-c.ctx.Done():
			break QueueLoop
		case <-ticker.C:
		}
	}
	log.Infof("datax job(%v) taskgruop(%v) wait tasks end", c.jobID, c.taskGroupID)
	// Wait for all task watchers to complete.
	c.wg.Wait()
	// Cancellation always takes priority over task errors.
	if c.ctx.Err() != nil {
		return c.ctx.Err()
	}

	// Each task is recorded exactly once in tasks and te.Err holds the final
	// error of its last round, so every task error enters the summary once.
	b := &strings.Builder{}
	for _, t := range tasks {
		if t.Err != nil {
			b.WriteString(t.Err.Error())
			b.WriteByte(' ')
		}
	}

	if b.Len() != 0 {
		return errors.NewNoStackError(b.String())
	}

	return nil
}

// startTaskExecer initiates one execution round watcher for a task. A task is
// re-dispatched through the pending queue for every retry round, and each
// watcher owns exactly one round result.
func (c *Container) startTaskExecer(te *taskExecer) (err error) {
	log.Debugf("datax job(%v) taskgruop(%v) task(%v) push", c.jobID, c.taskGroupID, te.Key())
	c.wg.Add(1)
	var errChan <-chan error
	// Add the task to the scheduler.
	errChan, err = c.scheduler.Push(te)
	if err != nil {
		// Remove a task from the running queue when an error occurs.
		c.tasks.removeRun(te)
		c.wg.Done()
		return err
	}
	go c.watchTaskRound(te, errChan)
	return
}

// watchTaskRound waits for a single round's result and decides whether the
// task terminates or is re-queued for a clean retry round.
func (c *Container) watchTaskRound(te *taskExecer, errChan <-chan error) {
	log.Debugf("datax job(%v) taskgruop(%v) task(%v) start", c.jobID, c.taskGroupID, te.Key())
	defer func() {
		log.Debugf("datax job(%v) taskgruop(%v) task(%v) end", c.jobID, c.taskGroupID, te.Key())
		c.wg.Done()
	}()
	statsTimer := time.NewTicker(c.reportInterval)
	defer statsTimer.Stop()
	for {
		select {
		case roundErr := <-errChan:
			te.Err = roundErr

			// Cancellation wins over any task error: tear the round down
			// and leave the task out of the pending queue.
			if c.ctx.Err() != nil {
				te.Shutdown()
				c.tasks.removeRun(te)
				return
			}

			if roundErr == nil {
				// Successful completion: close both runners of this round and
				// keep the statistics of the successful round in metrics.
				te.Shutdown()
				c.tasks.removeRun(te)
				c.setStats(te)
				return
			}

			// Retry only when the writer declares failover support and the
			// configured maximum retry count has not been exceeded.
			if te.WriterSuportFailOverport() && te.AttemptCount() <= c.retryMaxCount {
				log.Debugf("datax job(%v) taskgruop(%v) task(%v) shutdown and retry. attemptCount: %v err: %v",
					c.jobID, c.taskGroupID, te.Key(), te.AttemptCount(), roundErr)
				// Completely close the previous round before the next one:
				// cancel its context, wait for both runners to stop and shut
				// both runners down. The next Do builds a fresh channel,
				// exchanger epoch and statistics, so no residual record or
				// counter can leak into the retry round.
				te.Shutdown()

				// Wait the configured retry interval, returning immediately
				// when the group context is canceled.
				if !c.waitRetryInterval() {
					c.tasks.removeRun(te)
					return
				}
				// Re-check cancellation after the timer wins the select so a
				// cancel racing the interval expiry never re-queues the task.
				if c.ctx.Err() != nil {
					c.tasks.removeRun(te)
					return
				}
				// Move the task from the running queue back to the pending
				// queue; the Start management loop dispatches the next clean
				// round through startTaskExecer.
				c.tasks.removeRunAndPushRemain(te)
				return
			}

			// Terminal failure: failover unsupported or retry budget exhausted.
			// Close the round and remove any statistics entry so a failed
			// task never publishes success statistics.
			te.Shutdown()
			c.tasks.removeRun(te)
			c.removeStats(te)
			return
		case <-c.ctx.Done():
			// The group was canceled while the round was still running.
			// Guarantee both runners are closed and do not re-queue.
			te.Shutdown()
			c.tasks.removeRun(te)
			return
		case <-statsTimer.C:
			c.setStats(te)
		}
	}
}

// waitRetryInterval waits for the configured retry interval. It returns
// true when the interval elapses and false when the task group context is
// canceled first.
func (c *Container) waitRetryInterval() bool {
	timer := time.NewTimer(c.retryInterval)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-c.ctx.Done():
		return false
	}
}

func (c *Container) setStats(te *taskExecer) {
	key := "metrics." + element.FormatInt64(te.taskID)
	stats := te.Stats()

	c.Metrics().Set(key, stats)
}

func (c *Container) removeStats(te *taskExecer) {
	key := "metrics." + element.FormatInt64(te.taskID)
	c.Metrics().Remove(key)
}
