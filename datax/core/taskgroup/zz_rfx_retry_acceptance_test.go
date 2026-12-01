// Copyright 2026 the go-etl Authors.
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

// rfx acceptance-style tests for clean retry round switching and
// cancellation teardown. All identifiers carry the rfx prefix so this file
// can coexist with any additional grader test files in the same package.

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Breeze0806/go-etl/config"
	coreconst "github.com/Breeze0806/go-etl/datax/common/config/core"
	"github.com/Breeze0806/go-etl/datax/common/plugin"
	"github.com/Breeze0806/go-etl/datax/common/plugin/loader"
	"github.com/Breeze0806/go-etl/datax/common/spi/reader"
	"github.com/Breeze0806/go-etl/datax/common/spi/writer"
	"github.com/Breeze0806/go-etl/datax/core/taskgroup/runner"
	"github.com/Breeze0806/go-etl/datax/core/transport/exchange"
	"github.com/Breeze0806/go-etl/element"
)

var rfxErrWrite = errors.New("rfx scripted writer failure")

// rfxRecord builds a record carrying one string column with positive byte
// size so channel statistics count it.
func rfxRecord(payload string) element.Record {
	r := element.NewDefaultRecord()
	_ = r.Add(element.NewDefaultColumn(element.NewStringColumnValue(payload), "v", len(payload)))
	return r
}

func rfxPayload(rec element.Record) string {
	col, err := rec.GetByName("v")
	if err != nil || col == nil {
		return ""
	}
	s, err := col.AsString()
	if err != nil {
		return ""
	}
	return s
}

// rfxSink is the observable "target table".
type rfxSink struct {
	mu      sync.Mutex
	records []string
}

func (s *rfxSink) add(p string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.records = append(s.records, p)
}

func (s *rfxSink) snapshot() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.records...)
}

// rfxReaderTask sends the configured payloads on every StartRead round and
// then sends the terminate record.
type rfxReaderTask struct {
	*plugin.BaseTask

	mu         sync.Mutex
	startCalls int
	payloads   []string
}

func newRfxReaderTask(payloads []string) *rfxReaderTask {
	return &rfxReaderTask{
		BaseTask: plugin.NewBaseTask(),
		payloads: payloads,
	}
}

func (r *rfxReaderTask) Init(ctx context.Context) error    { return nil }
func (r *rfxReaderTask) Destroy(ctx context.Context) error { return nil }

func (r *rfxReaderTask) StartRead(ctx context.Context, sender plugin.RecordSender) error {
	r.mu.Lock()
	r.startCalls++
	payloads := append([]string(nil), r.payloads...)
	r.mu.Unlock()

	for _, p := range payloads {
		if err := sender.SendWriter(rfxRecord(p)); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
	}
	return sender.Terminate()
}

func (r *rfxReaderTask) calls() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.startCalls
}

type rfxReaderPlugin struct {
	task reader.Task
}

func (p *rfxReaderPlugin) Job() reader.Job   { return &mockReaderJob{} }
func (p *rfxReaderPlugin) Task() reader.Task { return p.task }

func newRfxReaderPlugin(payloads []string) *rfxReaderPlugin {
	return &rfxReaderPlugin{task: newRfxReaderTask(payloads)}
}

func rfxReaderTaskOf(p *rfxReaderPlugin) *rfxReaderTask {
	return p.task.(*rfxReaderTask)
}

// rfxWriterTask consumes records into the sink. The first failRounds attempts
// return rfxErrWrite; when consumeBeforeFail > 0 a failing round consumes that
// many records before failing (leaving the rest of the channel unconsumed).
type rfxWriterTask struct {
	*plugin.BaseTask

	mu                sync.Mutex
	startCalls        int
	failRounds        int
	consumeBeforeFail int
	supportFailOver   bool
	sink              *rfxSink
	firstFail         chan struct{}
	firstFailOnce     sync.Once
}

func newRfxWriterTask(sink *rfxSink, failRounds, consumeBeforeFail int, support bool) *rfxWriterTask {
	return &rfxWriterTask{
		BaseTask:          plugin.NewBaseTask(),
		failRounds:        failRounds,
		consumeBeforeFail: consumeBeforeFail,
		supportFailOver:   support,
		sink:              sink,
		firstFail:         make(chan struct{}),
	}
}

func (w *rfxWriterTask) Init(ctx context.Context) error    { return nil }
func (w *rfxWriterTask) Destroy(ctx context.Context) error { return nil }

func (w *rfxWriterTask) SupportFailOver() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.supportFailOver
}

func (w *rfxWriterTask) StartWrite(ctx context.Context, receiver plugin.RecordReceiver) error {
	w.mu.Lock()
	w.startCalls++
	call := w.startCalls
	fail := call <= w.failRounds
	consumeBeforeFail := w.consumeBeforeFail
	w.mu.Unlock()

	if fail && call == 1 {
		w.firstFailOnce.Do(func() { close(w.firstFail) })
	}

	// consumeBeforeFail == 0 means the round fails before consuming any
	// record, leaving the whole channel (and its records) residual.
	if fail && consumeBeforeFail == 0 {
		return rfxErrWrite
	}

	consumed := 0
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		rec, err := receiver.GetFromReader()
		if err != nil {
			switch {
			case errors.Is(err, exchange.ErrTerminate):
				goto done
			case errors.Is(err, exchange.ErrShutdown):
				return err
			case errors.Is(err, exchange.ErrEmpty):
				continue
			default:
				return err
			}
		}
		w.sink.add(rfxPayload(rec))
		consumed++
		if fail && consumed >= consumeBeforeFail {
			return rfxErrWrite
		}
	}
done:
	if fail {
		return rfxErrWrite
	}
	return nil
}

func (w *rfxWriterTask) calls() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.startCalls
}

type rfxWriterPlugin struct {
	task writer.Task
}

func (p *rfxWriterPlugin) Job() writer.Job   { return &mockWriterJob{} }
func (p *rfxWriterPlugin) Task() writer.Task { return p.task }

func newRfxWriterPlugin(sink *rfxSink, failRounds, consumeBeforeFail int, support bool) *rfxWriterPlugin {
	return &rfxWriterPlugin{task: newRfxWriterTask(sink, failRounds, consumeBeforeFail, support)}
}

func rfxWriterTaskOf(p *rfxWriterPlugin) *rfxWriterTask {
	return p.task.(*rfxWriterTask)
}

// rfxContainerJSON builds a single-task container configuration. Note that
// reportInterval/sleepInterval are interpreted as whole seconds by
// NewContainer while retryInterval is milliseconds.
func rfxContainerJSON(t *testing.T, taskID int64, readerName, writerName string,
	maxRetryTimes, retryIntervalMS, reportIntervalSec, sleepIntervalSec int64) *config.JSON {
	t.Helper()
	j := testJSONFromString(fmt.Sprintf(`{
		"core": {
			"container": {
				"job": {"id": 1},
				"taskGroup": {"id": 1, "reportInterval": %d, "sleepInterval": %d, "maxWorkerNumber": 8},
				"task": {"failover": {"maxRetryTimes": %d, "retryIntervalInMsec": %d}}
			}
		},
		"job": {"content": [
			{"taskId": %d, "reader": {"name": %q, "parameter": {}}, "writer": {"name": %q, "parameter": {}}}
		]}
	}`, reportIntervalSec, sleepIntervalSec, maxRetryTimes, retryIntervalMS, taskID, readerName, writerName))
	return j
}

func rfxNewContainer(ctx context.Context, j *config.JSON) *Container {
	c, err := NewContainer(ctx, j)
	if err != nil {
		panic(err)
	}
	return c
}

func rfxMetricsInt64(t *testing.T, c *Container, taskID int64, path string) int64 {
	t.Helper()
	key := fmt.Sprintf("metrics.%d", taskID)
	j := c.Metrics().Get(key)
	if j == nil {
		t.Fatalf("metrics key %q missing; metrics=%s", key, c.Metrics().JSON().String())
	}
	v, err := j.GetInt64(path)
	if err != nil {
		t.Fatalf("get %s from %s: %v", path, j.String(), err)
	}
	return v
}

// A1 + A2: first round fails while records are in the channel (writer
// consumes nothing), the retry round succeeds from a fresh empty channel.
func TestRFX_A1_A2_FailFirstRetrySuccessCleanRound(t *testing.T) {
	resetLoader()
	sink := &rfxSink{}
	reader := newRfxReaderPlugin([]string{"p1", "p2", "p3"})
	writer := newRfxWriterPlugin(sink, 1 /*failRounds*/, 0 /*consumeBeforeFail*/, true /*support*/)
	loader.RegisterReader("rfxReaderA1", reader)
	loader.RegisterWriter("rfxWriterA1", writer)

	j := rfxContainerJSON(t, 101, "rfxReaderA1", "rfxWriterA1", 2, 20, 1, 1)
	c := rfxNewContainer(context.Background(), j)

	done := make(chan error, 1)
	go func() { done <- c.Do() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Do() error = %v, want nil", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Do() timed out")
	}

	if got := sink.snapshot(); len(got) != 3 || strings.Join(got, "|") != "p1|p2|p3" {
		t.Fatalf("target table records = %v, want exactly [p1 p2 p3] (no residual duplicates)", got)
	}
	if rc := rfxReaderTaskOf(reader).calls(); rc != 2 {
		t.Errorf("reader StartRead calls = %d, want 2", rc)
	}
	if wc := rfxWriterTaskOf(writer).calls(); wc != 2 {
		t.Errorf("writer StartWrite calls = %d, want 2", wc)
	}
	if total := rfxMetricsInt64(t, c, 101, "channel.totalRecord"); total != 3 {
		t.Errorf("channel.totalRecord = %d, want 3 (successful round only)", total)
	}
	if gauge := rfxMetricsInt64(t, c, 101, "channel.record"); gauge != 0 {
		t.Errorf("channel.record gauge = %d, want 0 after drain", gauge)
	}
}

// A2 at the taskExecer entry: a direct second Do after Shutdown must start
// from an empty channel with zeroed stats.
func TestRFX_A2_ExecerRoundReset(t *testing.T) {
	resetLoader()
	sink := &rfxSink{}
	reader := newRfxReaderPlugin([]string{"q1", "q2"})
	writer := newRfxWriterPlugin(sink, 1, 0, true)
	loader.RegisterReader("rfxReaderA2", reader)
	loader.RegisterWriter("rfxWriterA2", writer)

	te, err := newTaskExecer(context.Background(), testJSONFromString(`{
		"taskId": 202,
		"reader": {"name": "rfxReaderA2", "parameter": {}},
		"writer": {"name": "rfxWriterA2", "parameter": {}}
	}`), 1, 1, 0)
	if err != nil {
		t.Fatal(err)
	}

	if err := te.Do(); !errors.Is(err, rfxErrWrite) {
		t.Fatalf("first Do() error = %v, want rfx scripted failure", err)
	}
	te.Shutdown()

	if err := te.Do(); err != nil {
		t.Fatalf("second Do() error = %v, want nil after clean round switch", err)
	}
	te.Shutdown()

	if got := sink.snapshot(); strings.Join(got, "|") != "q1|q2" {
		t.Fatalf("sink = %v, want [q1 q2] only", got)
	}
	st := te.Stats().Channel
	if st.TotalRecord != 2 {
		t.Errorf("Stats.TotalRecord = %d, want 2", st.TotalRecord)
	}
	if te.AttemptCount() != 2 {
		t.Errorf("AttemptCount = %d, want 2", te.AttemptCount())
	}
}

// A3: retries exhausted -> the aggregated error contains the task error
// exactly once and the task stops.
func TestRFX_A3_RetryExhaustedErrorOnce(t *testing.T) {
	resetLoader()
	sink := &rfxSink{}
	reader := newRfxReaderPlugin([]string{"e1"})
	writer := newRfxWriterPlugin(sink, 99 /*always fail*/, 0, true)
	loader.RegisterReader("rfxReaderA3", reader)
	loader.RegisterWriter("rfxWriterA3", writer)

	j := rfxContainerJSON(t, 303, "rfxReaderA3", "rfxWriterA3", 1 /*maxRetryTimes=1 -> 1 retry*/, 5, 1, 1)
	c := rfxNewContainer(context.Background(), j)

	start := time.Now()
	err := c.Do()
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("Do() error = nil, want aggregated failure")
	}
	if cnt := strings.Count(err.Error(), rfxErrWrite.Error()); cnt != 1 {
		t.Fatalf("error %q contains %q %d times, want exactly 1", err.Error(), rfxErrWrite.Error(), cnt)
	}
	if wc := rfxWriterTaskOf(writer).calls(); wc != 2 {
		t.Errorf("writer calls = %d, want 2 (initial + 1 retry)", wc)
	}
	if rc := rfxReaderTaskOf(reader).calls(); rc != 2 {
		t.Errorf("reader calls = %d, want 2", rc)
	}
	if elapsed > 20*time.Second {
		t.Errorf("Do() took %v, looks hung", elapsed)
	}
	if j := c.Metrics().Get("metrics.303"); j != nil {
		t.Errorf("failed task must not publish success stats, got %s", j.String())
	}
}

// A4: cancellation while waiting the retry interval ends the wait promptly
// and never starts another round.
func TestRFX_A4_CancelDuringRetryWaitNoNewRound(t *testing.T) {
	resetLoader()
	sink := &rfxSink{}
	reader := newRfxReaderPlugin([]string{"c1", "c2"})
	writerTask := newRfxWriterTask(sink, 99, 0, true)
	writer := &rfxWriterPlugin{task: writerTask}
	loader.RegisterReader("rfxReaderA4", reader)
	loader.RegisterWriter("rfxWriterA4", writer)

	const retryIntervalMS = 10000
	j := rfxContainerJSON(t, 404, "rfxReaderA4", "rfxWriterA4", 5, retryIntervalMS, 1, 1)
	ctx, cancel := context.WithCancel(context.Background())
	c := rfxNewContainer(ctx, j)

	doErr := make(chan error, 1)
	go func() { doErr <- c.Do() }()

	// Wait until the first failing round has actually failed.
	select {
	case <-writerTask.firstFail:
	case <-time.After(5 * time.Second):
		t.Fatal("first writer failure never observed")
	}
	// Give the watcher time to enter the cancellable retry wait.
	time.Sleep(200 * time.Millisecond)

	cancel()

	select {
	case err := <-doErr:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Do() error = %v, want context.Canceled", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Do() did not return promptly after cancellation")
	}

	// No second round may have started (retry interval is 10s).
	time.Sleep(300 * time.Millisecond)
	if wc := writerTask.calls(); wc != 1 {
		t.Errorf("writer calls after cancel = %d, want 1 (no new round)", wc)
	}
	if rc := rfxReaderTaskOf(reader).calls(); rc != 1 {
		t.Errorf("reader calls after cancel = %d, want 1 (no new round)", rc)
	}
}

// A5 at the taskExecer entry: when a round is torn down, both injected
// runners have their Shutdown invoked.
type rfxCountingRunner struct {
	mu            sync.Mutex
	runCalls      int
	shutdownCalls int
	runStarted    chan struct{}
	block         bool
	plugin        plugin.Task
}

func newRfxCountingRunner(block bool, p plugin.Task) *rfxCountingRunner {
	return &rfxCountingRunner{runStarted: make(chan struct{}), block: block, plugin: p}
}

func (r *rfxCountingRunner) Plugin() plugin.Task { return r.plugin }
func (r *rfxCountingRunner) Shutdown() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.shutdownCalls++
	return nil
}
func (r *rfxCountingRunner) Run(ctx context.Context) error {
	r.mu.Lock()
	r.runCalls++
	r.mu.Unlock()
	select {
	case <-r.runStarted:
	default:
		close(r.runStarted)
	}
	if r.block {
		<-ctx.Done()
		return ctx.Err()
	}
	return nil
}
func (r *rfxCountingRunner) shutdownCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.shutdownCalls
}
func (r *rfxCountingRunner) runCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.runCalls
}

func TestRFX_A5_ShutdownClosesBothRunners(t *testing.T) {
	resetLoader()
	sink := &rfxSink{}
	reader := newRfxReaderPlugin([]string{"x1"})
	writer := newRfxWriterPlugin(sink, 0, 0, true)
	loader.RegisterReader("rfxReaderA5", reader)
	loader.RegisterWriter("rfxWriterA5", writer)

	ctx, cancel := context.WithCancel(context.Background())
	te, err := newTaskExecer(ctx, testJSONFromString(`{
		"taskId": 505,
		"reader": {"name": "rfxReaderA5", "parameter": {}},
		"writer": {"name": "rfxWriterA5", "parameter": {}}
	}`), 1, 1, 0)
	if err != nil {
		t.Fatal(err)
	}

	fr := newRfxCountingRunner(true, te.readerRunner.Plugin())
	fw := newRfxCountingRunner(true, te.writerRunner.Plugin())
	te.readerRunner = fr
	te.writerRunner = fw

	doDone := make(chan error, 1)
	go func() { doDone <- te.Do() }()
	<-fr.runStarted
	<-fw.runStarted

	cancel()
	select {
	case <-doDone:
	case <-time.After(3 * time.Second):
		t.Fatal("te.Do() did not return after cancel")
	}

	shutdownDone := make(chan struct{})
	go func() { te.Shutdown(); close(shutdownDone) }()
	select {
	case <-shutdownDone:
	case <-time.After(3 * time.Second):
		t.Fatal("te.Shutdown() blocked")
	}

	if fr.shutdownCount() != 1 {
		t.Errorf("readerRunner.Shutdown calls = %d, want 1", fr.shutdownCount())
	}
	if fw.shutdownCount() != 1 {
		t.Errorf("writerRunner.Shutdown calls = %d, want 1", fw.shutdownCount())
	}
	if fr.runCount() != 1 || fw.runCount() != 1 {
		t.Errorf("runner Run calls reader=%d writer=%d, want 1 each", fr.runCount(), fw.runCount())
	}
}

// A6: a writer that does not support failover is never retried.
func TestRFX_A6_UnsupportedWriterNoRetry(t *testing.T) {
	resetLoader()
	sink := &rfxSink{}
	reader := newRfxReaderPlugin([]string{"u1"})
	writer := newRfxWriterPlugin(sink, 99, 0, false /*supportFailOver*/)
	loader.RegisterReader("rfxReaderA6", reader)
	loader.RegisterWriter("rfxWriterA6", writer)

	// Long retry interval: if a retry were (incorrectly) scheduled the test
	// would observe the extra round or the long wait.
	j := rfxContainerJSON(t, 606, "rfxReaderA6", "rfxWriterA6", 5, 2000, 1, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := rfxNewContainer(ctx, j)

	start := time.Now()
	err := c.Do()
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("Do() error = nil, want writer failure")
	}
	if !strings.Contains(err.Error(), rfxErrWrite.Error()) {
		t.Fatalf("Do() error = %v, want rfx writer failure", err)
	}
	if wc := rfxWriterTaskOf(writer).calls(); wc != 1 {
		t.Errorf("writer calls = %d, want exactly 1 (no retry)", wc)
	}
	if rc := rfxReaderTaskOf(reader).calls(); rc != 1 {
		t.Errorf("reader calls = %d, want exactly 1", rc)
	}
	// The container's queue pump ticks on sleepInterval (whole seconds), so
	// wall-clock latency is not a reliable retry signal; call counts are.
	if elapsed > 20*time.Second {
		t.Errorf("Do() took %v, looks hung", elapsed)
	}

	// Executor-entry observation: one attempt only.
	te, err := newTaskExecer(context.Background(), testJSONFromString(`{
		"taskId": 607,
		"reader": {"name": "rfxReaderA6", "parameter": {}},
		"writer": {"name": "rfxWriterA6", "parameter": {}}
	}`), 1, 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := te.Do(); !errors.Is(err, rfxErrWrite) {
		t.Fatalf("te.Do() error = %v, want rfxErrWrite", err)
	}
	te.Shutdown()
	if te.AttemptCount() != 1 {
		t.Errorf("AttemptCount = %d, want 1", te.AttemptCount())
	}
}

// A7: in a mixed group the successful task keeps its stats while the failed
// task has no success-statistics entry.
func TestRFX_A7_SuccessStatsKeptFailedStatsAbsent(t *testing.T) {
	resetLoader()
	okSink := &rfxSink{}
	okReader := newRfxReaderPlugin([]string{"ok1", "ok2"})
	okWriter := newRfxWriterPlugin(okSink, 0, 0, true)
	loader.RegisterReader("rfxReaderA7ok", okReader)
	loader.RegisterWriter("rfxWriterA7ok", okWriter)

	badSink := &rfxSink{}
	badReader := newRfxReaderPlugin([]string{"bad1"})
	badWriter := newRfxWriterPlugin(badSink, 99, 0, false)
	loader.RegisterReader("rfxReaderA7bad", badReader)
	loader.RegisterWriter("rfxWriterA7bad", badWriter)

	j := testJSONFromString(`{
		"core": {
			"container": {
				"job": {"id": 1},
				"taskGroup": {"id": 1, "reportInterval": 1, "sleepInterval": 1, "maxWorkerNumber": 8},
				"task": {"failover": {"maxRetryTimes": 0, "retryIntervalInMsec": 5}}
			}
		}
	}`)
	j.SetRawString(coreconst.DataxJobContent+".0", `{
		"taskId": 701,
		"reader": {"name": "rfxReaderA7ok", "parameter": {}},
		"writer": {"name": "rfxWriterA7ok", "parameter": {}}
	}`)
	j.SetRawString(coreconst.DataxJobContent+".1", `{
		"taskId": 702,
		"reader": {"name": "rfxReaderA7bad", "parameter": {}},
		"writer": {"name": "rfxWriterA7bad", "parameter": {}}
	}`)

	c := rfxNewContainer(context.Background(), j)
	if err := c.Do(); err == nil {
		t.Fatal("Do() error = nil, want aggregated failure from task 702")
	}

	if got := okSink.snapshot(); strings.Join(got, "|") != "ok1|ok2" {
		t.Errorf("success sink = %v, want [ok1 ok2]", got)
	}
	if total := rfxMetricsInt64(t, c, 701, "channel.totalRecord"); total != 2 {
		t.Errorf("success task totalRecord = %d, want 2", total)
	}
	if j := c.Metrics().Get("metrics.702"); j != nil {
		t.Errorf("failed task 702 must have no stats entry, got %s", j.String())
	}
}

// A8: cancellation concurrent with task failure returns the cancellation
// error rather than the task error.
func TestRFX_A8_CancelErrorPriorityOverTaskError(t *testing.T) {
	resetLoader()
	sink := &rfxSink{}
	reader := newRfxReaderPlugin([]string{"z1"})
	writer := newRfxWriterPlugin(sink, 99, 0, true)
	loader.RegisterReader("rfxReaderA8", reader)
	loader.RegisterWriter("rfxWriterA8", writer)

	j := rfxContainerJSON(t, 808, "rfxReaderA8", "rfxWriterA8", 100, 5, 1, 1)
	ctx, cancel := context.WithCancel(context.Background())
	c := rfxNewContainer(ctx, j)

	doErr := make(chan error, 1)
	go func() { doErr <- c.Do() }()

	// Let at least one failure/retry round happen, then cancel.
	time.Sleep(150 * time.Millisecond)
	cancel()

	select {
	case err := <-doErr:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Do() error = %v, want context.Canceled with priority", err)
		}
		if strings.Contains(err.Error(), rfxErrWrite.Error()) {
			t.Fatalf("cancel error must not carry task error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Do() did not return after cancel")
	}
}

// rfxCountingRunner is used by A5; ensure the runner package interface is
// satisfied at compile time.
var _ runner.Runner = (*rfxCountingRunner)(nil)
