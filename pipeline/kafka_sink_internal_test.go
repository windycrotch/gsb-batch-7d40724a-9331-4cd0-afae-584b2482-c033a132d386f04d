package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/vnvo/prensio/config"
	"github.com/vnvo/prensio/pipeline/cdc_event"
)

func newTestSinkWithWriter(w messageWriter) *CDCKafkaSink {
	sink := newKafkaSinkWithWriter(&config.KafkaSink{Name: "t", Addr: "localhost:9092"}, w)
	sink.retryBackoff = func(attempt int) time.Duration { return time.Millisecond }
	return sink
}

// The single-insert end-to-end payload behaviour is preserved: topic, key and
// JSON body are produced exactly as before, with no extra wrapping.
func TestKafkaSink_PreservesEventPayload(t *testing.T) {
	w := &fakeKafkaWriter{}
	sink := newTestSinkWithWriter(w)

	e := newTestEvent("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee:30")
	if err := sink.Write([]cdc_event.CDCEvent{e}, context.Background()); err != nil {
		t.Fatalf("Write: %v", err)
	}

	if len(w.messages) != 1 {
		t.Fatalf("expected 1 kafka message, got %d", len(w.messages))
	}
	m := w.messages[0]
	if m.Topic != e.Kafka.Topic {
		t.Fatalf("topic = %q, want %q", m.Topic, e.Kafka.Topic)
	}
	if string(m.Key) != e.Kafka.Key {
		t.Fatalf("key = %q, want %q", string(m.Key), e.Kafka.Key)
	}

	var payload map[string]interface{}
	if err := json.Unmarshal(m.Value, &payload); err != nil {
		t.Fatalf("payload is not valid JSON: %v", err)
	}
	if payload["schema"] != e.Schema || payload["table"] != e.Table || payload["action"] != e.Action {
		t.Fatalf("payload fields changed: %v", payload)
	}
	if _, ok := payload["after"]; !ok {
		t.Fatal("payload is missing the 'after' field")
	}
	if _, ok := payload["meta"]; !ok {
		t.Fatal("payload is missing the 'meta' field")
	}
	if _, ok := payload["kafka"]; !ok {
		t.Fatal("payload is missing the 'kafka' field")
	}
}

func TestKafkaSink_RetriesAndSucceeds(t *testing.T) {
	w := &fakeKafkaWriter{failures: 2, failErr: errors.New("boom")}
	sink := newTestSinkWithWriter(w)

	if err := sink.Write([]cdc_event.CDCEvent{newTestEvent(gtid(1))}, context.Background()); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if w.attempts != 3 {
		t.Fatalf("expected 3 attempts, got %d", w.attempts)
	}
	if len(w.messages) != 1 {
		t.Fatalf("expected 1 delivered message, got %d", len(w.messages))
	}
}

func TestKafkaSink_RetryExhaustionReturnsError(t *testing.T) {
	w := &fakeKafkaWriter{failures: kafkaWriteAttempts + 10, failErr: errors.New("permanent outage")}
	sink := newTestSinkWithWriter(w)

	err := sink.Write([]cdc_event.CDCEvent{newTestEvent(gtid(2))}, context.Background())
	if err == nil {
		t.Fatal("expected error after retries exhausted")
	}
	if w.attempts != kafkaWriteAttempts {
		t.Fatalf("expected exactly %d attempts, got %d", kafkaWriteAttempts, w.attempts)
	}
	if len(w.messages) != 0 {
		t.Fatal("failed batch must not be delivered")
	}
}

func TestKafkaSink_ContextCancellationStopsRetries(t *testing.T) {
	w := &fakeKafkaWriter{failures: 1000, failErr: errors.New("boom")}
	sink := newTestSinkWithWriter(w)
	// Long, deterministic backoff so the retry is demonstrably interrupted
	// rather than racing the timer.
	sink.retryBackoff = func(attempt int) time.Duration { return 10 * time.Second }

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- sink.Write([]cdc_event.CDCEvent{newTestEvent(gtid(3))}, ctx) }()

	// Wait until the first attempt has failed and the retry backoff is active.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && w.attemptCount() < 1 {
		time.Sleep(time.Millisecond)
	}
	if w.attemptCount() < 1 {
		t.Fatal("first write attempt never happened")
	}

	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Write error = %v, want context.Canceled", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Write did not return after context cancellation")
	}

	// The interrupted retry must never have delivered a message.
	if w.messageCount() != 0 {
		t.Fatalf("cancelled write delivered %d messages", w.messageCount())
	}
}

func TestKafkaSink_CloseThenWriteFailsAndNothingIsSent(t *testing.T) {
	w := &fakeKafkaWriter{}
	sink := newTestSinkWithWriter(w)

	if err := sink.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if !w.closed {
		t.Fatal("underlying writer was not closed")
	}

	if err := sink.Write([]cdc_event.CDCEvent{newTestEvent(gtid(4))}, context.Background()); !errors.Is(err, ErrSinkClosed) {
		t.Fatalf("Write after Close = %v, want ErrSinkClosed", err)
	}
	if len(w.messages) != 0 {
		t.Fatal("no message may be sent after Close")
	}

	// Idempotent.
	if err := sink.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

// A write that starts before Close is allowed to complete; the closed flag is
// only enforced on subsequent writes (no write into a closed writer).
func TestKafkaSink_WriteInflightThenClose(t *testing.T) {
	w := &fakeKafkaWriter{}
	sink := newTestSinkWithWriter(w)

	if err := sink.Write([]cdc_event.CDCEvent{newTestEvent(gtid(5))}, context.Background()); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := sink.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if len(w.messages) != 1 {
		t.Fatalf("in-flight write should have completed, got %d messages", len(w.messages))
	}
}

// Ensure the production writer type still satisfies the seam interface.
func TestKafkaSink_ProductionWriterSatisfiesInterface(t *testing.T) {
	var _ messageWriter = (*kafka.Writer)(nil)
}
