package pipeline

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/siddontang/go-log/log"
	"github.com/vnvo/prensio/config"
	"github.com/vnvo/prensio/pipeline/cdc_event"
)

// ErrSinkClosed is returned when Write is attempted after the sink has been
// closed. After Close returns, no message may reach Kafka.
var ErrSinkClosed = errors.New("kafka sink is closed")

// kafkaWriteAttempts is the maximum number of broker write attempts made for
// a single event batch before the failure is surfaced to the pipeline.
const kafkaWriteAttempts = 5

// messageWriter is the subset of *kafka.Writer used by the sink. It is the
// seam that lets the local tests drive deterministic failures without a
// broker.
type messageWriter interface {
	WriteMessages(ctx context.Context, msgs ...kafka.Message) error
	Close() error
}

type EventSink interface {
	Write(msgs []cdc_event.CDCEvent, ctx context.Context) error
	Close() error
}

type CDCKafkaSink struct {
	conf *config.KafkaSink
	w    messageWriter

	mu     sync.Mutex
	closed bool

	// retryBackoff is overridable in tests; production callers use the
	// values computed in NewCDCKafkaSink.
	retryBackoff func(attempt int) time.Duration
}

func NewCDCKafkaSink(conf *config.KafkaSink) *CDCKafkaSink {
	addrs := conf.GetAddrList() // []string{"localhost:29092", "localhost:39092", "localhost:49092"}

	k := kafka.Writer{
		Addr:                   kafka.TCP(addrs...),
		RequiredAcks:           1,
		AllowAutoTopicCreation: true,
		BatchTimeout:           time.Millisecond * 5,
		WriteBackoffMin:        time.Millisecond * 5,
		WriteBackoffMax:        time.Millisecond * 100,
		BatchBytes:             10240,
	}

	return newKafkaSinkWithWriter(conf, &k)
}

func newKafkaSinkWithWriter(conf *config.KafkaSink, w messageWriter) *CDCKafkaSink {
	return &CDCKafkaSink{
		conf: conf,
		w:    w,
		retryBackoff: func(attempt int) time.Duration {
			return time.Millisecond * 500
		},
	}
}

// Close shuts the writer down. Idempotent and safe to call concurrently with
// Write. Any Write that starts after Close fails with ErrSinkClosed.
func (k *CDCKafkaSink) Close() error {
	k.mu.Lock()
	defer k.mu.Unlock()

	if k.closed {
		return nil
	}
	k.closed = true
	return k.w.Close()
}

// Write delivers one event batch to Kafka, retrying transient failures up to
// kafkaWriteAttempts times. The payload construction is unchanged: each event
// is marshalled exactly once and sent with its configured topic/key. When all
// attempts are exhausted the error is returned and nothing is advanced by the
// caller, so later events cannot overtake the failed one.
func (k *CDCKafkaSink) Write(msgs []cdc_event.CDCEvent, ctx context.Context) error {
	kmsgs := []kafka.Message{}

	for _, msg := range msgs {
		payload, _ := msg.ToJson()
		kmsgs = append(kmsgs, kafka.Message{
			Topic: msg.Kafka.Topic,
			Key:   []byte(msg.Kafka.Key),
			Value: []byte(payload),
		})
	}

	var err error
	for retry := 1; retry <= kafkaWriteAttempts; retry++ {
		k.mu.Lock()
		if k.closed {
			k.mu.Unlock()
			return ErrSinkClosed
		}
		k.mu.Unlock()

		if err = ctx.Err(); err != nil {
			return err
		}

		err = k.w.WriteMessages(ctx, kmsgs...)
		if err == nil {
			log.Info("kafka write successful. duration=", time.Now().UnixMicro()-msgs[0].Meta.Timestamp)
			return nil
		}

		log.Errorf("write to kafka failed(try %d of %d). %v", retry, kafkaWriteAttempts, err)
		if retry == kafkaWriteAttempts {
			break
		}

		// "Leader Not Available" needs a longer wait than a transient error.
		backoff := k.retryBackoff(retry)
		if strings.HasPrefix(err.Error(), "[5] Leader Not Available") {
			backoff = time.Second * 3
		}
		if err := sleepCtx(ctx, backoff); err != nil {
			return err
		}
		log.Info("kafka next try ...")
	}

	return err
}
