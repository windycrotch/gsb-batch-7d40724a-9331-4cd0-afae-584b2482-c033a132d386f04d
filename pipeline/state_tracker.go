package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/siddontang/go-log/log"
	"github.com/vnvo/prensio/config"
)

// ErrStateStoreClosed is returned when Save/Close are used after the state
// store has been closed. It makes writes against an already closed connection
// observable instead of silently panicking.
var ErrStateStoreClosed = errors.New("state store is closed")

// stateStore is the persistence boundary for pipeline state. A GTID is only
// considered durable after Save returns nil; on error the in-memory state must
// not be advanced.
type stateStore interface {
	// Save persists one state record. It retries internally until it
	// succeeds, ctx is cancelled, or the store is closed.
	Save(ctx context.Context, state *PipelineState) error
	// Load reads the most recently persisted state record. An empty GTID in
	// the returned state means "start from the beginning".
	Load(ctx context.Context) (*PipelineState, error)
	Close() error
}

type StateTracker struct {
	State  *PipelineState
	Config *config.StateTracking
	store  stateStore

	mu     sync.Mutex
	closed bool
}

type PipelineState struct {
	Gtid      string `json:"gtid"`
	Name      string `json:"name"`
	Timestamp int64  `json:"timestamp"`
}

func NewStateTracker(pname string, conf *config.CDCConfig) (*StateTracker, error) {
	topic := fmt.Sprintf("prensio-%s-state", pname)
	if strings.TrimSpace(conf.State.Topic) == "" {
		conf.State.Topic = topic
	}

	log.Infof("state tracker init ... topic=%s | conf.topic=%s", topic, conf.State.Topic)

	st := &StateTracker{
		State: &PipelineState{
			Gtid:      "", //"fa632d10-864b-11ed-843e-0242c0a86002:27",
			Name:      pname,
			Timestamp: time.Now().UnixMicro(),
		},
		Config: &conf.State,
	}

	store, err := newKafkaStateStore(conf.State)
	if err != nil {
		log.Errorf("[%s] state tracker init failed: %s", pname, err)
		return nil, err
	}
	st.store = store

	loaded, err := store.Load(context.Background())
	if err != nil {
		_ = store.Close()
		log.Errorf("[%s] state tracker init failed: %s", pname, err)
		return nil, err
	}

	// On restart we continue from the last *successfully persisted* GTID.
	if loaded != nil && len(loaded.Gtid) > 0 {
		st.State = loaded
	}

	log.Infof("[%s] state tracker initialized. GTID=%s", pname, st.State.Gtid)
	return st, nil
}

// newStateTrackerWithStore builds a tracker around an arbitrary store. It is
// the seam used by the local unit tests so that no Kafka broker is required.
func newStateTrackerWithStore(pname string, conf *config.CDCConfig, store stateStore) *StateTracker {
	topic := fmt.Sprintf("prensio-%s-state", pname)
	if strings.TrimSpace(conf.State.Topic) == "" {
		conf.State.Topic = topic
	}

	st := &StateTracker{
		State: &PipelineState{
			Gtid:      "",
			Name:      pname,
			Timestamp: time.Now().UnixMicro(),
		},
		Config: &conf.State,
		store:  store,
	}

	if loaded, err := store.Load(context.Background()); err == nil && loaded != nil && len(loaded.Gtid) > 0 {
		st.State = loaded
	}

	return st
}

// CurrentGTID returns the last GTID that was durably persisted. It is safe
// to call concurrently with Save.
func (st *StateTracker) CurrentGTID() string {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.State.Gtid
}

// Save advances the persisted GTID. The in-memory state is only updated once
// persistence has succeeded: when this returns an error, the tracker keeps
// pointing at the previous GTID and a restart resumes from there.
func (st *StateTracker) Save(ctx context.Context, gtid string) error {
	st.mu.Lock()
	if st.closed {
		st.mu.Unlock()
		return ErrStateStoreClosed
	}
	candidate := *st.State
	st.mu.Unlock()

	if len(gtid) > 0 {
		candidate.Gtid = gtid
		candidate.Timestamp = time.Now().UnixMicro()
	}

	log.Debugf("[%s] saving GTID=%s", st.Config.Topic, candidate.Gtid)
	if err := st.store.Save(ctx, &candidate); err != nil {
		// Deliberately do NOT touch st.State: an unpersisted GTID must never
		// be treated as durable.
		log.Errorf("[%s] GTID=%s was not persisted: %v", st.State.Name, candidate.Gtid, err)
		return err
	}

	// Commit the durable position under the same lock CurrentGTID uses.
	st.mu.Lock()
	if st.closed {
		st.mu.Unlock()
		return ErrStateStoreClosed
	}
	st.State.Gtid = candidate.Gtid
	st.State.Timestamp = candidate.Timestamp
	st.mu.Unlock()
	return nil
}

// Close releases the underlying connection. It is idempotent and safe to call
// concurrently with Save; any Save arriving after Close fails explicitly
// instead of writing to a closed connection.
func (st *StateTracker) Close() error {
	st.mu.Lock()
	if st.closed {
		st.mu.Unlock()
		return nil
	}
	st.closed = true
	st.mu.Unlock()

	return st.store.Close()
}

// kafkaStateStore is the Kafka-backed stateStore implementation.
type kafkaStateStore struct {
	conf config.StateTracking
	conn *kafka.Conn

	mu     sync.Mutex
	closed bool

	// retryBackoff is overridable in tests; production callers use the
	// values computed in newKafkaStateStore.
	retryBackoff func(attempt int) time.Duration
}

func newKafkaStateStore(conf config.StateTracking) (*kafkaStateStore, error) {
	store := &kafkaStateStore{
		conf: conf,
		retryBackoff: func(attempt int) time.Duration {
			return time.Millisecond * 500
		},
	}

	conn, err := kafka.DialLeader(
		context.Background(), "tcp", conf.KafkaAddr,
		conf.Topic, 0)
	if err != nil {
		return nil, fmt.Errorf("failed to dial kafka state topic %q: %w", conf.Topic, err)
	}
	store.conn = conn

	if err := store.ensureTopicExists(); err != nil {
		_ = conn.Close()
		return nil, err
	}

	return store, nil
}

func (st *kafkaStateStore) Load(ctx context.Context) (*PipelineState, error) {
	log.Debugf("loading last GTID from state topic %s", st.conf.Topic)

	lastOffset, err := st.conn.ReadLastOffset()
	if err != nil {
		return nil, fmt.Errorf("unable to read last state offset: %w", err)
	}

	log.Infof("state lastOffset=%d", lastOffset)

	// An empty/brand-new topic has nothing to restore.
	if lastOffset <= 0 {
		return nil, nil
	}

	offset, err := st.conn.Seek(1, kafka.SeekEnd)
	if err != nil {
		return nil, fmt.Errorf("unable to seek to the latest state: %w", err)
	}

	log.Infof("loading state at offset=%d", offset)

	msg, err := st.conn.ReadMessage(10240)
	if err != nil {
		return nil, fmt.Errorf("unable to read the latest state: %w", err)
	}

	log.Infof("last state = %v", msg)

	loaded := &PipelineState{}
	if err := json.Unmarshal(msg.Value, loaded); err != nil {
		return nil, fmt.Errorf("failed to restore state from latest kafka message: %w", err)
	}

	return loaded, nil
}

func (st *kafkaStateStore) Save(ctx context.Context, state *PipelineState) error {
	stateJson, err := json.Marshal(state)
	if err != nil {
		return err
	}

	kmsgs := []kafka.Message{
		{
			Topic: st.conf.Topic,
			Key:   []byte(state.Name),
			Value: stateJson,
		},
	}

	for retry := 1; retry <= 5; retry++ {
		st.mu.Lock()
		if st.closed {
			st.mu.Unlock()
			return ErrStateStoreClosed
		}
		st.mu.Unlock()

		if err := ctx.Err(); err != nil {
			return err
		}

		if _, err = st.conn.WriteMessages(kmsgs...); err == nil {
			return nil
		}

		log.Errorf("[%s] writing state to kafka failed(try %d of 5). %v", state.Name, retry, err)
		if retry == 5 {
			break
		}

		if err := sleepCtx(ctx, st.retryBackoff(retry)); err != nil {
			return err
		}
	}

	return fmt.Errorf("state write exhausted retries: %w", err)
}

func (st *kafkaStateStore) Close() error {
	st.mu.Lock()
	defer st.mu.Unlock()

	if st.closed {
		return nil
	}
	st.closed = true
	return st.conn.Close()
}

func (st *kafkaStateStore) ensureTopicExists() error {
	partitions, err := st.conn.ReadPartitions(st.conf.Topic)
	if err != nil {
		return fmt.Errorf("unable to read partitions for state topic %q: %w", st.conf.Topic, err)
	}

	if len(partitions) != 1 {
		return fmt.Errorf(
			"state topic should only have one partition. topic=%s partitions=%d",
			st.conf.Topic, len(partitions))
	}

	tp := partitions[0]
	log.Infof(
		"state topic is available. topic=%s, Isr=%d, leader-id=%d",
		st.conf.Topic, len(tp.Isr), tp.Leader.ID)

	return nil
}

// sleepCtx sleeps for d but returns early with the context error when ctx is
// cancelled, so shutdown never waits out a full retry backoff.
func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}

	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
