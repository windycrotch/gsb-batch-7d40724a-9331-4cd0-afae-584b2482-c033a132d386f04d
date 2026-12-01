package voice

// Unit tests for the playback generation bookkeeping on Connection. They
// exercise the invariants that the server relies on: an end event is emitted
// exactly once per playback, and a superseded playback cannot end twice or
// report a stale end over a newer one.

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"

	"github.com/disgoorg/disgo/gateway"
	"github.com/disgoorg/disgo/voice"
	"github.com/disgoorg/godave"
	"github.com/disgoorg/snowflake/v2"
	"github.com/shi-gg/linkdave/server/audio/source"
	"github.com/shi-gg/linkdave/server/protocol"
)

type unitSource struct {
	mu       sync.Mutex
	closed   bool
	position int64
	frameErr error
}

func (s *unitSource) ProvideOpusFrame() ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.frameErr != nil {
		return nil, s.frameErr
	}
	s.position += 20
	return []byte{1}, nil
}

func (s *unitSource) Close() {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
}

func (s *unitSource) Position() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.position
}

func (s *unitSource) SeekTo(positionMs int64) error {
	s.mu.Lock()
	s.position = positionMs
	s.mu.Unlock()
	return nil
}

func (s *unitSource) Duration() int64 { return 0 }
func (s *unitSource) CanSeek() bool   { return true }
func (s *unitSource) URL() string     { return "test://unit" }

type endEvent struct {
	playbackID uint64
	reason     string
}

type endRecorder struct {
	mu     sync.Mutex
	events []endEvent
}

func (r *endRecorder) onEnd(playbackID uint64, _ source.Source, reason string, _ error) {
	r.mu.Lock()
	r.events = append(r.events, endEvent{playbackID: playbackID, reason: reason})
	r.mu.Unlock()
}

func (r *endRecorder) get() []endEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]endEvent, len(r.events))
	copy(out, r.events)
	return out
}

func newTestConn(t *testing.T, rec *endRecorder) (*Connection, *fakeVoiceUnitConn) {
	t.Helper()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	vconn := &fakeVoiceUnitConn{}

	conn := &Connection{
		logger:       logger,
		guildID:      snowflake.ID(1),
		userID:       snowflake.ID(2),
		onTrackEnd:   rec.onEnd,
		onDisconnect: func() {},
		stopChan:     make(chan struct{}),
	}
	// Install the fake voice conn directly; Open/Play do not need the
	// gateway machinery for these unit tests.
	vconn.removeConn = conn.onDisconnect
	conn.voiceConn = vconn
	return conn, vconn
}

// TestStopEmitsEndExactlyOnce verifies stop claims the playback once and a
// second stop emits nothing.
func TestStopEmitsEndExactlyOnce(t *testing.T) {
	rec := &endRecorder{}
	conn, _ := newTestConn(t, rec)

	src := &unitSource{}
	if err := conn.Play(context.Background(), src, 1); err != nil {
		t.Fatalf("play: %v", err)
	}

	conn.Stop()
	conn.Stop()
	conn.Close()

	events := rec.get()
	if len(events) != 1 {
		t.Fatalf("got %d end events, want 1: %+v", len(events), events)
	}
	if events[0].reason != protocol.TrackEndReasonStopped {
		t.Fatalf("reason = %q, want stopped", events[0].reason)
	}
	if events[0].playbackID != 1 {
		t.Fatalf("playback id = %d, want 1", events[0].playbackID)
	}
}

// TestPlayReplacesPreviousPlayback checks a replacing play reports the old
// generation once and the new generation runs under the new id.
func TestPlayReplacesPreviousPlayback(t *testing.T) {
	rec := &endRecorder{}
	conn, _ := newTestConn(t, rec)

	old := &unitSource{}
	if err := conn.Play(context.Background(), old, 1); err != nil {
		t.Fatalf("play old: %v", err)
	}

	newSrc := &unitSource{}
	if err := conn.Play(context.Background(), newSrc, 2); err != nil {
		t.Fatalf("play new: %v", err)
	}

	events := rec.get()
	if len(events) != 1 || events[0].playbackID != 1 || events[0].reason != protocol.TrackEndReasonReplaced {
		t.Fatalf("replace events = %+v", events)
	}
	if !old.closed {
		t.Fatalf("replaced source was not closed")
	}

	conn.Stop()
	events = rec.get()
	if len(events) != 2 || events[1].playbackID != 2 {
		t.Fatalf("stop events = %+v", events)
	}
}

// TestFrameErrorEndsPlaybackOnce checks a decoder failure ends the current
// playback exactly once and is reported as an error.
func TestFrameErrorEndsPlaybackOnce(t *testing.T) {
	rec := &endRecorder{}
	conn, vconn := newTestConn(t, rec)

	src := &unitSource{frameErr: errors.New("decode failed")}
	if err := conn.Play(context.Background(), src, 1); err != nil {
		t.Fatalf("play: %v", err)
	}

	// The frame provider lives on the fake voice conn.
	vconn.frames = &trackWrapper{conn: conn}
	if _, err := vconn.frames.ProvideOpusFrame(); err == nil {
		t.Fatalf("expected the frame error to propagate")
	}

	events := rec.get()
	if len(events) != 1 || events[0].reason != protocol.TrackEndReasonError {
		t.Fatalf("error events = %+v", events)
	}

	// A stop afterwards has nothing to end.
	conn.Stop()
	if got := len(rec.get()); got != 1 {
		t.Fatalf("stop emitted an extra event: %+v", rec.get())
	}
}

// TestLateFrameAfterStopProducesNoEnd covers a frame arriving after a stop:
// the source is detached, so the provider returns nil and no second end
// event is emitted.
func TestLateFrameAfterStopProducesNoEnd(t *testing.T) {
	rec := &endRecorder{}
	conn, vconn := newTestConn(t, rec)

	src := &unitSource{}
	if err := conn.Play(context.Background(), src, 1); err != nil {
		t.Fatalf("play: %v", err)
	}

	conn.Stop()
	vconn.frames = &trackWrapper{conn: conn}
	if frame, _ := vconn.frames.ProvideOpusFrame(); frame != nil {
		t.Fatalf("detached playback still returned a frame")
	}

	if got := len(rec.get()); got != 1 {
		t.Fatalf("late frame produced %d extra ends", got-1)
	}
}

// TestPausedPlaybackHandsOverPosition checks pause freezes frame delivery but
// keeps the source position available for migration.
func TestPausedPlaybackHandsOverPosition(t *testing.T) {
	conn := &Connection{
		logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		stopChan: make(chan struct{}),
	}
	src := &unitSource{position: 100}
	if err := conn.Play(context.Background(), src, 1); err != nil {
		t.Fatalf("play: %v", err)
	}

	conn.Pause()
	if paused := conn.paused.Load(); !paused {
		t.Fatalf("pause did not set the flag")
	}

	if pos, id := conn.positionAndPlayback(); pos != 100 || id != 1 {
		t.Fatalf("positionAndPlayback = (%d,%d), want (100,1)", pos, id)
	}
}

// TestCloseReportsStopped checks Close reports the still-playing source
// exactly once so a shutdown or migration-away has a well-defined end.
func TestCloseReportsStopped(t *testing.T) {
	rec := &endRecorder{}
	conn, _ := newTestConn(t, rec)

	src := &unitSource{}
	if err := conn.Play(context.Background(), src, 1); err != nil {
		t.Fatalf("play: %v", err)
	}

	conn.Close()
	if !src.closed {
		t.Fatalf("close did not release the source")
	}

	events := rec.get()
	if len(events) != 1 || events[0].reason != protocol.TrackEndReasonStopped {
		t.Fatalf("close events = %+v", events)
	}
}

// fakeVoiceUnitConn is a minimal voice.Conn with no network activity.
type fakeVoiceUnitConn struct {
	frames     voice.OpusFrameProvider
	removeConn func()
}

func (c *fakeVoiceUnitConn) Gateway() voice.Gateway           { return nil }
func (c *fakeVoiceUnitConn) UDP() voice.UDPConn               { return nil }
func (c *fakeVoiceUnitConn) DAVE() godave.Session             { return nil }
func (c *fakeVoiceUnitConn) ChannelID() *snowflake.ID         { return nil }
func (c *fakeVoiceUnitConn) GuildID() snowflake.ID            { return 0 }
func (c *fakeVoiceUnitConn) UserIDBySSRC(uint32) snowflake.ID { return 0 }

func (c *fakeVoiceUnitConn) SetSpeaking(context.Context, voice.SpeakingFlags) error { return nil }
func (c *fakeVoiceUnitConn) SetOpusFrameProvider(h voice.OpusFrameProvider)         { c.frames = h }
func (c *fakeVoiceUnitConn) SetOpusFrameReceiver(voice.OpusFrameReceiver)           {}
func (c *fakeVoiceUnitConn) Open(context.Context, snowflake.ID, bool, bool) error   { return nil }
func (c *fakeVoiceUnitConn) Close(context.Context)                                  {}
func (c *fakeVoiceUnitConn) HandleVoiceStateUpdate(gateway.EventVoiceStateUpdate)   {}
func (c *fakeVoiceUnitConn) HandleVoiceServerUpdate(gateway.EventVoiceServerUpdate) {}
