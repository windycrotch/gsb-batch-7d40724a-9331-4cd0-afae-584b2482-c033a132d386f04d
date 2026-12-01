package server

// In-memory fakes for the two external dependencies of the playback path:
// Discord's voice connection and the audio source. Tests can therefore
// exercise connect/play/pause/migrate/disconnect sequences without any
// network access.

import (
	"context"
	"sync"

	"github.com/disgoorg/disgo/gateway"
	"github.com/disgoorg/disgo/voice"
	"github.com/disgoorg/godave"
	"github.com/disgoorg/snowflake/v2"
	"github.com/shi-gg/linkdave/server/audio/filter"
	"github.com/shi-gg/linkdave/server/audio/source"
)

// testSource is a deterministic audio source. Its position only advances
// when a frame is pulled, so tests control playback progress directly.
type testSource struct {
	mu       sync.Mutex
	url      string
	position int64
	closed   bool
	frameErr error
	onFrame  func()
}

func newTestSource(url string, startTimeMs int64) *testSource {
	return &testSource{url: url, position: startTimeMs}
}

func (s *testSource) ProvideOpusFrame() ([]byte, error) {
	s.mu.Lock()
	hook := s.onFrame
	err := s.frameErr
	s.mu.Unlock()

	if hook != nil {
		hook()
	}
	if err != nil {
		return nil, err
	}

	s.mu.Lock()
	s.position += 20
	s.mu.Unlock()
	return []byte{1}, nil
}

func (s *testSource) Close() {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
}

func (s *testSource) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

func (s *testSource) Position() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.position
}

func (s *testSource) SeekTo(positionMs int64) error {
	s.mu.Lock()
	s.position = positionMs
	s.mu.Unlock()
	return nil
}

func (s *testSource) setFrameError(err error) {
	s.mu.Lock()
	s.frameErr = err
	s.mu.Unlock()
}

func (s *testSource) Duration() int64 { return 0 }
func (s *testSource) CanSeek() bool   { return true }
func (s *testSource) URL() string     { return s.url }

// testFactory creates test sources and records every request. The optional
// onCreate hook runs while the source is being created, which is exactly
// the window a migration can observe an in-flight play.
type testFactory struct {
	mu       sync.Mutex
	created  []*testSource
	onCreate func(url string)
}

func (f *testFactory) CreateFromURL(_ context.Context, url string, startTimeMs int64, _ *filter.Filters) (source.Source, error) {
	src := newTestSource(url, startTimeMs)

	f.mu.Lock()
	f.created = append(f.created, src)
	hook := f.onCreate
	f.mu.Unlock()

	if hook != nil {
		hook(url)
	}
	return src, nil
}

func (f *testFactory) last() *testSource {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.created) == 0 {
		return nil
	}
	return f.created[len(f.created)-1]
}

func (f *testFactory) byURL(url string) *testSource {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, src := range f.created {
		if src.url == url {
			return src
		}
	}
	return nil
}

// testVoiceConn implements voice.Conn with no gateway, UDP or DAVE activity.
type testVoiceConn struct {
	frames     voice.OpusFrameProvider
	closed     chan struct{}
	closeOnce  sync.Once
	removeConn func()
}

func (c *testVoiceConn) Gateway() voice.Gateway           { return nil }
func (c *testVoiceConn) UDP() voice.UDPConn               { return nil }
func (c *testVoiceConn) DAVE() godave.Session             { return nil }
func (c *testVoiceConn) ChannelID() *snowflake.ID         { return nil }
func (c *testVoiceConn) GuildID() snowflake.ID            { return 0 }
func (c *testVoiceConn) UserIDBySSRC(uint32) snowflake.ID { return 0 }

func (c *testVoiceConn) SetSpeaking(context.Context, voice.SpeakingFlags) error { return nil }
func (c *testVoiceConn) SetOpusFrameProvider(h voice.OpusFrameProvider)         { c.frames = h }
func (c *testVoiceConn) SetOpusFrameReceiver(voice.OpusFrameReceiver)           {}
func (c *testVoiceConn) Open(context.Context, snowflake.ID, bool, bool) error   { return nil }

func (c *testVoiceConn) Close(context.Context) {
	c.closeOnce.Do(func() {
		close(c.closed)
		if c.removeConn != nil {
			c.removeConn()
		}
	})
}

func (c *testVoiceConn) HandleVoiceStateUpdate(gateway.EventVoiceStateUpdate)   {}
func (c *testVoiceConn) HandleVoiceServerUpdate(gateway.EventVoiceServerUpdate) {}

func (c *testVoiceConn) pullFrame() error {
	if c.frames == nil {
		return nil
	}
	_, err := c.frames.ProvideOpusFrame()
	return err
}

func (c *testVoiceConn) isClosed() bool {
	select {
	case <-c.closed:
		return true
	default:
		return false
	}
}

// testVoiceFactory records created connections.
type testVoiceFactory struct {
	mu      sync.Mutex
	conns   []*testVoiceConn
	byGuild map[snowflake.ID]*testVoiceConn
}

func (f *testVoiceFactory) create(guildID, _ snowflake.ID, _ voice.StateUpdateFunc, removeConn func(), _ ...voice.ConnConfigOpt) voice.Conn {
	f.mu.Lock()
	defer f.mu.Unlock()

	conn := &testVoiceConn{closed: make(chan struct{}), removeConn: removeConn}
	f.conns = append(f.conns, conn)
	f.byGuild[guildID] = conn
	return conn
}

func (f *testVoiceFactory) last() *testVoiceConn {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.conns) == 0 {
		return nil
	}
	return f.conns[len(f.conns)-1]
}

func (f *testVoiceFactory) forGuild(guildID snowflake.ID) *testVoiceConn {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.byGuild[guildID]
}

func (f *testVoiceFactory) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.conns)
}
