package voice

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/disgoorg/disgo/gateway"
	"github.com/disgoorg/disgo/voice"
	"github.com/disgoorg/snowflake/v2"
	"github.com/shi-gg/linkdave/server/audio/source"
	"github.com/shi-gg/linkdave/server/protocol"
	"github.com/thomas-vilte/dave-go/session"
)

type Connection struct {
	logger    *slog.Logger
	guildID   snowflake.ID
	channelID snowflake.ID
	userID    snowflake.ID

	voiceConn       voice.Conn
	targetVoiceConn voice.Conn

	newVoiceConn voice.ConnCreateFunc

	// playbackID changes with every play request so a terminated source can
	// be matched against the playback it belongs to. A stop that races with
	// a play therefore cannot emit an end event for the wrong playback.
	playbackID uint64

	source       source.Source
	onTrackEnd   func(playbackID uint64, src source.Source, reason string, err error)
	onDisconnect func()
	paused       atomic.Bool
	closed       atomic.Bool
	mutex        sync.Mutex
	setupMu      sync.Mutex

	setupCancel context.CancelFunc

	stopChan chan struct{}

	staleTimer *time.Timer
}

func NewConnection(
	ctx context.Context,
	logger *slog.Logger,
	userID, guildID, channelID snowflake.ID,
	sessionID string,
	voiceServerEvent protocol.VoiceServerEvent,
	onTrackEnd func(playbackID uint64, src source.Source, reason string, err error),
	onDisconnect func(),
	newVoiceConn voice.ConnCreateFunc,
) (*Connection, error) {
	conn := &Connection{
		logger:       logger,
		guildID:      guildID,
		channelID:    channelID,
		userID:       userID,
		onTrackEnd:   onTrackEnd,
		onDisconnect: onDisconnect,
		newVoiceConn: newVoiceConn,
		stopChan:     make(chan struct{}),
	}

	if err := conn.setupVoiceConn(ctx, channelID, sessionID, voiceServerEvent); err != nil {
		return nil, err
	}

	return conn, nil
}

func (c *Connection) setupVoiceConn(ctx context.Context, channelID snowflake.ID, sessionID string, event protocol.VoiceServerEvent) error {
	c.cancelStaleTimer()

	c.mutex.Lock()
	if c.setupCancel != nil {
		c.setupCancel()
	}
	c.mutex.Unlock()

	c.setupMu.Lock()
	defer c.setupMu.Unlock()

	if c.closed.Load() {
		return fmt.Errorf("connection closed")
	}

	c.mutex.Lock()
	oldVC := c.voiceConn
	c.mutex.Unlock()

	var vc voice.Conn
	vc = c.newVoiceConn(
		c.guildID,
		c.userID,
		func(ctx context.Context, guildID snowflake.ID, channelID *snowflake.ID, selfMute, selfDeaf bool) error {
			if channelID != nil || vc == nil {
				return nil
			}

			c.mutex.Lock()
			isCurrent := c.voiceConn == vc
			isTarget := c.targetVoiceConn == vc
			c.mutex.Unlock()

			if isCurrent || isTarget {
				vc.HandleVoiceStateUpdate(gateway.EventVoiceStateUpdate{
					GuildID:   guildID,
					ChannelID: nil,
					UserID:    c.userID,
				})
			}

			return nil
		},
		func() {
			c.logger.Debug("voice connection removed from manager", slog.String("guild_id", c.guildID.String()))
			c.mutex.Lock()

			current := c.voiceConn == vc
			replacing := current && c.targetVoiceConn != nil

			if current {
				c.voiceConn = nil
			}

			if c.targetVoiceConn == vc {
				c.targetVoiceConn = nil
				if c.setupCancel != nil {
					c.setupCancel()
				}
			}

			c.mutex.Unlock()
			if !current || replacing || c.closed.Load() {
				return
			}

			c.scheduleUnexpectedDisconnect()
		},
		voice.WithConnLogger(c.logger),
		voice.WithConnDaveSessionCreateFunc(session.CreateFunc()),
	)

	openCtx, openCancel := context.WithCancel(ctx)

	c.mutex.Lock()
	c.setupCancel = openCancel
	c.targetVoiceConn = vc
	c.mutex.Unlock()

	if oldVC != nil {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		oldVC.Close(closeCtx)
		cancel()
	}

	vc.HandleVoiceStateUpdate(gateway.EventVoiceStateUpdate{
		GuildID:   c.guildID,
		ChannelID: &channelID,
		UserID:    c.userID,
		SessionID: sessionID,
	})
	vc.HandleVoiceServerUpdate(gateway.EventVoiceServerUpdate{
		Token:    event.Token,
		GuildID:  c.guildID,
		Endpoint: &event.Endpoint,
	})

	if err := vc.Open(openCtx, channelID, false, false); err != nil {
		openCancel()

		c.mutex.Lock()
		if c.targetVoiceConn == vc {
			c.targetVoiceConn = nil
		}
		c.mutex.Unlock()

		return fmt.Errorf("failed to open voice connection: %w", err)
	}

	if c.closed.Load() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		vc.Close(closeCtx)
		cancel()
		return fmt.Errorf("connection closed during setup")
	}

	c.mutex.Lock()
	defer c.mutex.Unlock()

	if c.targetVoiceConn != vc {
		return fmt.Errorf("voice connection closed during setup")
	}

	c.voiceConn = vc
	c.targetVoiceConn = nil
	c.channelID = channelID
	vc.SetOpusFrameProvider(&trackWrapper{conn: c})

	return nil
}

func (c *Connection) cancelStaleTimer() {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	if c.staleTimer == nil {
		return
	}

	c.staleTimer.Stop()
	c.staleTimer = nil
}

func (c *Connection) scheduleUnexpectedDisconnect() {
	if c.closed.Load() {
		return
	}

	c.mutex.Lock()
	defer c.mutex.Unlock()

	if c.staleTimer != nil {
		c.staleTimer.Stop()
	}

	c.staleTimer = time.AfterFunc(time.Second, c.handleUnexpectedDisconnect)
}

func (c *Connection) handleUnexpectedDisconnect() {
	c.mutex.Lock()

	if c.staleTimer == nil {
		c.mutex.Unlock()
		return
	}

	c.staleTimer = nil
	stale := c.voiceConn == nil && c.targetVoiceConn == nil

	if !stale || c.closed.Swap(true) {
		c.mutex.Unlock()
		return
	}

	c.mutex.Unlock()
	c.logger.Info("sending unexpected disconnect", slog.String("guild_id", c.guildID.String()))

	c.Stop()
	c.onDisconnect()
}

func (c *Connection) HandleVoiceUpdate(ctx context.Context, channelID snowflake.ID, sessionID string, event protocol.VoiceServerEvent) error {
	c.logger.Info("handling voice update (channel move/server change)",
		slog.String("guild_id", c.guildID.String()),
		slog.String("new_channel_id", channelID.String()),
	)
	return c.setupVoiceConn(ctx, channelID, sessionID, event)
}

// Play starts the given source as a new playback generation. Callbacks from
// any older source are reported with the generation they belong to, which
// lets the owner distinguish a genuine end from a superseded one.
func (c *Connection) Play(ctx context.Context, src source.Source, playbackID uint64) error {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	if c.source != nil {
		oldSource := c.source
		oldPlaybackID := c.playbackID
		c.source = nil
		oldSource.Close()

		if c.onTrackEnd != nil {
			c.onTrackEnd(oldPlaybackID, oldSource, protocol.TrackEndReasonReplaced, nil)
		}
	}

	c.source = src
	c.playbackID = playbackID
	c.paused.Store(false)

	select {
	case <-c.stopChan:
		c.stopChan = make(chan struct{})
	default:
	}

	c.logger.Debug("started playback",
		slog.String("guild_id", c.guildID.String()),
	)

	return nil
}

func (c *Connection) Pause() {
	c.paused.Store(true)
}

// Resume restarts frame delivery. The playback id does not change on
// resume; the player's clock bookkeeping (position/startedAt) handles the
// pause offset, so no end event is expected or produced here.
func (c *Connection) Resume() {
	c.paused.Store(false)
}

func (c *Connection) Stop() {
	c.stopSource(protocol.TrackEndReasonStopped)
}

// stopSource detaches the current playback (if any) and reports its end.
// Detaching under the lock with the generation captured ensures the end
// event is emitted exactly once even if Stop races with handleTrackEnd.
// A playback id of 0 means no playback existed.
func (c *Connection) stopSource(reason string) {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	select {
	case <-c.stopChan:
	default:
		close(c.stopChan)
	}

	if c.source == nil {
		return
	}

	oldSource := c.source
	oldPlaybackID := c.playbackID
	c.source = nil
	c.playbackID = 0
	oldSource.Close()

	if c.onTrackEnd != nil {
		c.onTrackEnd(oldPlaybackID, oldSource, reason, nil)
	}
}

func (c *Connection) handleTrackEnd(src source.Source, err error) {
	c.mutex.Lock()
	if c.source != src {
		c.mutex.Unlock()
		return
	}
	c.source = nil
	playbackID := c.playbackID
	c.mutex.Unlock()

	reason := protocol.TrackEndReasonFinished
	if err != nil && err != source.ErrEOF {
		reason = protocol.TrackEndReasonError
	}

	src.Close()

	if c.onTrackEnd != nil {
		c.onTrackEnd(playbackID, src, reason, err)
	}
}

type trackWrapper struct {
	conn *Connection
}

func (w *trackWrapper) ProvideOpusFrame() ([]byte, error) {
	w.conn.mutex.Lock()
	src := w.conn.source
	w.conn.mutex.Unlock()

	if src == nil {
		return nil, nil
	}
	if w.conn.paused.Load() {
		return nil, nil
	}

	return w.conn.provideOpusFrame(src)
}

func (w *trackWrapper) Close() {
	// Disgo's AudioSender now propagates Close to its OpusFrameProvider
	// (disgoorg/disgo#612). The playback source outlives individual voice
	// conns across channel moves/server changes and is owned by Connection
	// (Play/Stop/handleTrackEnd/Close), so closing it here would kill
	// playback on every move when the old conn is torn down.
}

func (c *Connection) provideOpusFrame(src source.Source) ([]byte, error) {
	frame, err := src.ProvideOpusFrame()
	if err != nil {
		c.handleTrackEnd(src, err)
	}

	return frame, err
}

// detachSource releases the source of a connection that is going away
// without emitting an end event. The owner has already released the player
// that would receive the event, so emitting one would only be dropped; the
// source still has to be closed.
func (c *Connection) detachSource() {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	if c.source == nil {
		return
	}

	oldSource := c.source
	c.source = nil
	c.playbackID = 0
	oldSource.Close()
}

func (c *Connection) SeekTo(positionMs int64) error {
	c.mutex.Lock()
	source := c.source
	c.mutex.Unlock()

	if source == nil {
		return fmt.Errorf("no active playback")
	}

	return source.SeekTo(positionMs)
}

func (c *Connection) Position() int64 {
	c.mutex.Lock()
	source := c.source
	c.mutex.Unlock()

	if source == nil {
		return 0
	}

	return source.Position()
}

// ownsPlayback reports whether the given generation is the playback this
// connection is currently playing. It lets a caller release the connection
// it started without touching one that a migration already replaced.
func (c *Connection) ownsPlayback(playbackID uint64) bool {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.playbackID != 0 && c.playbackID == playbackID
}

func (c *Connection) positionAndPlayback() (int64, uint64) {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	if c.source == nil {
		return 0, 0
	}

	return c.source.Position(), c.playbackID
}

func (c *Connection) Close() {
	if c.closed.Swap(true) {
		return
	}

	c.cancelStaleTimer()
	// Report the still-playing source as stopped while the owner can still
	// see the connection, so ending it does not race with its removal.
	c.stopSource(protocol.TrackEndReasonStopped)

	c.mutex.Lock()
	if c.setupCancel != nil {
		c.setupCancel()
	}
	vc := c.voiceConn
	c.mutex.Unlock()

	if vc == nil {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	vc.Close(ctx)
	c.logger.Debug("voice connection closed", slog.String("guild_id", c.guildID.String()))
}
