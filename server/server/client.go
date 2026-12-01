package server

import (
	"encoding/json"
	"log/slog"
	"sync"
	"time"

	"github.com/disgoorg/snowflake/v2"
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/shi-gg/linkdave/server/audio/filter"
	"github.com/shi-gg/linkdave/server/protocol"
)

const (
	WRITE_TIMEOUT    = 10 * time.Second
	PONG_TIMEOUT     = 60 * time.Second
	PING_PERIOD      = (PONG_TIMEOUT * 9) / 10
	MAX_MESSAGE_SIZE = 512 * 1024 // 512KB
)

type Player struct {
	mutex       sync.RWMutex
	guildID     snowflake.ID
	channelID   snowflake.ID
	state       string
	currentURL  string
	position    int64
	startedAt   time.Time
	requesterID string
	filters     *filter.Filters

	// playbackID is a monotonically increasing reservation counter. Play
	// requests bump it before creating the audio source so a concurrent
	// stop, disconnect or migration can invalidate the reservation.
	//
	// activePlaybackID identifies the playback that is actually committed
	// and running on the voice connection. Termination callbacks carry that
	// id, which is how late events from superseded playback are recognised
	// and dropped. While a play is preparing, committed stays false so a
	// migration cannot hand out a half-written track.
	playbackID       uint64
	activePlaybackID uint64
	committed        bool
	// detached marks a player that was released by migration or disconnect.
	// A play still in flight at that moment must not commit onto the
	// detached object and re-create a trackStart for a released player.
	detached bool
	// terminatedPlaybackID records the last playback generation that already
	// produced a track end event, preventing a second end event from being
	// sent for the same playback.
	terminatedPlaybackID uint64
}

type Client struct {
	server     *Server
	conn       *websocket.Conn
	sendCh     chan any
	sessionID  string
	clientName string

	players   map[snowflake.ID]*Player
	playersMu sync.RWMutex

	closeChan chan struct{}
	closeOnce sync.Once
}

func NewClient(server *Server, conn *websocket.Conn, clientName string) *Client {
	return &Client{
		server:     server,
		conn:       conn,
		sendCh:     make(chan any, 256),
		sessionID:  uuid.New().String(),
		clientName: clientName,
		players:    make(map[snowflake.ID]*Player),
		closeChan:  make(chan struct{}),
	}
}

func (c *Client) readPump() {
	defer func() {
		c.close()
	}()

	c.conn.SetReadLimit(MAX_MESSAGE_SIZE)
	c.conn.SetReadDeadline(time.Now().Add(PONG_TIMEOUT))
	c.conn.SetPongHandler(func(string) error {
		c.conn.SetReadDeadline(time.Now().Add(PONG_TIMEOUT))
		return nil
	})

	for {
		msgType, message, err := c.conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
				c.server.logger.Error("websocket read error", slog.Any("error", err))
			}
			return
		}
		c.server.handleMessage(c, msgType, message)
	}
}

func (c *Client) writePump() {
	ticker := time.NewTicker(PING_PERIOD)
	defer func() {
		ticker.Stop()
		c.close()
	}()

	for {
		select {
		case message, ok := <-c.sendCh:
			c.conn.SetWriteDeadline(time.Now().Add(WRITE_TIMEOUT))
			if !ok {
				c.conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}

			data, err := json.Marshal(message)
			if err != nil {
				c.server.logger.Error("failed to marshal message", slog.Any("error", err))
				continue
			}

			if err := c.conn.WriteMessage(websocket.TextMessage, data); err != nil {
				c.server.logger.Error("failed to write message", slog.Any("error", err))
				return
			}

		case <-ticker.C:
			c.conn.SetWriteDeadline(time.Now().Add(WRITE_TIMEOUT))
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}

		case <-c.closeChan:
			return
		}
	}
}

func (c *Client) send(msg protocol.Message) {
	select {
	case c.sendCh <- msg:
	default:
		c.server.logger.Warn("client send buffer full, dropping message")
	}
}

func (c *Client) close() {
	c.closeOnce.Do(func() {
		close(c.closeChan)
		c.conn.Close()
		c.server.unregisterClient(c)
		c.server.logger.Info("client disconnected", slog.String("session", c.sessionID))
	})
}

func (c *Client) getOrCreatePlayer(guildID snowflake.ID) *Player {
	c.playersMu.Lock()
	defer c.playersMu.Unlock()

	if player, ok := c.players[guildID]; ok {
		return player
	}

	player := &Player{
		guildID: guildID,
		state:   protocol.PlayerStateIdle,
	}
	c.players[guildID] = player
	return player
}

func (c *Client) getPlayer(guildID snowflake.ID) *Player {
	c.playersMu.RLock()
	defer c.playersMu.RUnlock()
	return c.players[guildID]
}

// removePlayer detaches the player from the client and reports whether it
// existed. Callers that must release the voice connection exactly once rely
// on the return value: a repeated migration or disconnect finds nil and
// therefore does not tear down a connection that belongs to a newer player.
func (c *Client) removePlayer(guildID snowflake.ID) bool {
	c.playersMu.Lock()
	defer c.playersMu.Unlock()

	if _, ok := c.players[guildID]; !ok {
		return false
	}
	delete(c.players, guildID)
	return true
}

func (c *Client) destroyAllPlayers() {
	c.playersMu.Lock()
	guildIDs := make([]snowflake.ID, 0, len(c.players))
	for id := range c.players {
		guildIDs = append(guildIDs, id)
	}
	c.players = make(map[snowflake.ID]*Player)
	c.playersMu.Unlock()

	for _, guildID := range guildIDs {
		c.server.voiceManager.Disconnect(c.sessionID, guildID)
	}
}

func (p *Player) GetState() string {
	p.mutex.RLock()
	defer p.mutex.RUnlock()
	return p.state
}

func (p *Player) GetActivePlaybackID() uint64 {
	p.mutex.RLock()
	defer p.mutex.RUnlock()
	return p.activePlaybackID
}

func (p *Player) GetChannelID() snowflake.ID {
	p.mutex.RLock()
	defer p.mutex.RUnlock()
	return p.channelID
}

func (p *Player) SetChannelID(id snowflake.ID) {
	p.mutex.Lock()
	p.channelID = id
	p.mutex.Unlock()
}

// SetPlayingState records a committed playback under a previously reserved
// generation (see PreparePlay).
func (p *Player) SetPlayingState(playbackID uint64, url string, position int64, requesterID string, filters *filter.Filters) bool {
	p.mutex.Lock()
	defer p.mutex.Unlock()

	if p.detached || p.playbackID != playbackID {
		return false
	}

	p.state = protocol.PlayerStatePlaying
	p.currentURL = url
	p.position = position
	p.startedAt = time.Now()
	p.requesterID = requesterID
	p.filters = filters.Normalize()
	p.activePlaybackID = playbackID
	p.committed = true
	return true
}

// PreparePlay invalidates the current playback generation and marks the
// player uncommitted: a migration arriving while the source is still being
// built must not hand out a half-written track. It returns the generation
// that the play must commit with.
func (p *Player) PreparePlay() uint64 {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.playbackID++
	p.committed = false
	return p.playbackID
}

// AbandonPlay drops a reserved generation without touching the committed
// playback state, so a source that failed to start leaves the previous
// track (if any) exactly as it was.
func (p *Player) AbandonPlay() {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.playbackID++
	p.committed = true
}

func (p *Player) GetRequesterID() string {
	p.mutex.RLock()
	defer p.mutex.RUnlock()
	return p.requesterID
}

func (p *Player) SetRequesterID(id string) {
	p.mutex.Lock()
	p.requesterID = id
	p.mutex.Unlock()
}

// SetIdleState moves the player to idle and invalidates any playback that
// is still running, so a later end callback from it is dropped as stale.
func (p *Player) SetIdleState() {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.playbackID++
	p.activePlaybackID = 0
	p.committed = true
	p.clearPlaybackLocked()
}

func (p *Player) clearPlaybackLocked() {
	p.state = protocol.PlayerStateIdle
	p.currentURL = ""
	p.position = 0
	p.requesterID = ""
	p.filters = nil
	p.startedAt = time.Time{}
}

// ClaimTrackEnd reports whether an end callback belongs to the current
// playback and has not been reported yet. When toIdle is set the player also
// transitions to idle in the same critical section. The generation and the
// terminated marker together ensure that a superseded playback cannot reset
// a newer state and that the same playback never emits two end events.
func (p *Player) ClaimTrackEnd(playbackID uint64, toIdle bool) bool {
	p.mutex.Lock()
	defer p.mutex.Unlock()

	if p.activePlaybackID != playbackID || p.terminatedPlaybackID == playbackID {
		return false
	}

	p.terminatedPlaybackID = playbackID
	if toIdle {
		p.clearPlaybackLocked()
	}
	return true
}

func (p *Player) SetPausedState(position int64) {
	p.mutex.Lock()
	p.state = protocol.PlayerStatePaused
	p.position = position
	p.startedAt = time.Time{}
	p.mutex.Unlock()
}

// SetIdleStateAfterStop transitions to idle after an explicit stop. The stop
// is authoritative for that playback, so the state is cleared even if the
// end event for it was never emitted.
func (p *Player) SetIdleStateAfterStop(playbackID uint64) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	if p.activePlaybackID != playbackID {
		return
	}
	p.activePlaybackID = 0
	p.clearPlaybackLocked()
}

// SetSeekPosition rebases the playback clock after a seek without changing
// the playing/paused state.
func (p *Player) SetSeekPosition(position int64) {
	p.mutex.Lock()
	p.position = position
	if p.state == protocol.PlayerStatePlaying {
		p.startedAt = time.Now()
	}
	p.mutex.Unlock()
}

func (p *Player) SetResumedState(position int64) {
	p.mutex.Lock()
	p.state = protocol.PlayerStatePlaying
	p.position = position
	p.startedAt = time.Now()
	p.committed = true
	p.mutex.Unlock()
}

// TakeMigrationState marks the player detached, invalidates any in-flight
// play, and returns the committed state to hand over elsewhere.
//
// The committed fields are only written when a play commits, so they are
// safe to read while a play is still preparing; the in-flight reservation
// is discarded so it can never resurface on the detached player. The
// position uses the voice connection's authoritative value when it belongs
// to the same playback, otherwise the player's own clock.
func (p *Player) TakeMigrationState(sourcePosition int64, sourcePlaybackID uint64) (url string, position int64, state string, requesterID string, filters *filter.Filters) {
	p.mutex.Lock()
	defer p.mutex.Unlock()

	p.detached = true
	p.playbackID++

	position = p.position
	if p.state == protocol.PlayerStatePlaying && !p.startedAt.IsZero() {
		position = time.Since(p.startedAt).Milliseconds() + p.position
	}
	if sourcePlaybackID != 0 && sourcePlaybackID == p.activePlaybackID {
		position = sourcePosition
	}
	return p.currentURL, position, p.state, p.requesterID, p.filters.Normalize()
}
