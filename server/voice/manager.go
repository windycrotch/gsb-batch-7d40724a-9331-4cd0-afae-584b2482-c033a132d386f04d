package voice

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	"github.com/disgoorg/disgo/voice"
	"github.com/disgoorg/snowflake/v2"
	"github.com/shi-gg/linkdave/server/audio/filter"
	"github.com/shi-gg/linkdave/server/audio/source"
	"github.com/shi-gg/linkdave/server/protocol"
)

func connectionKey(sessionID string, guildID snowflake.ID) string {
	return sessionID + ":" + guildID.String()
}

type EventHandler interface {
	OnTrackEnd(sessionID string, guildID snowflake.ID, playbackID uint64, src source.Source, reason string)
	OnTrackException(sessionID string, guildID snowflake.ID, src source.Source, err error)
	OnVoiceDisconnected(sessionID string, guildID snowflake.ID)
}

type Manager struct {
	logger        *slog.Logger
	connections   map[string]*Connection
	mutex         sync.RWMutex
	eventHandler  EventHandler
	sourceFactory source.Factory
	newVoiceConn  voice.ConnCreateFunc
}

func NewManager(logger *slog.Logger) *Manager {
	return &Manager{
		logger:        logger,
		connections:   make(map[string]*Connection),
		sourceFactory: source.NewDefaultFactory(),
		newVoiceConn:  voice.NewConn,
	}
}

// SetSourceFactory replaces the factory used to create audio sources.
// It exists so tests can supply sources that do not touch the network.
func (m *Manager) SetSourceFactory(factory source.Factory) {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.sourceFactory = factory
}

// SetVoiceConnFactory replaces the factory used to create Discord voice
// connections, allowing tests to use an in-memory fake.
func (m *Manager) SetVoiceConnFactory(factory voice.ConnCreateFunc) {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.newVoiceConn = factory
}

// HasConnection reports whether a voice connection currently exists.
func (m *Manager) HasConnection(sessionID string, guildID snowflake.ID) bool {
	m.mutex.RLock()
	defer m.mutex.RUnlock()
	_, ok := m.connections[connectionKey(sessionID, guildID)]
	return ok
}

func (m *Manager) SetEventHandler(handler EventHandler) {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.eventHandler = handler
}

func (m *Manager) onTrackEnd(sessionID string, guildID snowflake.ID, playbackID uint64, src source.Source, reason string, err error) {
	m.mutex.RLock()
	handler := m.eventHandler
	m.mutex.RUnlock()

	if handler == nil {
		return
	}

	if reason == protocol.TrackEndReasonError {
		handler.OnTrackException(sessionID, guildID, src, err)
	}

	handler.OnTrackEnd(sessionID, guildID, playbackID, src, reason)
}

func (m *Manager) onDisconnect(sessionID string, guildID snowflake.ID, conn *Connection, key string) {
	m.mutex.Lock()
	current, ok := m.connections[key]
	if !ok || current != conn {
		m.mutex.Unlock()
		return
	}
	delete(m.connections, key)
	handler := m.eventHandler
	m.mutex.Unlock()

	if handler == nil {
		return
	}

	// The connection no longer exists, so a still-playing source will
	// never provide another frame. Terminate it after the disconnect event,
	// at which point the owner has released the player, so the end callback
	// is recognised as stale and cannot resurrect idle state or emit a
	// duplicate trackEnd. The source itself is still closed here so its
	// resources are not leaked.
	conn.detachSource()
	handler.OnVoiceDisconnected(sessionID, guildID)
}

func (m *Manager) Connect(ctx context.Context, sessionID string, userID, guildID, channelID snowflake.ID, discordSessionID string, event protocol.VoiceServerEvent) error {
	m.mutex.Lock()
	key := connectionKey(sessionID, guildID)
	existing, ok := m.connections[key]
	m.mutex.Unlock()

	if ok {
		return existing.HandleVoiceUpdate(ctx, channelID, discordSessionID, event)
	}

	var conn *Connection
	conn, err := NewConnection(ctx, m.logger, userID, guildID, channelID, discordSessionID, event,
		func(playbackID uint64, src source.Source, reason string, err error) {
			m.onTrackEnd(sessionID, guildID, playbackID, src, reason, err)
		},
		func() {
			m.onDisconnect(sessionID, guildID, conn, key)
		},
		m.newVoiceConn,
	)

	if err != nil {
		return fmt.Errorf("failed to create voice connection: %w", err)
	}

	m.mutex.Lock()
	if existing, ok := m.connections[key]; ok {
		m.mutex.Unlock()
		conn.Close()
		return existing.HandleVoiceUpdate(ctx, channelID, discordSessionID, event)
	}
	m.connections[key] = conn
	m.mutex.Unlock()

	return nil
}

func (m *Manager) getConnection(sessionID string, guildID snowflake.ID) *Connection {
	m.mutex.RLock()
	defer m.mutex.RUnlock()
	return m.connections[connectionKey(sessionID, guildID)]
}

func (m *Manager) Play(ctx context.Context, sessionID string, guildID snowflake.ID, url string, startTime int64, playbackID uint64, filters *filter.Filters) (source.Source, error) {
	conn := m.getConnection(sessionID, guildID)
	if conn == nil {
		return nil, fmt.Errorf("no voice connection for guild %s", guildID)
	}

	factory := m.sourceFactory
	src, err := factory.CreateFromURL(ctx, url, startTime, filters)
	if err != nil {
		return nil, fmt.Errorf("failed to create audio source: %w", err)
	}

	if err := conn.Play(ctx, src, playbackID); err != nil {
		src.Close()
		return nil, err
	}

	return src, nil
}

func (m *Manager) Pause(sessionID string, guildID snowflake.ID) error {
	conn := m.getConnection(sessionID, guildID)
	if conn == nil {
		return fmt.Errorf("no voice connection for guild %s", guildID)
	}

	conn.Pause()
	return nil
}

func (m *Manager) Resume(sessionID string, guildID snowflake.ID) error {
	conn := m.getConnection(sessionID, guildID)
	if conn == nil {
		return fmt.Errorf("no voice connection for guild %s", guildID)
	}

	conn.Resume()
	return nil
}

func (m *Manager) Stop(sessionID string, guildID snowflake.ID) error {
	conn := m.getConnection(sessionID, guildID)
	if conn == nil {
		return fmt.Errorf("no voice connection for guild %s", guildID)
	}

	conn.Stop()
	return nil
}

func (m *Manager) Seek(sessionID string, guildID snowflake.ID, position int64) error {
	conn := m.getConnection(sessionID, guildID)
	if conn == nil {
		return fmt.Errorf("no voice connection for guild %s", guildID)
	}

	return conn.SeekTo(position)
}

func (m *Manager) Position(sessionID string, guildID snowflake.ID) int64 {
	conn := m.getConnection(sessionID, guildID)
	if conn == nil {
		return 0
	}

	return conn.Position()
}

// PositionAndPlayback returns the source position together with the
// playback generation currently installed on the connection, read under a
// single lock. Pause/stop bookkeeping uses it so the frozen position always
// belongs to the playback the operation applies to.
func (m *Manager) PositionAndPlayback(sessionID string, guildID snowflake.ID) (int64, uint64) {
	conn := m.getConnection(sessionID, guildID)
	if conn == nil {
		return 0, 0
	}

	return conn.positionAndPlayback()
}

// DisconnectPlayback releases the voice connection only if it is still
// playing the given generation. A play request that loses a race to a
// migration or disconnect uses this so it cannot tear down a connection
// that a newer player (for example a migration handoff) now owns.
func (m *Manager) DisconnectPlayback(sessionID string, guildID snowflake.ID, playbackID uint64) bool {
	key := connectionKey(sessionID, guildID)

	conn := m.getConnection(sessionID, guildID)
	if conn == nil || !conn.ownsPlayback(playbackID) {
		return false
	}

	m.mutex.Lock()
	if m.connections[key] != conn {
		m.mutex.Unlock()
		return false
	}
	delete(m.connections, key)
	m.mutex.Unlock()

	go m.closeConnection(sessionID, guildID, conn)
	return true
}

func (m *Manager) closeConnection(sessionID string, guildID snowflake.ID, conn *Connection) {
	conn.Close()

	m.logger.Info("voice connection closed",
		slog.String("session", sessionID),
		slog.String("guild_id", guildID.String()),
	)
}

func (m *Manager) Disconnect(sessionID string, guildID snowflake.ID) error {
	key := connectionKey(sessionID, guildID)

	m.mutex.Lock()

	conn, ok := m.connections[key]
	if !ok {
		m.mutex.Unlock()
		return nil
	}

	delete(m.connections, key)
	m.mutex.Unlock()

	go m.closeConnection(sessionID, guildID, conn)

	return nil
}

func (m *Manager) Close() {
	m.mutex.Lock()
	conns := make([]*Connection, 0, len(m.connections))
	for key, conn := range m.connections {
		conns = append(conns, conn)
		delete(m.connections, key)
	}
	m.mutex.Unlock()

	// Close outside the lock: closing emits an end callback which calls
	// back into the manager (onTrackEnd) and would otherwise deadlock.
	for _, conn := range conns {
		conn.Close()
	}
}
