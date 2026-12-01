package server

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"runtime"
	"strconv"
	"sync"
	"time"

	"github.com/disgoorg/snowflake/v2"
	"github.com/gorilla/websocket"
	"github.com/shi-gg/linkdave/server/audio/source"
	"github.com/shi-gg/linkdave/server/protocol"
	"github.com/shi-gg/linkdave/server/voice"
)

// MIGRATE_TOKEN_TTL bounds how long a released migration handoff may be
// claimed. Longer than the drain deadline so a slow client is not punished.
const MIGRATE_TOKEN_TTL = 2 * time.Minute

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin: func(r *http.Request) bool {
		return true // Allow all origins for now
	},
}

type Server struct {
	logger       *slog.Logger
	voiceManager *voice.Manager
	clients      map[string]*Client
	clientsMu    sync.RWMutex
	startTime    time.Time
	draining     bool
	drainMu      sync.RWMutex
	version      string
	password     string

	// disableStatsTicker is set by tests to keep the message stream
	// deterministic.
	disableStatsTicker bool

	// migrations correlates a voice handoff that was released by a
	// migration with the voiceUpdate the client is expected to send for
	// it. A forgotten, repeated or late migration therefore cannot claim a
	// voice connection it does not own. The token is only accepted once.
	migrations   map[string]migrateToken
	migrationsMu sync.Mutex
	migrationSeq uint64
}

type migrateToken struct {
	token    string
	issuedAt time.Time
}

func NewServer(logger *slog.Logger, voiceManager *voice.Manager, version string, password string) *Server {
	s := &Server{
		logger:       logger,
		voiceManager: voiceManager,
		clients:      make(map[string]*Client),
		startTime:    time.Now(),
		version:      version,
		password:     password,
		migrations:   make(map[string]migrateToken),
	}
	voiceManager.SetEventHandler(s)
	if !s.disableStatsTicker {
		s.startTickers()
	}
	return s
}

func (s *Server) startTickers() {
	ticker := time.NewTicker(5 * time.Second)
	go func() {
		for range ticker.C {
			s.sendStats()
		}
	}()
}

func (s *Server) sendStats() {
	stats := s.GetStats()
	s.clientsMu.RLock()
	defer s.clientsMu.RUnlock()

	for _, client := range s.clients {
		client.send(protocol.Message{
			Op:   protocol.OpStats,
			Data: stats,
		})
	}
}

func (s *Server) OnTrackEnd(sessionID string, guildID snowflake.ID, playbackID uint64, src source.Source, reason string) {
	client := s.getClientBySession(sessionID)
	if client == nil {
		return
	}

	player := client.getPlayer(guildID)
	if player == nil || player.GetActivePlaybackID() != playbackID {
		// The playback already ended, was replaced, was stopped, migrated or
		// never reached the player model. Emitting another end event here
		// would duplicate a notification or resurrect idle state over newer
		// activity, so the callback is dropped.
		return
	}

	track := protocol.TrackInfo{
		URL:         src.URL(),
		Duration:    src.Duration(),
		RequesterID: player.GetRequesterID(),
	}

	toIdle := reason != protocol.TrackEndReasonReplaced && reason != protocol.TrackEndReasonStopped
	if !player.ClaimTrackEnd(playbackID, toIdle) {
		return
	}

	client.send(protocol.Message{
		Op: protocol.OpTrackEnd,
		Data: protocol.TrackEndData{
			GuildID: guildID,
			Track:   track,
			Reason:  reason,
		},
	})
}

func (s *Server) OnTrackException(sessionID string, guildID snowflake.ID, src source.Source, err error) {
	client := s.getClientBySession(sessionID)
	if client == nil {
		return
	}

	player := client.getPlayer(guildID)

	track := protocol.TrackInfo{
		URL:      src.URL(),
		Duration: src.Duration(),
	}

	if player != nil {
		track.RequesterID = player.GetRequesterID()
	}

	client.send(protocol.Message{
		Op: protocol.OpTrackError,
		Data: protocol.TrackErrorData{
			GuildID: guildID,
			Track:   track,
			Error:   err.Error(),
		},
	})
}

func (s *Server) OnVoiceDisconnected(sessionID string, guildID snowflake.ID) {
	client := s.getClientBySession(sessionID)
	if client == nil {
		return
	}

	// The player may already have been released by a migration or a
	// requested disconnect. Those paths deliberately released the voice
	// connection and must not be turned back into an unexpected
	// connection_loss event.
	if !client.removePlayer(guildID) {
		return
	}

	client.send(protocol.Message{
		Op: protocol.OpVoiceDisconnect,
		Data: protocol.VoiceDisconnectData{
			GuildID: guildID,
			Reason:  protocol.DisconnectReasonConnectionLost,
		},
	})
}

func (s *Server) HandleWebSocket(w http.ResponseWriter, r *http.Request) {
	if s.IsDraining() {
		http.Error(w, "Node is draining", http.StatusServiceUnavailable)
		return
	}

	if s.password != "" && r.URL.Query().Get("password") != s.password {
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	clientName := r.Header.Get("Client-Name")
	if clientName == "" {
		clientName = "unknown"
	}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		s.logger.Error("failed to upgrade websocket", slog.Any("error", err))
		return
	}

	client := NewClient(s, conn, clientName)
	s.registerClient(client)

	s.logger.Info("client connected",
		slog.String("client", clientName),
		slog.String("session", client.sessionID),
		slog.String("addr", r.RemoteAddr),
	)

	client.send(protocol.Message{
		Op: protocol.OpReady,
		Data: protocol.ReadyData{
			SessionID: client.sessionID,
			Resumed:   false,
		},
	})

	go client.readPump()
	go client.writePump()
}

func (s *Server) registerClient(client *Client) {
	s.clientsMu.Lock()
	defer s.clientsMu.Unlock()
	s.clients[client.sessionID] = client
}

func (s *Server) unregisterClient(client *Client) {
	s.clientsMu.Lock()
	delete(s.clients, client.sessionID)
	s.clientsMu.Unlock()

	// Clean up all voice connections for this client's players
	go client.destroyAllPlayers()
}

func (s *Server) getClientBySession(sessionID string) *Client {
	s.clientsMu.RLock()
	defer s.clientsMu.RUnlock()
	return s.clients[sessionID]
}

func (s *Server) handleMessage(client *Client, msgType int, data []byte) {
	if msgType != websocket.TextMessage {
		return
	}

	var msg struct {
		Op   uint8           `json:"op"`
		Data json.RawMessage `json:"d"`
	}
	if err := json.Unmarshal(data, &msg); err != nil {
		s.logger.Error("failed to unmarshal message", slog.Any("error", err))
		return
	}

	switch msg.Op {
	case protocol.OpVoiceUpdate:
		s.handleVoiceUpdate(client, msg.Data)
	case protocol.OpPlayerMigrate:
		s.handlePlayerMigrate(client, msg.Data)
	default:
		s.logger.Warn("unknown op code", slog.Uint64("op", uint64(msg.Op)))
	}
}

func (s *Server) handleVoiceUpdate(client *Client, data json.RawMessage) {
	var update protocol.VoiceUpdateData
	if err := json.Unmarshal(data, &update); err != nil {
		s.logger.Error("failed to unmarshal voice update", slog.Any("error", err))
		return
	}

	migrated := update.MigrateID != "" && s.consumeMigrateToken(client.sessionID, update.GuildID, update.MigrateID)
	if s.IsDraining() && !migrated {
		// Draining nodes accept no new voice sessions. The migration
		// handoff of an already attached player is the only exception, and
		// it is only honoured when the client echoes the token issued for
		// that guild.
		s.rejectVoiceUpdate(client, update.GuildID, "node is draining")
		return
	}

	s.logger.Info("voice update received",
		slog.String("guild_id", update.GuildID.String()),
		slog.String("channel_id", update.ChannelID.String()),
		slog.Bool("migrated", migrated),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	err := s.voiceManager.Connect(ctx, client.sessionID, update.ClientID, update.GuildID, update.ChannelID, update.SessionID, update.Event)
	if err != nil {
		s.logger.Error("failed to connect to voice", slog.Any("error", err))
		s.rejectVoiceUpdate(client, update.GuildID, protocol.DisconnectReasonConnectionFailed)
		return
	}

	player := client.getOrCreatePlayer(update.GuildID)
	player.SetChannelID(update.ChannelID)

	client.send(protocol.Message{
		Op: protocol.OpVoiceConnect,
		Data: protocol.VoiceConnectData{
			GuildID:   update.GuildID,
			ChannelID: update.ChannelID,
		},
	})
}

func (s *Server) rejectVoiceUpdate(client *Client, guildID snowflake.ID, reason string) {
	client.removePlayer(guildID)
	if err := s.voiceManager.Disconnect(client.sessionID, guildID); err != nil {
		s.logger.Error("failed to clean up rejected voice connection", slog.Any("error", err))
	}

	client.send(protocol.Message{
		Op: protocol.OpVoiceDisconnect,
		Data: protocol.VoiceDisconnectData{
			GuildID: guildID,
			Reason:  reason,
		},
	})
}

func migrateTokenKey(sessionID string, guildID snowflake.ID) string {
	return sessionID + ":" + guildID.String()
}

func (s *Server) issueMigrateToken(sessionID string, guildID snowflake.ID) string {
	s.migrationsMu.Lock()
	defer s.migrationsMu.Unlock()

	s.pruneMigrateTokensLocked()

	s.migrationSeq++
	token := strconv.FormatUint(s.migrationSeq, 36)
	s.migrations[migrateTokenKey(sessionID, guildID)] = migrateToken{token: token, issuedAt: time.Now()}
	return token
}

func (s *Server) consumeMigrateToken(sessionID string, guildID snowflake.ID, token string) bool {
	s.migrationsMu.Lock()
	defer s.migrationsMu.Unlock()

	s.pruneMigrateTokensLocked()

	key := migrateTokenKey(sessionID, guildID)
	pending, ok := s.migrations[key]
	if !ok {
		return false
	}

	// Tokens are single-use: whatever the outcome, the handoff is finished.
	delete(s.migrations, key)

	if pending.token != token {
		return false
	}

	return time.Since(pending.issuedAt) <= MIGRATE_TOKEN_TTL
}

func (s *Server) pruneMigrateTokensLocked() {
	for key, pending := range s.migrations {
		if time.Since(pending.issuedAt) > MIGRATE_TOKEN_TTL {
			delete(s.migrations, key)
		}
	}
}

func (s *Server) handlePlayerMigrate(client *Client, data json.RawMessage) {
	var migrate protocol.PlayerMigrateData
	if err := json.Unmarshal(data, &migrate); err != nil {
		s.logger.Error("failed to unmarshal player migrate", slog.Any("error", err))
		return
	}

	player := client.getPlayer(migrate.GuildID)
	if player == nil {
		s.logger.Warn("player not found for migration", slog.String("guild_id", migrate.GuildID.String()))
		return
	}

	s.migratePlayer(client, player)
}

func (s *Server) migratePlayer(client *Client, player *Player) {
	guildID := player.guildID

	sourcePosition, sourcePlaybackID := s.voiceManager.PositionAndPlayback(client.sessionID, guildID)

	// Detach the player and discard any in-flight play reservation before
	// reporting state: the committed playback is what is handed over, and a
	// play that is still creating its source must not resurrect the player
	// afterwards. The voice connection is only released if the player was
	// still attached, so a duplicate migration never tears down a connection
	// that belongs to a newer player and a migration for a released player
	// cannot recreate one.
	if !client.removePlayer(guildID) {
		return
	}

	url, position, state, requesterID, filters := player.TakeMigrationState(sourcePosition, sourcePlaybackID)

	migrateID := ""
	if s.voiceManager.HasConnection(client.sessionID, guildID) {
		migrateID = s.issueMigrateToken(client.sessionID, guildID)
	}

	if err := s.voiceManager.Disconnect(client.sessionID, guildID); err != nil {
		s.logger.Error("failed to release voice connection on migration", slog.Any("error", err))
	}

	client.send(protocol.Message{
		Op: protocol.OpMigrateReady,
		Data: protocol.MigrateReadyData{
			GuildID:     guildID,
			URL:         url,
			Position:    position,
			State:       state,
			RequesterID: requesterID,
			Filters:     filters,
			MigrateID:   migrateID,
		},
	})

	s.logger.Info("player migration state sent",
		slog.String("guild_id", guildID.String()),
		slog.String("url", url),
		slog.Int64("position", position),
		slog.String("state", state),
	)
}

func (s *Server) GetStats() protocol.StatsData {
	s.clientsMu.RLock()
	defer s.clientsMu.RUnlock()

	var totalPlayers, playingTracks int
	for _, client := range s.clients {
		client.playersMu.RLock()
		totalPlayers += len(client.players)
		for _, p := range client.players {
			if p.GetState() == protocol.PlayerStatePlaying {
				playingTracks++
			}
		}
		client.playersMu.RUnlock()
	}

	var m runtime.MemStats
	runtime.ReadMemStats(&m)

	return protocol.StatsData{
		Players:       totalPlayers,
		PlayingTracks: playingTracks,
		Uptime:        time.Since(s.startTime).Milliseconds(),
		Memory:        m.Alloc,
	}
}

func (s *Server) IsDraining() bool {
	s.drainMu.RLock()
	defer s.drainMu.RUnlock()
	return s.draining
}

func (s *Server) Drain(reason string, deadlineMs int64) {
	s.drainMu.Lock()
	s.draining = true
	s.drainMu.Unlock()

	s.logger.Info("entering drain mode", slog.String("reason", reason), slog.Int64("deadline_ms", deadlineMs))

	s.clientsMu.RLock()
	for _, client := range s.clients {
		client.send(protocol.Message{
			Op: protocol.OpNodeDraining,
			Data: protocol.NodeDrainingData{
				Reason:     reason,
				DeadlineMs: deadlineMs,
			},
		})
	}
	s.clientsMu.RUnlock()
}

func (s *Server) PlayerCount() int {
	s.clientsMu.RLock()
	defer s.clientsMu.RUnlock()

	var total int
	for _, client := range s.clients {
		client.playersMu.RLock()
		total += len(client.players)
		client.playersMu.RUnlock()
	}
	return total
}
