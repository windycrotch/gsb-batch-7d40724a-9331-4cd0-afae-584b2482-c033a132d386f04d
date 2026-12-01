package channel

import (
	"bytes"
	"context"
	"log"
	"runtime"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/dop251/goja"
	_ "github.com/go-sql-driver/mysql" // don't need full import
	"github.com/prometheus/client_golang/prometheus"

	"github.com/Hucaru/Valhalla/anticheat"
	"github.com/Hucaru/Valhalla/common"
	"github.com/Hucaru/Valhalla/common/opcode"
	"github.com/Hucaru/Valhalla/internal"
	"github.com/Hucaru/Valhalla/mnet"
	"github.com/Hucaru/Valhalla/mpacket"
	"github.com/Hucaru/Valhalla/nx"
)

type rates struct {
	exp   float32
	drop  float32
	mesos float32
}

// Server state
type Server struct {
	id        byte
	worldName string
	// All field/map-visible state is owned by this dispatch loop. Mutable field
	// collections intentionally rely on that ownership model rather than heavy
	// per-pool locking.
	dispatch           chan func()
	dispatchOwnerGID   int64
	world              mnet.Server
	ip                 []byte
	port               int16
	maxPop             int16
	migrating          map[mnet.Client]bool
	players            Players
	channels           [20]internal.Channel
	cashShop           internal.CashShop
	fields             map[int32]*field
	header             string
	npcChat            map[mnet.Client]*npcChatController
	questDialogs       map[mnet.Client]*questDialog
	questScriptStore   *scriptStore
	npcScriptStore     *scriptStore
	portalScriptStore  *scriptStore
	reactorScriptStore *scriptStore
	eventScriptStore   *scriptStore
	parties            map[int32]*party
	guilds             map[int32]*guild
	events             map[int32]*event
	rates              rates
	autoBan            bool
	ac                 *anticheat.AntiCheat
	avatarMegaphoneSeq uint64
	merchantShops      map[int64]*merchantRoom
	merchantByChar     map[int32]*merchantRoom
	transports         *transportScheduler
	stopSweeper        func()
	stopOrphan         func()
}

const debugDispatchOwnershipAssertions = false

func currentDebugGID() int64 {
	buf := make([]byte, 64)
	n := runtime.Stack(buf, false)
	fields := bytes.Fields(buf[:n])
	if len(fields) < 2 {
		return 0
	}
	gid, err := strconv.ParseInt(string(fields[1]), 10, 64)
	if err != nil {
		return 0
	}
	return gid
}

// post queues work onto the channel dispatch loop. If the queue is not ready to
// receive immediately, a helper goroutine waits so the caller never mutates
// field-owned state directly.
func (server *Server) post(fn func()) {
	if server == nil || fn == nil {
		return
	}
	defer func() {
		if r := recover(); r != nil && debugDispatchOwnershipAssertions {
			log.Printf("server.post recovered: %v", r)
		}
	}()
	if server.dispatch == nil {
		fn()
		return
	}

	select {
	case server.dispatch <- fn:
	default:
		go func(dispatch chan func()) {
			defer func() {
				if r := recover(); r != nil && debugDispatchOwnershipAssertions {
					log.Printf("server.post async recovered: %v", r)
				}
			}()
			dispatch <- fn
		}(server.dispatch)
	}
}

func (server *Server) MarkDispatchOwner() {
	if !debugDispatchOwnershipAssertions || server == nil {
		return
	}
	atomic.StoreInt64(&server.dispatchOwnerGID, currentDebugGID())
}

func (server *Server) assertDispatchOwnership(context string) {
	if !debugDispatchOwnershipAssertions || server == nil {
		return
	}
	owner := atomic.LoadInt64(&server.dispatchOwnerGID)
	if owner == 0 {
		return
	}
	current := currentDebugGID()
	if current == 0 || current == owner {
		return
	}
	log.Printf("dispatch ownership violation context=%s current_g=%d owner_g=%d", context, current, owner)
}

func prepareLogoutSnapshot(plr *Player) Player {
	if plr == nil {
		return Player{}
	}
	if plr.inst != nil {
		if pos, err := plr.inst.calculateNearestSpawnPortalID(plr.pos); err == nil {
			plr.mapPos = pos
		}
	}

	snapshot := *plr
	snapshot.inst = nil
	return snapshot
}

// terminateSession runs the recoverable teardown for an unexpected disconnect
// (network drop or normal logout). All cross-store effects flow through the
// durable session_terminations ledger in common, so a database failure leaves a
// recognisable residue instead of being silently dropped, and re-triggering the
// disconnect can only apply each effect once.
func (server *Server) terminateSession(plrSnapshot Player, accountID int32, guildID int32, reason common.TerminationReason) {
	go func() {
		// The checkpoint save is one-time gameplay persistence and is kept out of
		// the idempotent termination ledger (which only owns session membership
		// state). A failure here is logged but does not block convergence.
		plrSnapshot.Logout()

		broadcaster := func(characterID int32, name string, guild int32) error {
			if server == nil || server.world == nil {
				// No world link right now: treat the notification as satisfied. The
				// world rebuilds its roster from channelID once it reconnects, and
				// the remaining steps still clear that column durably.
				return nil
			}
			server.world.Send(internal.PacketChannelPlayerDisconnect(characterID, name, guild))
			return nil
		}

		_, _, err := common.BeginSessionTermination(
			common.DefaultSessionTerminationExecutor,
			accountID,
			plrSnapshot.ID,
			plrSnapshot.worldID,
			int(server.id),
			reason,
			plrSnapshot.Name,
			guildID,
			broadcaster,
		)
		if err != nil {
			log.Printf("session termination did not converge for character %d: %v (residual row retained for recovery)", plrSnapshot.ID, err)
		}
	}()
}

// Initialise the server
func (server *Server) Initialise(work chan func(), dbConfig common.DBConfig, dropsJson, reactorJson, reactorDropsJson, gachaponJson string) {
	server.dispatch = work

	if err := common.ConnectToDB(dbConfig); err != nil {
		log.Fatal(err)
	}
	log.Println("Connected to database")
	common.CleanupExpiredPendingMigrations()

	server.fields = make(map[int32]*field)
	server.migrating = make(map[mnet.Client]bool)

	// Default rates (world may override later)
	server.rates = rates{
		exp:   1,
		drop:  1,
		mesos: 1,
	}

	start := time.Now()
	if err := populateDropTable(dropsJson); err != nil {
		log.Fatal(err)
	}
	elapsed := time.Since(start)
	log.Println("Loaded and parsed drop data in", elapsed)

	start = time.Now()
	if err := populateReactorTable(reactorJson); err != nil {
		log.Fatal(err)
	}
	elapsed = time.Since(start)
	log.Println("Loaded and parsed reactor data in", elapsed)

	start = time.Now()
	if err := populateReactorDropTable(reactorDropsJson); err != nil {
		log.Fatal(err)
	}
	elapsed = time.Since(start)
	log.Println("Loaded and parsed reactor drop data in", elapsed)

	start = time.Now()
	if err := populateGachaponTable(gachaponJson); err != nil {
		log.Fatal(err)
	}
	elapsed = time.Since(start)
	log.Println("Loaded and parsed gachapon data in", elapsed)

	for fieldID, nxMap := range nx.GetMaps() {
		server.fields[fieldID] = &field{
			id:       fieldID,
			Data:     nxMap,
			Dispatch: server.dispatch,
		}
		server.fields[fieldID].formatFootholds()
		server.fields[fieldID].calculateFieldLimits()
		server.fields[fieldID].createInstance(&server.rates, server)
	}

	log.Println("Initialised game state")

	// Register metrics gauge only once per process
	if _, ok := common.MetricsGauges["player_count"]; !ok {
		common.MetricsGauges["player_count"] = prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "player_count",
			Help: "Number of players in this channel",
		}, []string{"channel", "world"})
		prometheus.MustRegister(common.MetricsGauges["player_count"])
	}

	if _, ok := common.MetricsCounters["monster_kills_total"]; !ok {
		common.MetricsCounters["monster_kills_total"] = prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "monster_kills_total",
			Help: "Total number of monsters killed",
		}, []string{"channel", "world", "character_id"})
		prometheus.MustRegister(common.MetricsCounters["monster_kills_total"])
	}

	if _, ok := common.MetricsGauges["ongoing_trades"]; !ok {
		common.MetricsGauges["ongoing_trades"] = prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "ongoing_trades",
			Help: "Number of ongoing trades",
		}, []string{"channel", "world"})
		prometheus.MustRegister(common.MetricsGauges["ongoing_trades"])
	}

	if _, ok := common.MetricsGauges["ongoing_minigames"]; !ok {
		common.MetricsGauges["ongoing_minigames"] = prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "ongoing_minigames",
			Help: "Number of ongoing minigames",
		}, []string{"channel", "world"})
		prometheus.MustRegister(common.MetricsGauges["ongoing_minigames"])
	}

	if _, ok := common.MetricsGauges["ongoing_npc_interactions"]; !ok {
		common.MetricsGauges["ongoing_npc_interactions"] = prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "ongoing_npc_interactions",
			Help: "Number of ongoing NPC script interactions",
		}, []string{"channel", "world"})
		prometheus.MustRegister(common.MetricsGauges["ongoing_npc_interactions"])
	}

	if _, ok := common.MetricsGauges["party_count"]; !ok {
		common.MetricsGauges["party_count"] = prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "party_count",
			Help: "Number of active parties",
		}, []string{"channel", "world"})
		prometheus.MustRegister(common.MetricsGauges["party_count"])
	}

	common.StartMetrics()
	log.Println("Started serving metrics on :" + common.MetricsPort)

	server.loadScripts()

	server.players = NewPlayers()
	server.parties = make(map[int32]*party)
	server.guilds = make(map[int32]*guild)
	server.events = make(map[int32]*event)
	server.merchantShops = make(map[int64]*merchantRoom)
	server.merchantByChar = make(map[int32]*merchantRoom)
	server.loadMerchants()

	// Initialize anti-cheat
	server.ac = anticheat.New(common.DB, server.dispatch)
	server.ac.StartCleanup()
	server.ac.SetOnBan(func(accountID int32) {
		server.KickAccount(accountID)
	})
	log.Println("Anti-cheat initialized")

	server.transports = newTransportScheduler(server)
	go server.transports.run()
	go scheduleMerchantExpiry(server)
	go scheduleItemExpiry(server)

	// Resume teardown work left behind by a previous process (crash mid-write)
	// and keep recovering any row whose writes keep failing. The world broadcast
	// is best-effort: when the world link is down the row still converges in the
	// database and the world rebuilds its roster on reconnect.
	server.stopSweeper = common.StartSessionTerminationSweeper(common.DefaultSessionTerminationExecutor, server.offlineBroadcast, 30*time.Second)
	server.stopOrphan = server.startOrphanedMigrationRecovery()
}

// orphanedMigrationRecoveryInterval is longer than the migration TTL (30s) so a
// migration still within its handover window is never mistaken for a stuck one.
const orphanedMigrationRecoveryInterval = 90 * time.Second

// startOrphanedMigrationRecovery periodically finishes migrations that were
// initiated (migrationID set / cash-shop flag on) but whose client never reached
// a destination and whose pending migration row has expired. The returned
// function stops the loop.
func (server *Server) startOrphanedMigrationRecovery() func() {
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		run := func() {
			defer func() {
				if r := recover(); r != nil {
					log.Printf("orphaned migration recovery panic: %v", r)
				}
			}()
			server.recoverOrphanedMigrations(ctx)
		}

		run() // clean up state left by a previous process immediately
		ticker := time.NewTicker(orphanedMigrationRecoveryInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				run()
			}
		}
	}()
	return cancel
}

// offlineBroadcast is the world-server notification hook for recovered
// teardowns. A missing world link is reported as success so database convergence
// is not blocked; roster truth is rebuilt from channelID on reconnect.
func (server *Server) offlineBroadcast(characterID int32, name string, guildID int32) error {
	if server == nil || server.world == nil {
		return nil
	}
	server.world.Send(internal.PacketChannelPlayerDisconnect(characterID, name, guildID))
	return nil
}

// recoverOrphanedMigrations finishes migrations whose client never reached a
// destination: a migration flag is still set but no live pending migration
// exists. These are reclassified as unexpected disconnects.
func (server *Server) recoverOrphanedMigrations(ctx context.Context) {
	ids, err := common.CharactersWithStuckMigrations(100)
	if err != nil {
		log.Printf("orphaned migration scan failed: %v", err)
		return
	}
	for _, characterID := range ids {
		select {
		case <-ctx.Done():
			return
		default:
		}

		// Skip rows already owned by a teardown record to avoid double handling.
		if existing, gErr := common.DefaultSessionTerminationExecutor.Get(characterID); gErr == nil && existing != nil && existing.Pending() {
			continue
		}

		var accountID int32
		var worldID byte
		var name string
		if err := common.DB.QueryRow("SELECT accountID, worldID, name FROM characters WHERE ID=?", characterID).
			Scan(&accountID, &worldID, &name); err != nil {
			log.Printf("orphaned migration: unable to load character %d: %v", characterID, err)
			continue
		}

		_, _, tErr := common.BeginSessionTermination(
			common.DefaultSessionTerminationExecutor,
			accountID, characterID, worldID, int(server.id),
			common.TerminationReasonNetworkDrop, name, 0, server.offlineBroadcast,
		)
		if tErr != nil {
			log.Printf("orphaned migration teardown failed for character %d: %v", characterID, tErr)
		}
	}
}

func (server *Server) loadScripts() {
	server.npcChat = make(map[mnet.Client]*npcChatController)
	server.questDialogs = make(map[mnet.Client]*questDialog)
	server.npcScriptStore = createScriptStore("scripts/npc", server.dispatch) // make folder a config param
	start := time.Now()
	_ = server.npcScriptStore.loadScripts()
	elapsed := time.Since(start)
	log.Println("Loaded npc scripts in", elapsed)

	go server.npcScriptStore.monitor(func(name string, program *goja.Program) {})

	server.questScriptStore = createScriptStore("scripts/quest", server.dispatch)
	start = time.Now()
	_ = server.questScriptStore.loadScripts()
	elapsed = time.Since(start)
	log.Println("Loaded quest scripts in", elapsed)

	go server.questScriptStore.monitor(func(name string, program *goja.Program) {})

	server.eventScriptStore = createScriptStore("scripts/event", server.dispatch) // make folder a config param
	start = time.Now()
	_ = server.eventScriptStore.loadScripts()
	elapsed = time.Since(start)
	log.Println("Loaded event scripts in", elapsed)

	go server.eventScriptStore.monitor(func(name string, program *goja.Program) {})

	server.portalScriptStore = createScriptStore("scripts/portal", server.dispatch)
	start = time.Now()
	_ = server.portalScriptStore.loadScripts()
	elapsed = time.Since(start)
	log.Println("Loaded portal scripts in", elapsed)

	go server.portalScriptStore.monitor(func(name string, program *goja.Program) {})

	server.reactorScriptStore = createScriptStore("scripts/reactor", server.dispatch)
	start = time.Now()
	_ = server.reactorScriptStore.loadScripts()
	elapsed = time.Since(start)
	log.Println("Loaded reactor scripts in", elapsed)

	go server.reactorScriptStore.monitor(func(name string, program *goja.Program) {})
}

// SendCountdownToPlayers - Send a countdown to players that appears as a clock
func (server *Server) SendCountdownToPlayers(t int32) {
	if t == 0 {
		server.players.broadcast(packetHideCountdown())
	} else {
		server.players.broadcast(packetShowCountdown(t))
	}
}

// SendLostWorldConnectionMessage - Send message to players alerting them of whatever they do it won't be saved
func (server *Server) SendLostWorldConnectionMessage() {
	server.players.broadcast(packetMessageNotice("Cannot connect to world server, any action from the point until the countdown disappears won't be processed"))
}

func (server *Server) KickAccount(accountID int32) {
	if server == nil {
		return
	}

	do := func() {
		server.players.observe(func(plr *Player) {
			if plr == nil || plr.Conn == nil {
				return
			}
			if plr.Conn.GetAccountID() != accountID {
				return
			}
			plr.Kick()
		})
	}

	if server.dispatch != nil {
		select {
		case server.dispatch <- do:
			return
		default:
			do()
			return
		}
	}

	do()
}

// RegisterWithWorld server
func (server *Server) RegisterWithWorld(conn mnet.Server, ip []byte, port int16, maxPop int16) {
	server.world = conn
	server.ip = ip
	server.port = port
	server.maxPop = maxPop

	server.registerWithWorld()
}

func (server *Server) registerWithWorld() {
	p := mpacket.CreateInternal(opcode.ChannelNew)
	p.WriteBytes(server.ip)
	p.WriteInt16(server.port)
	p.WriteInt16(server.maxPop)
	server.world.Send(p)
}

// ClientDisconnected from server
func (server *Server) ClientDisconnected(conn mnet.Client) {
	plr, err := server.players.GetFromConn(conn)
	if err != nil {
		return
	}

	defer func() {
		conn.Cleanup()
		common.MetricsGauges["player_count"].With(prometheus.Labels{
			"channel": strconv.Itoa(int(server.id)),
			"world":   server.worldName,
		}).Dec()
	}()

	if plr != nil && (plr.doorMapID != 0 || plr.townDoorMapID != 0) {
		removeMysticDoor(plr)
	}

	server.handleWeddingDisconnect(plr)

	if plr != nil && plr.event != nil && plr.event.playerLeaveEventCallback != nil {
		plr.event.playerLeaveEventCallback(scriptPlayerWrapper{plr: plr, server: server})
	}

	if plr != nil {
		if field, ok := server.fields[plr.mapID]; ok && plr.inst != nil {
			if inst, ierr := field.getInstance(plr.inst.id); ierr == nil {
				if remErr := inst.removePlayer(plr, true); remErr != nil {
					log.Println(remErr)
				}
			} else {
				log.Println("Unable to find instance for player on disconnect:", ierr)
			}
		}
	}

	expectedMigration := server.migrating[conn]
	if expectedMigration {
		delete(server.migrating, conn)
	}

	if _, ok := server.npcChat[conn]; ok {
		delete(server.npcChat, conn)
		server.updateNPCInteractionMetric(-1)
	}

	if remPlrErr := server.players.RemoveFromConn(conn); remPlrErr != nil {
		log.Println(remPlrErr)
	}

	var guildID int32 = 0
	if plr.guild != nil {
		guildID = plr.guild.id
	}
	if plr != nil {
		snapshot := prepareLogoutSnapshot(plr)
		if expectedMigration {
			// A migration-marked connection is a genuine in-flight migration only
			// while the destination handover still exists. In that case the
			// character is moving, not leaving: no offline broadcast, no channel
			// clear, no account logout. If the migration is already gone/expired the
			// client will never arrive anywhere, so fall through to full teardown.
			active, activeErr := common.HasActivePendingMigration(plr.ID)
			if activeErr != nil {
				log.Printf("migration disconnect: unable to verify pending migration for character %d: %v; treating as unexpected disconnect", plr.ID, activeErr)
			} else if active {
				return
			}
		}
		// Normal logout and network drop share the same durable pipeline. The
		// ledger makes the three membership stores converge even when individual
		// writes fail, and deduplicates repeated triggers.
		server.terminateSession(snapshot, conn.GetAccountID(), guildID, common.TerminationReasonNetworkDrop)
	}
}

// StopBackgroundWork ends long-lived background helpers such as the session
// termination recovery sweeper and orphaned-migration scan. It is safe to call
// more than once.
func (server *Server) StopBackgroundWork() {
	if server.stopSweeper != nil {
		server.stopSweeper()
		server.stopSweeper = nil
	}
	if server.stopOrphan != nil {
		server.stopOrphan()
		server.stopOrphan = nil
	}
}

// CheckpointAll now uses the saver to flush debounced/coalesced deltas for every Player.
func (server *Server) CheckpointAll(ctx context.Context) {
	if server.dispatch == nil {
		return
	}

	done := make(chan struct{})

	select {
	case <-ctx.Done():
		log.Println("CheckpointAll: cancelled before scheduling flush:", ctx.Err())
		return

	case server.dispatch <- func() {
		server.players.Flush()
		close(done)
	}:
	}

	select {
	case <-ctx.Done():
		log.Println("CheckpointAll: cancelled while waiting for flush:", ctx.Err())
		return
	case <-time.After(10 * time.Second):
		log.Println("CheckpointAll: timed out waiting for dispatcher flush (dispatcher may be stopped)")
		return
	case <-done:
		return
	}
}

// startAutosave periodically flushes deltas via the saver.
func (server *Server) StartAutosave(ctx context.Context) {
	if server.dispatch == nil {
		return
	}
	const interval = 30 * time.Second

	var scheduleNext func()
	scheduleNext = func() {
		select {
		case <-ctx.Done():
			return
		default:
		}
		time.AfterFunc(interval, func() {
			select {
			case <-ctx.Done():
				return
			case server.dispatch <- func() {
				server.players.Flush()
				scheduleNext()
			}:
			}
		})
	}

	select {
	case <-ctx.Done():
		return
	case server.dispatch <- func() {
		server.players.Flush()
		scheduleNext()
	}:
	}
}

func (server *Server) updatePartyMetric() {
	if server.worldName == "" {
		return
	}
	common.MetricsGauges["party_count"].With(prometheus.Labels{
		"channel": strconv.Itoa(int(server.id)),
		"world":   server.worldName,
	}).Set(float64(len(server.parties)))
}

func (server *Server) updateMobKillMetric(charID int32) {
	if server.worldName == "" {
		return
	}
	common.MetricsCounters["monster_kills_total"].With(prometheus.Labels{
		"channel":      strconv.Itoa(int(server.id)),
		"world":        server.worldName,
		"character_id": strconv.Itoa(int(charID)),
	}).Inc()
}

func (server *Server) updateTradeMetric(delta int) {
	if server.worldName == "" {
		return
	}
	common.MetricsGauges["ongoing_trades"].With(prometheus.Labels{
		"channel": strconv.Itoa(int(server.id)),
		"world":   server.worldName,
	}).Add(float64(delta))
}

func (server *Server) updateMinigameMetric(delta int) {
	if server.worldName == "" {
		return
	}
	common.MetricsGauges["ongoing_minigames"].With(prometheus.Labels{
		"channel": strconv.Itoa(int(server.id)),
		"world":   server.worldName,
	}).Add(float64(delta))
}

func (server *Server) updateNPCInteractionMetric(delta int) {
	if server.worldName == "" {
		return
	}
	common.MetricsGauges["ongoing_npc_interactions"].With(prometheus.Labels{
		"channel": strconv.Itoa(int(server.id)),
		"world":   server.worldName,
	}).Add(float64(delta))
}
