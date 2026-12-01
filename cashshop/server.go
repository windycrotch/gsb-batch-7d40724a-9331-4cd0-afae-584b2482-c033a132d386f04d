package cashshop

import (
	"context"
	"log"
	"time"

	"github.com/Hucaru/Valhalla/channel"
	"github.com/Hucaru/Valhalla/common"
	"github.com/Hucaru/Valhalla/common/opcode"
	"github.com/Hucaru/Valhalla/internal"
	"github.com/Hucaru/Valhalla/mnet"
	"github.com/Hucaru/Valhalla/mpacket"
)

// Server state
type Server struct {
	id          byte
	worldName   string
	dispatch    chan func()
	world       mnet.Server
	ip          []byte
	port        int16
	migrating   map[mnet.Client]bool
	players     channel.Players
	channels    [20]internal.Channel
	stopSweeper func()
}

// Initialise the server
func (server *Server) Initialise(work chan func(), dbConfig common.DBConfig) {
	server.dispatch = work
	server.id = 50
	server.players = channel.NewPlayers()
	server.migrating = make(map[mnet.Client]bool)

	if err := common.ConnectToDB(dbConfig); err != nil {
		log.Fatal(err)
	}
	common.CleanupExpiredPendingMigrations()
	log.Println("Connected to database")

	log.Println("Initialised game state")

	common.StartMetrics()
	log.Println("Started serving metrics on :" + common.MetricsPort)

	// Recover teardown rows a crashed/partitioned cash-shop process could not
	// finish, and keep retrying rows whose writes are failing.
	server.stopSweeper = common.StartSessionTerminationSweeper(common.DefaultSessionTerminationExecutor, server.offlineBroadcast, 30*time.Second)
}

// offlineBroadcast applies the world roster effect for recovered teardowns. A
// missing world link is non-fatal: the database state still converges and the
// world rebuilds its roster on reconnect.
func (server *Server) offlineBroadcast(characterID int32, name string, guildID int32) error {
	if server.world == nil {
		return nil
	}
	server.world.Send(internal.PacketChannelPlayerDisconnect(characterID, name, guildID))
	return nil
}

// RegisterWithWorld server
func (server *Server) RegisterWithWorld(conn mnet.Server, ip []byte, port int16) {
	server.world = conn
	server.ip = ip
	server.port = port

	server.registerWithWorld()
}

func (server *Server) registerWithWorld() {
	p := mpacket.CreateInternal(opcode.CashShopNew)
	p.WriteBytes(server.ip)
	p.WriteInt16(server.port)
	server.world.Send(p)
}

// ClientDisconnected from server
func (server *Server) ClientDisconnected(conn mnet.Client) {
	plr, err := server.players.GetFromConn(conn)
	if err != nil {
		return
	}

	accountID := conn.GetAccountID()
	expectedMigration := server.migrating[conn]
	if expectedMigration {
		delete(server.migrating, conn)
	}
	if storage := conn.GetCashShopStorage(); storage != nil {
		if cashStorage, ok := storage.(*CashShopStorage); ok {
			log.Printf("Saving cash shop storage for account %d on disconnect\n", accountID)
			if saveErr := cashStorage.save(); saveErr != nil {
				log.Println("Failed to save cash shop storage for account", accountID, ":", saveErr)
			}
		}
	}

	plr.Logout()

	if remPlrErr := server.players.RemoveFromConn(conn); remPlrErr != nil {
		log.Println(remPlrErr)
	}

	if expectedMigration {
		// Honour the migration only while a destination handover still exists.
		// If it has already expired/vanished, fall through to a full teardown.
		active, activeErr := common.HasActivePendingMigration(plr.ID)
		if activeErr != nil {
			log.Printf("cashshop migration disconnect: migration lookup failed for character %d: %v; tearing down", plr.ID, activeErr)
		} else if active {
			conn.SetCashShopStorage(nil)
			return
		}
	}

	// Unexpected cash-shop disconnect: converge the three membership stores via
	// the same durable, exactly-once pipeline used by channel disconnects.
	characterID := plr.ID
	characterName := plr.Name
	worldID := plr.GetWorldID()
	go func() {
		broadcaster := func(cid int32, charName string, guildID int32) error {
			if server.world != nil {
				server.world.Send(internal.PacketChannelPlayerDisconnect(cid, charName, guildID))
			}
			return nil
		}
		_, _, termErr := common.BeginSessionTermination(
			common.DefaultSessionTerminationExecutor,
			accountID, characterID, worldID, int(server.id),
			common.TerminationReasonNetworkDrop, characterName, 0, broadcaster,
		)
		if termErr != nil {
			log.Printf("cashshop session termination did not converge for character %d: %v (residual row retained)", characterID, termErr)
		}
	}()

	conn.SetCashShopStorage(nil)
}

// StopBackgroundWork ends long-lived background helpers such as the session
// termination recovery sweeper. It is safe to call more than once.
func (server *Server) StopBackgroundWork() {
	if server.stopSweeper != nil {
		server.stopSweeper()
		server.stopSweeper = nil
	}
}

// CheckpointAll now uses the saver to flush debounced/coalesced deltas for every player.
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

// GetOrLoadStorage gets or loads cash shop storage for an account
func (server *Server) GetOrLoadStorage(conn mnet.Client) (*CashShopStorage, error) {
	if storage := conn.GetCashShopStorage(); storage != nil {
		if cashStorage, ok := storage.(*CashShopStorage); ok {
			return cashStorage, nil
		}
	}

	accountID := conn.GetAccountID()
	storage, err := LoadStorageByAccountID(accountID)
	if err != nil {
		return nil, err
	}

	conn.SetCashShopStorage(storage)
	return storage, nil
}
