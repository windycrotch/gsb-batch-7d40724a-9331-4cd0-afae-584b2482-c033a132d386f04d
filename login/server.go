package login

import (
	"log"
	"time"

	"github.com/Hucaru/Valhalla/anticheat"
	"github.com/Hucaru/Valhalla/common"
	"github.com/Hucaru/Valhalla/internal"
	"github.com/Hucaru/Valhalla/mnet"
)

// Server state
type Server struct {
	migrating map[mnet.Client]bool
	sessions  map[mnet.Client]*session
	// db        *sql.DB
	worlds       []internal.World
	withPin      bool
	autoRegister bool
	ac           *anticheat.AntiCheat
	stopSweeper  func()
}

// Initialise the server
func (server *Server) Initialise(dbConfig common.DBConfig, withpin bool, autoRegister bool) {
	server.migrating = make(map[mnet.Client]bool)
	server.sessions = make(map[mnet.Client]*session)
	server.withPin = withpin
	server.autoRegister = autoRegister

	err := common.ConnectToDB(dbConfig)

	if err != nil {
		log.Fatal(err.Error())
	}

	log.Println("Connected to database")
	common.CleanupExpiredPendingMigrations()
	server.CleanupDB()

	log.Println("Cleaned up the database")

	// Initialize anti-cheat
	server.ac = anticheat.New(common.DB, nil)
	server.ac.StartCleanup()
	log.Println("Anti-cheat initialized")

	// Safety net for teardown rows a channel/cash-shop process could not finish
	// (crash or sustained DB outage). The login process has no world connection,
	// so it completes only the durable database effects; any missed offline
	// broadcast is rebuilt by the world from the cleared channelID.
	server.stopSweeper = common.StartSessionTerminationSweeper(common.DefaultSessionTerminationExecutor, nil, 30*time.Second)
}

// StopBackgroundWork ends long-lived background helpers such as the session
// termination recovery sweeper. It is safe to call more than once.
func (server *Server) StopBackgroundWork() {
	if server.stopSweeper != nil {
		server.stopSweeper()
		server.stopSweeper = nil
	}
}

// CleanupDB sets all accounts isLogedIn to 0
func (server *Server) CleanupDB() {
	now := time.Now().UnixMilli()
	if _, err := common.DB.Exec("UPDATE characters SET migrationID=-1 WHERE migrationID != -1 AND channelID = -1 AND inCashShop = 0"); err != nil {
		log.Println(err)
	}
	res, err := common.DB.Exec(`UPDATE accounts a
		SET a.isLogedIn = 0
		WHERE a.isLogedIn = 1
		AND NOT EXISTS (
			SELECT 1 FROM characters c
			WHERE c.accountID = a.accountID AND (c.channelID != -1 OR c.inCashShop = 1)
		)
		AND NOT EXISTS (
			SELECT 1 FROM pending_migrations pm
			WHERE pm.accountID = a.accountID AND pm.consumedAt = 0 AND pm.expiresAt >= ?
		)`, now)
	if err != nil {
		log.Fatal(err)
	}
	amount, _ := res.RowsAffected()
	log.Printf("Set %d isLogedin rows to 0.", amount)
}

// ServerDisconnected handler
func (server *Server) ServerDisconnected(conn mnet.Server) {
	for i, v := range server.worlds {
		if v.Conn == conn {
			log.Println(v.Name, "disconnected")
			server.worlds[i].Conn = nil
			server.worlds[i].Channels = []internal.Channel{}
			break
		}
	}
}

// ClientDisconnected from server
func (server *Server) ClientDisconnected(conn mnet.Client) {
	isMigrating := server.migrating[conn]
	sess := server.closeSession(conn)
	if isMigrating {
		// The client is being handed to a channel/cash shop. The migration row
		// owns the session now; the login server must not log the account out or
		// delete the handover, otherwise the destination would reject a valid
		// migration. Any failure to arrive is resolved by the migration TTL and
		// channel-side teardown, not by this disconnect.
		conn.Cleanup()
		return
	}

	// A login-server session never owns a placed character, so there is no world
	// broadcast or channel slot to release here. We still clear the account login
	// flag through the reconciling path so an in-flight migration/teardown cannot
	// be clobbered, and any durable teardown row remains authoritative.
	if sess != nil && sess.onlineMarked && sess.accountID > 0 {
		server.logoutAccountIfIdle(sess.accountID)
	} else if conn.GetAccountID() > 0 {
		server.logoutAccountIfIdle(conn.GetAccountID())
	}

	conn.Cleanup()
}

// logoutAccountIfIdle clears isLogedIn only when nothing still references the
// account (placed character, pending migration, or an unfinished durable
// teardown). This preserves the previous behaviour for a clean login-screen
// disconnect while refusing to fight an in-progress channel teardown.
func (server *Server) logoutAccountIfIdle(accountID int32) {
	if active, err := common.ReconcileAccountLoginState(accountID); err != nil {
		log.Println("Unable to reconcile logout for account", accountID, ":", err)
	} else if active {
		log.Printf("logout deferred for account %d: session work still in progress", accountID)
	}
}
