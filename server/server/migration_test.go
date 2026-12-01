package server

// End-to-end tests for the drain/migration handoff and the state
// consistency guarantees around it. They drive the real Server over a real
// WebSocket with only Discord voice connections and audio sources faked.

import (
	"errors"
	"testing"
	"time"

	"github.com/shi-gg/linkdave/server/protocol"
)

// TestNormalPlaybackPaths verifies connect/play/pause/resume/stop still
// behave as before, including the events clients rely on.
func TestNormalPlaybackPaths(t *testing.T) {
	h := newHarness(t)

	h.connectVoice(TEST_GUILD_ID)
	if got := h.playerCount(); got != 1 {
		t.Fatalf("player count after connect = %d, want 1", got)
	}

	h.play(TEST_GUILD_ID, "https://example.com/a.mp3", 0)
	if got := h.getPlayer(TEST_GUILD_ID).GetState(); got != protocol.PlayerStatePlaying {
		t.Fatalf("state after play = %q, want playing", got)
	}

	if status := h.client.post(t, TEST_GUILD_ID, "pause", nil); status != 204 {
		t.Fatalf("pause status = %d, want 204", status)
	}
	if data := h.client.expectOp(t, protocol.OpPlayerUpdate).Data.(protocol.PlayerUpdateData); data.State != protocol.PlayerStatePaused {
		t.Fatalf("pause update state = %q, want paused", data.State)
	}

	if status := h.client.post(t, TEST_GUILD_ID, "resume", nil); status != 204 {
		t.Fatalf("resume status = %d, want 204", status)
	}
	if data := h.client.expectOp(t, protocol.OpPlayerUpdate).Data.(protocol.PlayerUpdateData); data.State != protocol.PlayerStatePlaying {
		t.Fatalf("resume update state = %q, want playing", data.State)
	}

	if status := h.client.post(t, TEST_GUILD_ID, "stop", nil); status != 204 {
		t.Fatalf("stop status = %d, want 204", status)
	}

	// The stop produces one trackEnd and one playerUpdate; their order is
	// not part of the contract.
	var sawEnd, sawIdle bool
	for range 2 {
		msg := h.client.next(t)
		switch msg.Op {
		case protocol.OpTrackEnd:
			sawEnd = msg.Data.(protocol.TrackEndData).Reason == protocol.TrackEndReasonStopped
		case protocol.OpPlayerUpdate:
			sawIdle = msg.Data.(protocol.PlayerUpdateData).State == protocol.PlayerStateIdle
		}
	}
	if !sawEnd || !sawIdle {
		t.Fatalf("stop events: end=%v idle=%v, want both", sawEnd, sawIdle)
	}
	if got := h.getPlayer(TEST_GUILD_ID).GetState(); got != protocol.PlayerStateIdle {
		t.Fatalf("state after stop = %q, want idle", got)
	}

	// A second stop is a no-op that must not emit another end.
	if status := h.client.post(t, TEST_GUILD_ID, "stop", nil); status != 204 {
		t.Fatalf("second stop status = %d, want 204", status)
	}
	h.client.drain() // idle playerUpdate for the repeated stop is allowed
	if n := h.client.countOps(protocol.OpTrackEnd); n != 0 {
		t.Fatalf("second stop emitted %d extra track ends", n)
	}

	if status := h.client.post(t, TEST_GUILD_ID, "disconnect", nil); status != 204 {
		t.Fatalf("disconnect status = %d, want 204", status)
	}
	if data := h.client.waitOp(t, protocol.OpVoiceDisconnect).Data.(protocol.VoiceDisconnectData); data.Reason != protocol.DisconnectReasonRequested {
		t.Fatalf("disconnect reason = %q", data.Reason)
	}
	if got := h.playerCount(); got != 0 {
		t.Fatalf("player count after disconnect = %d, want 0", got)
	}
}

// TestMigrateReportsStateAndReleasesPlayers covers the basic handoff: every
// field is reported, the player count drops, and releasing the voice
// connection does not surface as a connection loss.
func TestMigrateReportsStateAndReleasesPlayers(t *testing.T) {
	h := newHarness(t)

	h.connectVoice(TEST_GUILD_ID)
	h.connectVoice(TEST_GUILD_ID_2)
	h.play(TEST_GUILD_ID, "https://example.com/a.mp3", 0)
	h.play(TEST_GUILD_ID_2, "https://example.com/b.mp3", 0)

	// Advance the first track deterministically by pulling frames through
	// its fake voice connection.
	conn := h.voices.forGuild(TEST_GUILD_ID)
	if conn == nil {
		t.Fatalf("no fake voice conn for guild")
	}
	for range 5 {
		if err := conn.pullFrame(); err != nil {
			t.Fatalf("pull frame: %v", err)
		}
	}
	src := h.sources.byURL("https://example.com/a.mp3")
	wantPos := src.Position()

	if got := h.playerCount(); got != 2 {
		t.Fatalf("player count before migrate = %d, want 2", got)
	}

	h.client.migrate(t, TEST_GUILD_ID)
	ready := h.client.waitOp(t, protocol.OpMigrateReady).Data.(protocol.MigrateReadyData)
	if ready.GuildID != TEST_GUILD_ID {
		t.Fatalf("migrate guild = %s", ready.GuildID)
	}
	if ready.URL != "https://example.com/a.mp3" {
		t.Fatalf("migrate url = %q", ready.URL)
	}
	if ready.State != protocol.PlayerStatePlaying {
		t.Fatalf("migrate state = %q, want playing", ready.State)
	}
	if ready.RequesterID != "requester-1" {
		t.Fatalf("migrate requester = %q", ready.RequesterID)
	}
	if ready.Position < wantPos || ready.Position > wantPos+50 {
		t.Fatalf("migrate position = %d, want ~%d", ready.Position, wantPos)
	}
	if ready.MigrateID == "" {
		t.Fatalf("migrate id missing; client cannot perform the handoff")
	}
	if got := h.playerCount(); got != 1 {
		t.Fatalf("player count after first migrate = %d, want 1", got)
	}

	// The released connection must not surface as a connection loss and
	// the released player must not emit a track end.
	waitForNoMessage(t, h.client, 100*time.Millisecond)

	h.client.migrate(t, TEST_GUILD_ID_2)
	ready = h.client.waitOp(t, protocol.OpMigrateReady).Data.(protocol.MigrateReadyData)
	if ready.GuildID != TEST_GUILD_ID_2 || ready.URL != "https://example.com/b.mp3" {
		t.Fatalf("second migrate = %+v", ready)
	}
	if got := h.playerCount(); got != 0 {
		t.Fatalf("player count after full migration = %d, want 0", got)
	}
}

// TestMigrateRepeatedAndLateRequests checks that repeated or late
// migrations neither resurrect a player nor produce extra events.
func TestMigrateRepeatedAndLateRequests(t *testing.T) {
	h := newHarness(t)

	h.connectVoice(TEST_GUILD_ID)
	h.play(TEST_GUILD_ID, "https://example.com/a.mp3", 0)

	h.client.migrate(t, TEST_GUILD_ID)
	h.client.expectOp(t, protocol.OpMigrateReady)

	h.client.migrate(t, TEST_GUILD_ID)
	h.client.migrate(t, TEST_GUILD_ID)
	waitForNoMessage(t, h.client, 150*time.Millisecond)

	if got := h.playerCount(); got != 0 {
		t.Fatalf("player count = %d after repeated migrate, want 0", got)
	}
	if h.getPlayer(TEST_GUILD_ID) != nil {
		t.Fatalf("repeated migrate recreated the player")
	}

	// A migration for a guild that never connected must not create one.
	h.client.migrate(t, TEST_GUILD_ID_2)
	waitForNoMessage(t, h.client, 100*time.Millisecond)
	if got := h.playerCount(); got != 0 {
		t.Fatalf("migrate for unknown guild created a player (count=%d)", got)
	}

	// Requests that follow a completed migration find no player.
	if status := h.client.post(t, TEST_GUILD_ID, "stop", nil); status != 204 && status != 404 {
		t.Fatalf("stop after migrate status = %d", status)
	}
	if got := h.playerCount(); got != 0 {
		t.Fatalf("player count after stop-on-migrated = %d, want 0", got)
	}
}

// TestMigratePositionReflectsPausedState checks that paused playback is
// handed over with the frozen position rather than a computed running one.
func TestMigratePositionReflectsPausedState(t *testing.T) {
	h := newHarness(t)

	h.connectVoice(TEST_GUILD_ID)
	h.play(TEST_GUILD_ID, "https://example.com/a.mp3", 0)

	conn := h.voices.forGuild(TEST_GUILD_ID)
	for range 3 {
		if err := conn.pullFrame(); err != nil {
			t.Fatalf("pull frame: %v", err)
		}
	}
	pausedPos := h.sources.last().Position()

	if status := h.client.post(t, TEST_GUILD_ID, "pause", nil); status != 204 {
		t.Fatalf("pause status = %d", status)
	}
	h.client.expectOp(t, protocol.OpPlayerUpdate)

	// While paused, time passing must not change the migrated position.
	time.Sleep(50 * time.Millisecond)

	h.client.migrate(t, TEST_GUILD_ID)
	ready := h.client.waitOp(t, protocol.OpMigrateReady).Data.(protocol.MigrateReadyData)
	if ready.State != protocol.PlayerStatePaused {
		t.Fatalf("migrate state = %q, want paused", ready.State)
	}
	if ready.Position != pausedPos {
		t.Fatalf("migrate position = %d, want frozen %d", ready.Position, pausedPos)
	}
	if got := h.playerCount(); got != 0 {
		t.Fatalf("player count = %d, want 0", got)
	}
}

// TestMigrateAfterStopReportsIdle checks stopping before migrating reports
// idle and still releases the player.
func TestMigrateAfterStopReportsIdle(t *testing.T) {
	h := newHarness(t)

	h.connectVoice(TEST_GUILD_ID)
	h.play(TEST_GUILD_ID, "https://example.com/a.mp3", 0)

	if status := h.client.post(t, TEST_GUILD_ID, "stop", nil); status != 204 {
		t.Fatalf("stop status = %d", status)
	}
	h.client.waitOp(t, protocol.OpTrackEnd)
	h.client.expectOp(t, protocol.OpPlayerUpdate)

	h.client.migrate(t, TEST_GUILD_ID)
	ready := h.client.waitOp(t, protocol.OpMigrateReady).Data.(protocol.MigrateReadyData)
	if ready.State != protocol.PlayerStateIdle {
		t.Fatalf("migrate state = %q, want idle", ready.State)
	}
	if ready.URL != "" {
		t.Fatalf("migrate url = %q, want empty", ready.URL)
	}
	if got := h.playerCount(); got != 0 {
		t.Fatalf("player count = %d, want 0", got)
	}
}

// TestLateTrackEndDoesNotResurrectState covers a superseded playback
// producing an end event after a newer play started: the late event must
// neither reset the new state nor be emitted twice.
func TestLateTrackEndDoesNotResurrectState(t *testing.T) {
	h := newHarness(t)

	h.connectVoice(TEST_GUILD_ID)
	h.play(TEST_GUILD_ID, "https://example.com/old.mp3", 0)

	// Replacing the track emits exactly one end with reason "replaced"
	// immediately before the new trackStart.
	h.client.post(t, TEST_GUILD_ID, "play", protocol.RequestPlay{
		URL:         "https://example.com/new.mp3",
		RequesterID: "requester-1",
	})
	end := h.client.expectOp(t, protocol.OpTrackEnd).Data.(protocol.TrackEndData)
	h.client.expectOp(t, protocol.OpTrackStart)
	if end.Reason != protocol.TrackEndReasonReplaced {
		t.Fatalf("replace reason = %q", end.Reason)
	}
	if got := h.getPlayer(TEST_GUILD_ID).GetState(); got != protocol.PlayerStatePlaying {
		t.Fatalf("state after replace = %q", got)
	}

	// Simulate the superseded source failing late. It is no longer the
	// connection's current source, so the frame must not be delivered and
	// no end may be emitted for it.
	oldSrc := h.sources.byURL("https://example.com/old.mp3")
	oldSrc.setFrameError(errors.New("late failure"))
	if err := h.voices.forGuild(TEST_GUILD_ID).pullFrame(); err != nil {
		t.Fatalf("current source frame failed: %v", err)
	}
	waitForNoMessage(t, h.client, 100*time.Millisecond)

	if got := h.getPlayer(TEST_GUILD_ID).GetState(); got != protocol.PlayerStatePlaying {
		t.Fatalf("state after late end = %q, want playing", got)
	}
	if n := h.client.countOps(protocol.OpTrackEnd); n != 0 {
		t.Fatalf("late end emitted %d extra events", n)
	}
}

// TestStopAfterPlayNoDuplicateEnd covers stop racing with play: the stop
// ends the track once, the final state is idle, and a frame failure that
// arrives afterwards must not produce a second end or an error event.
func TestStopAfterPlayNoDuplicateEnd(t *testing.T) {
	h := newHarness(t)

	h.connectVoice(TEST_GUILD_ID)
	h.play(TEST_GUILD_ID, "https://example.com/a.mp3", 0)

	conn := h.voices.forGuild(TEST_GUILD_ID)
	src := h.sources.last()

	// Stop first, then make the detached source fail. The failure must
	// never reach the client because the stop already claimed the end.
	if status := h.client.post(t, TEST_GUILD_ID, "stop", nil); status != 204 {
		t.Fatalf("stop status = %d", status)
	}
	h.client.waitOp(t, protocol.OpTrackEnd)
	h.client.expectOp(t, protocol.OpPlayerUpdate)

	src.setFrameError(errors.New("failure after stop"))
	if err := conn.pullFrame(); err != nil {
		t.Fatalf("frame after stop: %v", err)
	}
	waitForNoMessage(t, h.client, 100*time.Millisecond)

	if got := h.getPlayer(TEST_GUILD_ID).GetState(); got != protocol.PlayerStateIdle {
		t.Fatalf("state = %q, want idle", got)
	}
	if n := h.client.countOps(protocol.OpTrackEnd); n != 0 {
		t.Fatalf("duplicate track ends after stop = %d", n)
	}
	if n := h.client.countOps(protocol.OpTrackError); n != 0 {
		t.Fatalf("late track error after stop = %d", n)
	}
	if conn.isClosed() {
		t.Fatalf("stop must not close the voice connection")
	}
}

// TestDisconnectRepeatedAndLate guards the count and event stream against
// repeated disconnects and a disconnect arriving after migration.
func TestDisconnectRepeatedAndLate(t *testing.T) {
	h := newHarness(t)

	h.connectVoice(TEST_GUILD_ID)
	h.play(TEST_GUILD_ID, "https://example.com/a.mp3", 0)

	if status := h.client.post(t, TEST_GUILD_ID, "disconnect", nil); status != 204 {
		t.Fatalf("disconnect status = %d", status)
	}
	h.client.expectOp(t, protocol.OpVoiceDisconnect)

	if status := h.client.post(t, TEST_GUILD_ID, "disconnect", nil); status != 204 {
		t.Fatalf("repeated disconnect status = %d", status)
	}
	waitForNoMessage(t, h.client, 100*time.Millisecond)
	if n := h.client.countOps(protocol.OpVoiceDisconnect); n != 0 {
		t.Fatalf("duplicate voice disconnects = %d", n)
	}
	if got := h.playerCount(); got != 0 {
		t.Fatalf("player count = %d, want 0", got)
	}

	// Late disconnect after a completed migration has the same guarantee.
	h.connectVoice(TEST_GUILD_ID)
	h.play(TEST_GUILD_ID, "https://example.com/b.mp3", 0)
	h.client.migrate(t, TEST_GUILD_ID)
	h.client.expectOp(t, protocol.OpMigrateReady)

	if status := h.client.post(t, TEST_GUILD_ID, "disconnect", nil); status != 204 {
		t.Fatalf("late disconnect status = %d", status)
	}
	waitForNoMessage(t, h.client, 100*time.Millisecond)
	if n := h.client.countOps(protocol.OpVoiceDisconnect); n != 0 {
		t.Fatalf("late disconnect emitted %d events", n)
	}
	if got := h.playerCount(); got != 0 {
		t.Fatalf("player count after late disconnect = %d, want 0", got)
	}
}

// TestDrainRejectsNewSessionsButAllowsHandoff covers the drain gate: no new
// voice session may attach, while a migrated player can still be handed
// back to the draining node using the token issued for it.
func TestDrainRejectsNewSessionsButAllowsHandoff(t *testing.T) {
	h := newHarness(t)

	h.connectVoice(TEST_GUILD_ID)
	h.play(TEST_GUILD_ID, "https://example.com/a.mp3", 0)

	h.server.Drain("shutdown", 30_000)
	h.client.expectOp(t, protocol.OpNodeDraining)

	// A brand-new voice session is rejected while draining.
	h.client.voiceUpdate(t, TEST_GUILD_ID_2, "")
	if data := h.client.expectOp(t, protocol.OpVoiceDisconnect).Data.(protocol.VoiceDisconnectData); data.GuildID != TEST_GUILD_ID_2 {
		t.Fatalf("rejected guild = %s", data.GuildID)
	}
	if got := h.playerCount(); got != 1 {
		t.Fatalf("player count = %d, want 1 (new session must not attach)", got)
	}

	// Migrating the attached player yields a token and releases it.
	h.client.migrate(t, TEST_GUILD_ID)
	ready := h.client.waitOp(t, protocol.OpMigrateReady).Data.(protocol.MigrateReadyData)
	if ready.MigrateID == "" {
		t.Fatalf("migrate id missing")
	}
	if got := h.playerCount(); got != 0 {
		t.Fatalf("player count after migrate = %d, want 0", got)
	}

	// The token lets the client hand the player back to this node.
	h.client.voiceUpdate(t, TEST_GUILD_ID, ready.MigrateID)
	h.client.expectOp(t, protocol.OpVoiceConnect)
	if got := h.playerCount(); got != 1 {
		t.Fatalf("player count after handoff = %d, want 1", got)
	}

	// The token is single-use: replaying it is rejected.
	h.client.voiceUpdate(t, TEST_GUILD_ID, ready.MigrateID)
	if data := h.client.expectOp(t, protocol.OpVoiceDisconnect).Data.(protocol.VoiceDisconnectData); data.GuildID != TEST_GUILD_ID {
		t.Fatalf("replayed token guild = %s", data.GuildID)
	}
	if got := h.playerCount(); got != 0 {
		t.Fatalf("player count after token replay = %d, want 0", got)
	}
}

// TestRepeatedRequestsAfterDrainDoNotResurrect checks that a guild whose
// migration is never followed by a handoff leaves no phantom player, and
// that repeated requests cannot push the count below zero or re-emit
// migration events.
func TestRepeatedRequestsAfterDrainDoNotResurrect(t *testing.T) {
	h := newHarness(t)

	h.connectVoice(TEST_GUILD_ID)
	h.play(TEST_GUILD_ID, "https://example.com/a.mp3", 0)

	h.server.Drain("shutdown", 500)
	h.client.expectOp(t, protocol.OpNodeDraining)

	h.client.migrate(t, TEST_GUILD_ID)
	h.client.expectOp(t, protocol.OpMigrateReady)

	if got := h.playerCount(); got != 0 {
		t.Fatalf("player count = %d, want 0", got)
	}

	for range 5 {
		h.client.migrate(t, TEST_GUILD_ID)
		h.client.post(t, TEST_GUILD_ID, "disconnect", nil)
		h.client.post(t, TEST_GUILD_ID, "stop", nil)
	}
	waitForNoMessage(t, h.client, 150*time.Millisecond)

	if got := h.playerCount(); got != 0 {
		t.Fatalf("player count after repeated ops = %d, want 0", got)
	}
	if n := h.client.countOps(protocol.OpMigrateReady); n != 0 {
		t.Fatalf("repeated requests re-emitted %d migrate events", n)
	}
}

// TestMigrateDuringPlayPreparation covers a migration that arrives while
// a play request is still creating its source. The migration must hand over
// the previous committed playback (or idle state) instead of a
// half-written player, and the count must still reach zero.
func TestMigrateDuringPlayPreparation(t *testing.T) {
	h := newHarness(t)

	h.connectVoice(TEST_GUILD_ID)
	h.play(TEST_GUILD_ID, "https://example.com/old.mp3", 0)

	// Block the next source creation on a channel until the migration has
	// been processed.
	entered := make(chan struct{})
	release := make(chan struct{})
	h.sources.onCreate = func(string) {
		close(entered)
		<-release
	}

	playDone := make(chan int, 1)
	go func() {
		playDone <- h.client.post(t, TEST_GUILD_ID, "play", protocol.RequestPlay{
			URL:         "https://example.com/new.mp3",
			RequesterID: "requester-2",
		})
	}()

	<-entered
	// The migration arrives mid-play. It first defers, then retries once
	// the play commits; either way it must report a committed playback and
	// leave no player behind.
	h.client.migrate(t, TEST_GUILD_ID)
	close(release)

	status := <-playDone
	// The play may lose the race and be rejected, but it must never leave
	// a stray player behind.
	if status != 204 && status != 404 {
		t.Fatalf("play status = %d, want 204 or 404", status)
	}

	// The play may have committed by the time the migration is processed;
	// what matters is that the migration reports one coherent committed
	// playback and never the half-prepared one.
	ready := h.client.waitOp(t, protocol.OpMigrateReady).Data.(protocol.MigrateReadyData)
	if ready.URL != "https://example.com/old.mp3" && ready.URL != "https://example.com/new.mp3" {
		t.Fatalf("migrate url = %q, want a committed track", ready.URL)
	}
	if ready.State != protocol.PlayerStatePlaying {
		t.Fatalf("migrate state = %q, want playing", ready.State)
	}
	h.client.drain() // a late trackStart for the losing play is not asserted

	deadline := time.Now().Add(TEST_MESSAGE_WAIT)
	for h.playerCount() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("player count stuck at %d", h.playerCount())
		}
		time.Sleep(time.Millisecond)
	}
}

// TestUnexpectedConnectionLossReleasesPlayer covers Discord dropping the
// voice connection: the player is released exactly once, a single
// connection-loss event is emitted, and no late trackEnd duplicates it.
func TestUnexpectedConnectionLossReleasesPlayer(t *testing.T) {
	h := newHarness(t)

	h.connectVoice(TEST_GUILD_ID)
	h.play(TEST_GUILD_ID, "https://example.com/a.mp3", 0)

	conn := h.voices.forGuild(TEST_GUILD_ID)
	// Simulate the voice connection tearing itself down underneath us.
	conn.removeConn()

	msg := h.client.waitOp(t, protocol.OpVoiceDisconnect)
	if data := msg.Data.(protocol.VoiceDisconnectData); data.Reason != protocol.DisconnectReasonConnectionLost {
		t.Fatalf("disconnect reason = %q", data.Reason)
	}
	if got := h.playerCount(); got != 0 {
		t.Fatalf("player count = %d, want 0", got)
	}

	// A follow-up stop/disconnect must not re-create the player or emit
	// another event.
	h.client.post(t, TEST_GUILD_ID, "disconnect", nil)
	h.client.post(t, TEST_GUILD_ID, "stop", nil)
	waitForNoMessage(t, h.client, 100*time.Millisecond)
	if n := h.client.countOps(protocol.OpVoiceDisconnect); n != 0 {
		t.Fatalf("late ops emitted %d extra disconnects", n)
	}
	if n := h.client.countOps(protocol.OpTrackEnd); n != 0 {
		t.Fatalf("late ops emitted %d track ends", n)
	}
	if got := h.playerCount(); got != 0 {
		t.Fatalf("player count = %d, want 0", got)
	}
}

// --- helpers ---

// collectUntil returns up to n messages, waiting for each.
func collectUntil(t *testing.T, c *testClient, n int) []protocol.Message {
	t.Helper()
	out := make([]protocol.Message, 0, n)
	for range n {
		out = append(out, c.next(t))
	}
	return out
}

// waitForNoMessage asserts that nothing arrives within d.
func waitForNoMessage(t *testing.T, c *testClient, d time.Duration) {
	t.Helper()
	select {
	case msg := <-c.msgs:
		t.Fatalf("unexpected message op=%d data=%+v", msg.Op, msg.Data)
	case <-time.After(d):
	}
}
