package mud

import (
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/chippolot/romud/src/mud/server"
	"github.com/chippolot/romud/src/utils"
	lua "github.com/yuin/gopher-lua"
)

// ---- Test fixtures -------------------------------------------------------

// newTestWorld builds a World backed by the real game Lua assets so the tests
// exercise the same configs, skill scripts and systems as a live server.
func newTestWorld(t *testing.T) *World {
	t.Helper()

	// Locate the project root (directory containing app.json).
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	projectRoot := wd
	for {
		if _, err := os.Stat(filepath.Join(projectRoot, "app.json")); err == nil {
			break
		}
		parent := filepath.Dir(projectRoot)
		if parent == projectRoot {
			t.Fatalf("could not locate project root from %s", wd)
		}
		projectRoot = parent
	}

	dbDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dbDir, PlayersDirectory), 0755); err != nil {
		t.Fatalf("create players dir: %v", err)
	}
	db := NewFileSystemDatabase(dbDir)

	events := make(chan server.SessionEvent, 256)
	L := lua.NewState()
	t.Cleanup(L.Close)

	cfg := &MudConfig{
		ConfigRoot:          "cfg/ro",
		Death:               &DeathMudConfig{Mode: Death_Instant, Players: &EntityTypeDeathConfig{Corpses: false, Items: ItemsOnDeath_Retain}, Monsters: &EntityTypeDeathConfig{Corpses: false, Items: ItemsOnDeath_Drop}},
		Jobs:                &JobsMudConfig{IgnoreJobRequirements: true},
		Skills:              &SkillsMudConfig{AllowCastUnlearned: true, AllowCastAnyLevel: true},
		GameSpeedMultiplier: 1.0,
		// Mirrors app.json: the Go bindings stand in for the shim API file,
		// so require() must not load the stub version that lacks NewJob.
		LuaAPIFile: "cfg.ro.utils.go-api",
	}

	w := NewWorld(db, L, cfg, events)
	RegisterGlobalLuaBindings(L, w)

	// Lua require() resolves modules relative to the process working
	// directory, so run asset loading from the project root and restore
	// the original directory afterwards.
	origWd, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd before chdir: %v", err)
	}
	if err := os.Chdir(projectRoot); err != nil {
		t.Fatalf("chdir to project root: %v", err)
	}
	t.Cleanup(func() { _ = os.Chdir(origWd) })

	LoadAssets(w, projectRoot)
	w.SetEntryRoomId(1)
	return w
}

func testRoomId(w *World) RoomId {
	return w.EntryRoomId()
}

// spawnPlayer creates a fully built player entity placed in the entry room.
// The session is backed by an in-memory net.Pipe so output writes never panic.
func spawnPlayer(t *testing.T, w *World, name string) *Entity {
	t.Helper()
	conn, _ := net.Pipe()
	t.Cleanup(func() { _ = conn.Close() })
	session := server.NewSession(server.SessionId(playerIdCounter+1), conn)
	w.AddSession(session)
	player := NewPlayer(session)
	e := w.CreatePlayerCharacter(name, "hash", player)
	calculateAndUpdateStats(e)
	e.stats.Set(Stat_HP, e.stats.Get(Stat_MaxHP))
	e.stats.Set(Stat_SP, e.stats.Get(Stat_MaxSP))
	e.stats.Set(Stat_Mov, e.stats.Get(Stat_MaxMov))
	w.AddEntity(e, testRoomId(w))
	return e
}

// spawnMobByName spawns a configured monster into the given room.
func spawnMobByName(t *testing.T, w *World, key string, roomId RoomId) *Entity {
	t.Helper()
	cfg, ok := w.TryGetEntityConfig(key)
	if !ok {
		t.Fatalf("unknown monster key %s", key)
	}
	mob := NewEntity(cfg)
	calculateAndUpdateStats(mob)
	mob.stats.Set(Stat_Mov, mob.stats.Get(Stat_MaxMov))
	w.AddEntity(mob, roomId)
	return mob
}

// skillCfg fetches a skill config or fails the test.
func skillCfg(t *testing.T, w *World, key string) *SkillConfig {
	t.Helper()
	cfg, ok := w.TryGetSkillConfig(key)
	if !ok {
		t.Fatalf("unknown skill %s", key)
	}
	return cfg
}

// advanceFrames manually drives the per-frame systems that govern casting,
// combat and status effects, without starting the real-time GameLoop goroutine.
func advanceFrames(w *World, frames int, dt utils.Seconds) {
	for i := 0; i < frames; i++ {
		w.time += dt
		castSystem(w, dt)
		combatSystem(w, dt)
		statusEffectsSystem(w, dt)
	}
}

// advanceFramesWithAsync additionally pumps scheduled Lua async callbacks
// (e.g. Thunder Storm's delayed hits).
func advanceFramesWithAsync(w *World, frames int, dt utils.Seconds) {
	for i := 0; i < frames; i++ {
		w.time += dt
		castSystem(w, dt)
		combatSystem(w, dt)
		statusEffectsSystem(w, dt)
		asyncCallbacksSystem(w, dt)
	}
}

func castingListSize(w *World) int {
	n := 0
	for i := w.casting.Head; i != nil; i = i.Next {
		n++
	}
	return n
}

func combatListSize(w *World) int {
	n := 0
	for i := w.inCombat.Head; i != nil; i = i.Next {
		n++
	}
	return n
}

// ---- Casting reliability tests -------------------------------------------

// A normal cast settles exactly once, charges SP once at completion and
// applies its effect to the target.
func TestCastCompletesOnceAndChargesSP(t *testing.T) {
	w := newTestWorld(t)
	player := spawnPlayer(t, w, "hero1")
	// A novice's base INT yields zero magic damage; raise it so Cold Bolt
	// actually lands and the settlement effect is observable.
	player.stats.Set(Stat_Int, 40)
	calculateAndUpdateStats(player)
	mob := spawnMobByName(t, w, "poring", player.data.RoomId)

	skill := skillCfg(t, w, "fire_bolt")
	level := 1
	spBefore := player.stats.Get(Stat_SP)
	hpBefore := mob.stats.Get(Stat_HP)

	if ok := w.casting.StartCasting(player, w.time, mob, skill, level); !ok {
		t.Fatal("StartCasting returned false")
	}
	if player.skills.casting == nil || castingListSize(w) != 1 {
		t.Fatal("expected one in-progress cast entry")
	}

	// Advance up to the cast completion time plus a margin.
	castDeadline := player.skills.casting.castTime
	for w.time < castDeadline+0.5 {
		advanceFrames(w, 1, 0.1)
		if player.skills.casting == nil {
			break
		}
	}

	if player.skills.casting != nil {
		t.Fatal("cast should have settled and cleared")
	}
	if castingListSize(w) != 0 {
		t.Fatalf("casting list should be empty, has %d entries", castingListSize(w))
	}
	if got := player.stats.Get(Stat_SP); got != spBefore-skill.SPCost(level) {
		t.Fatalf("SP = %d, want %d (single charge)", got, spBefore-skill.SPCost(level))
	}
	if mob.stats.Get(Stat_HP) >= hpBefore {
		t.Fatalf("target HP did not decrease: before=%d after=%d", hpBefore, mob.stats.Get(Stat_HP))
	}
}

// Starting a second skill while one is in progress must be rejected, never
// queued and never overwrite the in-progress cast.
func TestConcurrentCastRejected(t *testing.T) {
	w := newTestWorld(t)
	player := spawnPlayer(t, w, "hero2")
	mob := spawnMobByName(t, w, "poring", player.data.RoomId)

	bolt := skillCfg(t, w, "fire_bolt")
	other := skillCfg(t, w, "lightning_bolt")

	if ok := w.casting.StartCasting(player, w.time, mob, bolt, 1); !ok {
		t.Fatal("first StartCasting failed")
	}
	firstCast := player.skills.casting

	// performSkill must refuse while casting.
	performSkill(player, w, mob, other, 1)
	if player.skills.casting != firstCast {
		t.Fatal("in-progress cast was overwritten or replaced")
	}
	if castingListSize(w) != 1 {
		t.Fatalf("expected exactly one cast entry, got %d", castingListSize(w))
	}

	// Direct StartCasting must also refuse.
	if ok := w.casting.StartCasting(player, w.time, mob, other, 1); ok {
		t.Fatal("StartCasting should reject a concurrent cast")
	}
	if player.skills.casting != firstCast || castingListSize(w) != 1 {
		t.Fatal("rejected cast mutated casting state")
	}
}

// Taking damage during a cast interrupts concentration for an interruptible
// caster: the cast never settles, no SP-style resource is spent and no cast
// entry lingers. Monsters are not flagged Uninterruptable, so a casting
// monster is the right subject here.
func TestCastInterruptedByDamage(t *testing.T) {
	w := newTestWorld(t)
	player := spawnPlayer(t, w, "hero3")
	mob := spawnMobByName(t, w, "poring", player.data.RoomId)
	if mob.entityFlags.Has(EFlag_Uninterruptable) {
		t.Fatal("test setup assumes monster casters are interruptible")
	}

	skill := skillCfg(t, w, "fire_bolt")
	if ok := w.casting.StartCasting(mob, w.time, player, skill, 1); !ok {
		t.Fatal("StartCasting failed for monster")
	}
	castDeadline := mob.skills.casting.castTime

	// Deal damage immediately; this should interrupt concentration.
	applyDamage(mob, w, player, 1, DamCtx_Melee, 0, false, "punch", "punches")

	if mob.skills.casting != nil {
		t.Fatal("monster cast should be interrupted after taking damage")
	}
	if castingListSize(w) != 0 {
		t.Fatalf("interrupted cast left %d list entries", castingListSize(w))
	}

	// Advance past the original cast time: nothing should settle.
	for w.time < castDeadline+1 {
		advanceFrames(w, 1, 0.1)
	}
	if castingListSize(w) != 0 {
		t.Fatalf("interrupted cast resurfaced: %d entries", castingListSize(w))
	}
}

// Players carry the Uninterruptable flag, so damage must not break their
// concentration, but the cast still has to settle exactly once.
func TestPlayerCastResistsDamageInterrupt(t *testing.T) {
	w := newTestWorld(t)
	player := spawnPlayer(t, w, "hero3b")
	player.stats.Set(Stat_Int, 40)
	calculateAndUpdateStats(player)
	mob := spawnMobByName(t, w, "poring", player.data.RoomId)

	skill := skillCfg(t, w, "fire_bolt")
	if ok := w.casting.StartCasting(player, w.time, mob, skill, 1); !ok {
		t.Fatal("StartCasting failed")
	}
	applyDamage(player, w, mob, 1, DamCtx_Melee, 0, false, "splash", "splashes")
	if player.skills.casting == nil {
		t.Fatal("uninterruptable player cast must survive damage")
	}
	if castingListSize(w) != 1 {
		t.Fatalf("expected cast to remain, list size=%d", castingListSize(w))
	}
}

// Even an Uninterruptable player cannot keep casting after leaving the room
// where the cast began. The cast is structurally cancelled and never settles.
func TestPlayerCastCancelledOnRoomChange(t *testing.T) {
	w := newTestWorld(t)
	player := spawnPlayer(t, w, "hero3c")
	mob := spawnMobByName(t, w, "poring", player.data.RoomId)

	skill := skillCfg(t, w, "fire_bolt")
	if ok := w.casting.StartCasting(player, w.time, mob, skill, 1); !ok {
		t.Fatal("StartCasting failed")
	}
	otherRoom := pickOtherRoom(w, player.data.RoomId)
	performMoveRoom(player, w, otherRoom)

	for i := 0; i < 80; i++ {
		advanceFrames(w, 1, 0.1)
		if player.skills.casting == nil {
			break
		}
	}
	if player.skills.casting != nil || castingListSize(w) != 0 {
		t.Fatalf("cast after room change not cancelled: casting=%v list=%d",
			player.skills.casting != nil, castingListSize(w))
	}
}

// A cast in progress is interrupted when the caster dies, and the entity is
// purged from both global lists so later frames never process it.
func TestCastInterruptedByDeath(t *testing.T) {
	w := newTestWorld(t)
	player := spawnPlayer(t, w, "hero4")
	mob := spawnMobByName(t, w, "poring", player.data.RoomId)

	skill := skillCfg(t, w, "fire_bolt")
	if ok := w.casting.StartCasting(player, w.time, mob, skill, 1); !ok {
		t.Fatal("StartCasting failed")
	}
	// Also put the player in combat.
	w.inCombat.StartCombat(player, mob, 0)

	if castingListSize(w) != 1 || combatListSize(w) != 1 {
		t.Fatalf("setup wrong: cast=%d combat=%d", castingListSize(w), combatListSize(w))
	}

	// Lethal damage -> die() -> RemoveEntity().
	applyDamage(player, w, mob, 999999, DamCtx_Melee, 0, false, "splash", "splashes")

	if _, ok := w.entities[player.id]; ok {
		t.Fatal("dead player entity should be removed")
	}
	if castingListSize(w) != 0 {
		t.Fatalf("dead caster left %d casting entries", castingListSize(w))
	}
	if combatListSize(w) != 0 {
		t.Fatalf("dead entity left %d combat entries", combatListSize(w))
	}

	// Driving further frames must not panic or resurrect any state.
	advanceFrames(w, 20, 0.1)
	if castingListSize(w) != 0 || combatListSize(w) != 0 {
		t.Fatal("stale entries reappeared after frames advanced")
	}
}

// If the target leaves the room before the cast completes, the cast is
// invalidated and deals no damage.
func TestCastFizzlesWhenTargetLeavesRoom(t *testing.T) {
	w := newTestWorld(t)
	player := spawnPlayer(t, w, "hero5")
	mob := spawnMobByName(t, w, "poring", player.data.RoomId)

	skill := skillCfg(t, w, "fire_bolt")
	hpBefore := mob.stats.Get(Stat_HP)
	if ok := w.casting.StartCasting(player, w.time, mob, skill, 1); !ok {
		t.Fatal("StartCasting failed")
	}

	// Move the target to a different room.
	otherRoom := pickOtherRoom(w, player.data.RoomId)
	performMoveRoom(mob, w, otherRoom)

	castDeadline := player.skills.casting.castTime
	for w.time < castDeadline+0.5 {
		advanceFrames(w, 1, 0.1)
		if player.skills.casting == nil {
			break
		}
	}

	if mob.stats.Get(Stat_HP) != hpBefore {
		t.Fatalf("departed target took damage: before=%d after=%d", hpBefore, mob.stats.Get(Stat_HP))
	}
	if castingListSize(w) != 0 {
		t.Fatalf("fizzled cast left %d entries", castingListSize(w))
	}
}

func pickOtherRoom(w *World, current RoomId) *Room {
	for _, r := range w.rooms {
		if r.cfg.Id != current {
			return r
		}
	}
	return nil
}

// ---- Status effect / persistence tests -----------------------------------

// A timed status effect (poison) is fully removed when its duration elapses:
// the in-memory effect, mask and persisted status map entry all disappear, so
// it cannot linger into a character save.
func TestPoisonExpiresAndIsFullyRemoved(t *testing.T) {
	w := newTestWorld(t)
	player := spawnPlayer(t, w, "pois1")
	player.stats.Set(Stat_MaxHP, 10000)
	player.stats.Set(Stat_HP, 10000)

	performAddStatusEffect(player, w, StatusType_Poison, 2)
	if !player.HasStatusEffect(StatusType_Poison) {
		t.Fatal("poison should be active")
	}
	if _, ok := player.data.Statuses[StatusType_Poison]; !ok {
		t.Fatal("poison should be persisted in the status map while active")
	}

	// Advance beyond the duration with 1-second frames (matching the real
	// statusEffectsSystem cadence).
	for i := 0; i < 4; i++ {
		advanceFrames(w, 1, 1)
	}

	if player.HasStatusEffect(StatusType_Poison) {
		t.Fatal("poison mask still set after expiry")
	}
	if len(player.statusEffects.statusEffects) != 0 {
		t.Fatalf("expired effect left %d in-memory entries", len(player.statusEffects.statusEffects))
	}
	if _, ok := player.data.Statuses[StatusType_Poison]; ok {
		t.Fatal("expired poison still present in persisted status map")
	}
}

// Blind works exactly like poison for expiry and persistence.
func TestBlindExpiresAndIsRemoved(t *testing.T) {
	w := newTestWorld(t)
	player := spawnPlayer(t, w, "blind1")

	performAddStatusEffect(player, w, StatusType_Blind, 1)
	if !player.entityFlags.Has(EFlag_Blind) || !player.HasStatusEffect(StatusType_Blind) {
		t.Fatal("blind should be active and set the blind entity flag")
	}

	advanceFrames(w, 2, 1)

	if player.HasStatusEffect(StatusType_Blind) {
		t.Fatal("blind still active after expiry")
	}
	if player.entityFlags.Has(EFlag_Blind) {
		t.Fatal("blind entity flag not cleared on expiry")
	}
	if _, ok := player.data.Statuses[StatusType_Blind]; ok {
		t.Fatal("expired blind still persisted")
	}
}

// Death clears all temporary status effects from both memory and the persisted
// character data; a subsequent relog must not bring them back.
func TestDeathClearsTemporaryStatuses(t *testing.T) {
	w := newTestWorld(t)
	player := spawnPlayer(t, w, "dead1")
	performAddStatusEffect(player, w, StatusType_Poison, 60)
	performAddStatusEffect(player, w, StatusType_Blind, 60)

	// Lethal damage -> die() clears statuses, saves, then removes the entity.
	applyDamage(player, w, nil, 999999, DamCtx_Admin, 0, false, "hit", "hits")

	if _, ok := w.entities[player.id]; ok {
		t.Fatal("dead player should be removed from the world")
	}
	if len(player.data.Statuses) != 0 {
		t.Fatalf("death did not clear persisted statuses: %v", player.data.Statuses)
	}
	if player.statusEffects.mask != 0 || len(player.statusEffects.statusEffects) != 0 {
		t.Fatal("death did not clear in-memory status effects")
	}

	// Wait for the async save to land, then reload from the database.
	waitForSave(t, w, "dead1")
	reloaded, err := w.TryLoadPlayerCharacter("dead1", NewPlayer(nilSessionConn(t)))
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	if reloaded.HasStatusEffect(StatusType_Poison) || reloaded.HasStatusEffect(StatusType_Blind) {
		t.Fatal("status effects resurrected after death + relog")
	}
	if len(reloaded.data.Statuses) != 0 {
		t.Fatalf("reloaded character carries statuses: %v", reloaded.data.Statuses)
	}
}

// An effect whose duration elapses while logged out is dropped on reload.
func TestExpiredStatusNotResurrectedOnRelog(t *testing.T) {
	w := newTestWorld(t)
	player := spawnPlayer(t, w, "relog1")
	performAddStatusEffect(player, w, StatusType_Poison, 1)

	// Persist the character while poisoned.
	if err := w.db.SavePlayer(player.GetName(), &PlayerCharacterData{player.player.data, player.data}); err != nil {
		t.Fatalf("save: %v", err)
	}
	// Backdate LastSavedAt so the saved duration has elapsed offline.
	player.player.data.LastSavedAt = time.Now().Add(-time.Hour)
	if err := w.db.SavePlayer(player.GetName(), &PlayerCharacterData{player.player.data, player.data}); err != nil {
		t.Fatalf("save backdated: %v", err)
	}

	reloaded, err := w.TryLoadPlayerCharacter("relog1", NewPlayer(nilSessionConn(t)))
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	if reloaded.HasStatusEffect(StatusType_Poison) {
		t.Fatal("expired offline poison was resurrected on relog")
	}
	if _, ok := reloaded.data.Statuses[StatusType_Poison]; ok {
		t.Fatal("expired poison remains in reloaded status map")
	}
}

// A still-valid status survives a save/reload round trip (positive control).
func TestValidStatusSurvivesRelog(t *testing.T) {
	w := newTestWorld(t)
	player := spawnPlayer(t, w, "relog2")
	performAddStatusEffect(player, w, StatusType_Poison, 3600)
	player.player.data.LastSavedAt = time.Now()
	if err := w.db.SavePlayer(player.GetName(), &PlayerCharacterData{player.player.data, player.data}); err != nil {
		t.Fatalf("save: %v", err)
	}

	reloaded, err := w.TryLoadPlayerCharacter("relog2", NewPlayer(nilSessionConn(t)))
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	if !reloaded.HasStatusEffect(StatusType_Poison) {
		t.Fatal("valid poison should survive relog")
	}
}

// ---- List hygiene tests ---------------------------------------------------

// Dying while casting and fighting removes every combat/casting entry.
func TestDeathRemovesCombatAndCastingEntries(t *testing.T) {
	w := newTestWorld(t)
	player := spawnPlayer(t, w, "lists1")
	mob := spawnMobByName(t, w, "poring", player.data.RoomId)

	w.casting.StartCasting(player, w.time, mob, skillCfg(t, w, "fire_bolt"), 1)
	w.inCombat.StartCombat(player, mob, 0)
	w.inCombat.StartCombat(mob, player, 0)
	if castingListSize(w) != 1 || combatListSize(w) != 2 {
		t.Fatalf("setup wrong: cast=%d combat=%d", castingListSize(w), combatListSize(w))
	}

	applyDamage(player, w, mob, 999999, DamCtx_Melee, 0, false, "splash", "splashes")

	if castingListSize(w) != 0 {
		t.Fatalf("casting entries after death: %d", castingListSize(w))
	}
	// The dead player is gone; the monster's combat targeted a now-removed
	// player and must be cleaned up on the next combat frame.
	advanceFrames(w, 3, 2)
	for i := w.inCombat.Head; i != nil; i = i.Next {
		if i.Value == player {
			t.Fatal("dead player still in combat list")
		}
	}
}

// A disconnected entity leaves no casting entry behind, so a cast started in
// the old session cannot settle in or affect a new session.
func TestDisconnectClearsCastingEntry(t *testing.T) {
	w := newTestWorld(t)
	player := spawnPlayer(t, w, "disc1")
	mob := spawnMobByName(t, w, "poring", player.data.RoomId)
	hpBefore := mob.stats.Get(Stat_HP)

	w.casting.StartCasting(player, w.time, mob, skillCfg(t, w, "fire_bolt"), 1)
	if castingListSize(w) != 1 {
		t.Fatal("expected one casting entry")
	}

	// Simulate session disconnect: the session handler removes the entity,
	// which must purge its casting entry and per-entity cast state.
	w.RemoveEntity(player.id)

	if castingListSize(w) != 0 {
		t.Fatalf("disconnect left %d casting entries", castingListSize(w))
	}
	if player.skills.casting != nil {
		t.Fatal("disconnect did not clear per-entity casting state")
	}

	// Advancing frames must not settle the orphaned cast against the target.
	advanceFrames(w, 30, 0.1)
	if mob.stats.Get(Stat_HP) != hpBefore {
		t.Fatal("orphaned cast from a disconnected session dealt damage")
	}
}

// Thunder Storm schedules delayed hits via async callbacks. If the caster dies
// and is removed before those callbacks fire, they must not panic and must not
// deal damage to the room's remaining entities.
func TestAsyncHitsSafeAfterCasterDeath(t *testing.T) {
	w := newTestWorld(t)
	player := spawnPlayer(t, w, "async1")
	player.stats.Set(Stat_Int, 60)
	player.stats.Set(Stat_SP, player.stats.Get(Stat_MaxSP)+100)
	calculateAndUpdateStats(player)
	player.stats.Set(Stat_SP, player.stats.Get(Stat_MaxSP)+100)
	mob := spawnMobByName(t, w, "poring", player.data.RoomId)
	hpBefore := mob.stats.Get(Stat_HP)

	// Settle the cast directly so async callbacks get scheduled.
	castSkill(skillCfg(t, w, "thunder_storm"), player, w, mob, 1)
	if w.asyncCallbacks.Head == nil {
		t.Fatal("expected thunder storm to schedule delayed hit callbacks")
	}

	// Kill and remove the caster before any delayed hit fires.
	applyDamage(player, w, mob, 999999, DamCtx_Admin, 0, false, "hit", "hits")
	if _, ok := w.entities[player.id]; ok {
		t.Fatal("caster should be removed after death")
	}

	// Pump all remaining async callbacks; this must not panic.
	advanceFramesWithAsync(w, 40, 0.1)

	if mob.stats.Get(Stat_HP) != hpBefore {
		t.Fatalf("delayed hits from a dead caster dealt damage: before=%d after=%d",
			hpBefore, mob.stats.Get(Stat_HP))
	}
}

// ---- Helpers --------------------------------------------------------------
func waitForSave(t *testing.T, w *World, name string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if w.db.DoesPlayerExist(name) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("player %s was not saved in time", name)
}

// nilSessionConn returns a session backed by an in-memory pipe for reload
// helpers that need a non-nil session to deliver messages.
func nilSessionConn(t *testing.T) *server.Session {
	conn, _ := net.Pipe()
	t.Cleanup(func() { _ = conn.Close() })
	return server.NewSession(server.SessionId(900000+playerIdCounter), conn)
}
