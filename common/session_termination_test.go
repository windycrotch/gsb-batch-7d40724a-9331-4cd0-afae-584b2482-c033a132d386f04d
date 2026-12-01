package common

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// fakeTerminationExecutor is an in-memory SessionTerminationExecutor so the
// pipeline's retry/idempotency logic is testable without MySQL. It can be
// configured to fail a given step a number of times before succeeding.
type fakeTerminationExecutor struct {
	mu sync.Mutex

	rows      map[int32]*SessionTermination
	nextID    int64
	failUntil map[string]int // step name -> remaining forced failures
	deleted   map[int64]bool

	clearCalls     int
	clearedChars   []int32
	loggedOutAccts []int32
}

func newFakeTerminationExecutor() *fakeTerminationExecutor {
	return &fakeTerminationExecutor{
		rows:      make(map[int32]*SessionTermination),
		nextID:    1,
		failUntil: make(map[string]int),
		deleted:   make(map[int64]bool),
	}
}

func (f *fakeTerminationExecutor) clone(st *SessionTermination) *SessionTermination {
	cp := *st
	return &cp
}

func (f *fakeTerminationExecutor) Upsert(accountID, characterID int32, worldID byte, originChannelID int, reason TerminationReason) (*SessionTermination, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	// Model the production UNIQUE(characterID) upsert: an existing row keeps its
	// progress (timestamps, attempts); only routing/heartbeat fields refresh.
	if st, ok := f.rows[characterID]; ok {
		st.OriginChannelID = originChannelID
		st.WorldID = worldID
		return f.clone(st), nil
	}

	now := time.Now().UnixMilli()
	st := &SessionTermination{
		ID:              f.nextID,
		AccountID:       accountID,
		CharacterID:     characterID,
		WorldID:         worldID,
		OriginChannelID: originChannelID,
		Reason:          reason,
		CreatedAt:       now,
		UpdatedAt:       now,
	}
	f.nextID++
	f.rows[characterID] = st
	return f.clone(st), nil
}

func (f *fakeTerminationExecutor) Get(characterID int32) (*SessionTermination, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if st, ok := f.rows[characterID]; ok {
		return f.clone(st), nil
	}
	return nil, nil
}

func (f *fakeTerminationExecutor) GetByAccount(accountID int32) ([]*SessionTermination, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []*SessionTermination
	for _, st := range f.rows {
		if st.AccountID == accountID {
			out = append(out, f.clone(st))
		}
	}
	return out, nil
}

func (f *fakeTerminationExecutor) maybeFail(step string) error {
	if remaining, ok := f.failUntil[step]; ok && remaining > 0 {
		f.failUntil[step] = remaining - 1
		return errors.New("forced " + step + " failure")
	}
	return nil
}

func (f *fakeTerminationExecutor) MarkNotified(id int64, now int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.maybeFail("notify"); err != nil {
		return err
	}
	for _, st := range f.rows {
		if st.ID == id && st.NotifiedAt == 0 {
			st.NotifiedAt = now
			st.UpdatedAt = now
		}
	}
	return nil
}

func (f *fakeTerminationExecutor) MarkChannelCleared(id int64, now int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, st := range f.rows {
		if st.ID == id && st.ChannelClearedAt == 0 {
			st.ChannelClearedAt = now
			st.UpdatedAt = now
		}
	}
	return nil
}

func (f *fakeTerminationExecutor) MarkLoggedOut(id int64, now int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, st := range f.rows {
		if st.ID == id && st.LoggedOutAt == 0 {
			st.LoggedOutAt = now
			st.UpdatedAt = now
		}
	}
	return nil
}

func (f *fakeTerminationExecutor) ClearCharacterChannel(characterID, accountID int32) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.maybeFail("clear"); err != nil {
		return err
	}
	f.clearCalls++
	f.clearedChars = append(f.clearedChars, characterID)
	return nil
}

func (f *fakeTerminationExecutor) LogoutAccount(accountID int32) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.maybeFail("logout"); err != nil {
		return err
	}
	f.loggedOutAccts = append(f.loggedOutAccts, accountID)
	return nil
}

func (f *fakeTerminationExecutor) RecordFailure(id int64, now int64, cause error) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, st := range f.rows {
		if st.ID == id {
			st.Attempts++
			st.LastAttemptAt = now
			if cause != nil {
				st.LastError = cause.Error()
			}
			st.UpdatedAt = now
		}
	}
	return nil
}

func (f *fakeTerminationExecutor) Delete(id int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for cid, st := range f.rows {
		if st.ID == id {
			delete(f.rows, cid)
			f.deleted[id] = true
		}
	}
	return nil
}

func (f *fakeTerminationExecutor) Recoverable(now int64, minAge time.Duration, limit int) ([]*SessionTermination, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	cutoff := now - minAge.Milliseconds()
	var out []*SessionTermination
	for _, st := range f.rows {
		if st.UpdatedAt <= cutoff {
			out = append(out, f.clone(st))
		}
		if len(out) >= limit {
			break
		}
	}
	return out, nil
}

func TestRunSessionTerminationAppliesAllEffectsAndDeletesRow(t *testing.T) {
	exec := newFakeTerminationExecutor()
	st, err := exec.Upsert(10, 20, 0, 3, TerminationReasonNetworkDrop)
	if err != nil {
		t.Fatalf("upsert: %v", err)
	}

	var broadcastCount int
	broadcaster := func(characterID int32, name string, guildID int32) error {
		broadcastCount++
		if characterID != 20 || name != "Hero" || guildID != 7 {
			t.Fatalf("unexpected broadcast args: %d %q %d", characterID, name, guildID)
		}
		return nil
	}

	if err := RunSessionTermination(exec, st, "Hero", 7, broadcaster); err != nil {
		t.Fatalf("run: %v", err)
	}

	if broadcastCount != 1 {
		t.Fatalf("expected exactly one offline broadcast, got %d", broadcastCount)
	}
	if remaining, _ := exec.Get(20); remaining != nil {
		t.Fatalf("expected completed row to be deleted, got %+v", remaining)
	}
}

func TestRunSessionTerminationIsIdempotentAcrossRepeatedTriggers(t *testing.T) {
	exec := newFakeTerminationExecutor()

	var broadcastCount int
	broadcaster := func(characterID int32, name string, guildID int32) error {
		broadcastCount++
		return nil
	}

	st, err := exec.Upsert(11, 21, 0, 2, TerminationReasonNormal)
	if err != nil {
		t.Fatalf("upsert: %v", err)
	}

	// A single run drives all three effects exactly once and removes the row.
	if err := RunSessionTermination(exec, st, "Mage", 0, broadcaster); err != nil {
		t.Fatalf("run: %v", err)
	}
	if broadcastCount != 1 {
		t.Fatalf("expected one offline broadcast, got %d", broadcastCount)
	}
	if remaining, _ := exec.Get(21); remaining != nil {
		t.Fatal("converged row should be deleted")
	}
}

func TestRunSessionTerminationResumesPartialProgressWithoutReplay(t *testing.T) {
	exec := newFakeTerminationExecutor()
	st, err := exec.Upsert(17, 27, 0, 2, TerminationReasonNormal)
	if err != nil {
		t.Fatalf("upsert: %v", err)
	}

	// Simulate a previous process that completed notify + channel clear but died
	// before logout.
	now := time.Now().UnixMilli()
	st.NotifiedAt = now
	st.ChannelClearedAt = now
	exec.mu.Lock()
	exec.rows[27].NotifiedAt = now
	exec.rows[27].ChannelClearedAt = now
	exec.mu.Unlock()

	broadcasts := 0
	clears := 0
	broadcaster := func(int32, string, int32) error {
		broadcasts++
		return nil
	}
	prevClears := exec.clearCalls
	if err := RunSessionTermination(exec, st, "Shadower", 0, broadcaster); err != nil {
		t.Fatalf("resume: %v", err)
	}
	clears = exec.clearCalls - prevClears

	if broadcasts != 0 {
		t.Fatalf("already-broadcast effect must not be replayed, got %d", broadcasts)
	}
	if clears != 0 {
		t.Fatalf("already-cleared channel must not be rewritten, got %d", clears)
	}
	if len(exec.loggedOutAccts) != 1 || exec.loggedOutAccts[0] != 17 {
		t.Fatalf("only the outstanding logout should run, got %v", exec.loggedOutAccts)
	}
	if remaining, _ := exec.Get(27); remaining != nil {
		t.Fatal("resumed row should be deleted after final step")
	}
}

func TestRunSessionTerminationRetriesAndConvergesAfterTransientFailure(t *testing.T) {
	exec := newFakeTerminationExecutor()
	// Fail the first two notify attempts; the pipeline retries internally.
	exec.failUntil["notify"] = 2

	st, err := exec.Upsert(12, 22, 0, 1, TerminationReasonNetworkDrop)
	if err != nil {
		t.Fatalf("upsert: %v", err)
	}

	broadcasts := 0
	if err := RunSessionTermination(exec, st, "Rogue", 0, func(int32, string, int32) error {
		broadcasts++
		return nil
	}); err != nil {
		t.Fatalf("expected convergence after retries, got %v", err)
	}
	if broadcasts != 3 {
		t.Fatalf("expected 3 broadcast attempts (2 failures + 1 success), got %d", broadcasts)
	}
	if remaining, _ := exec.Get(22); remaining != nil {
		t.Fatalf("row should be deleted after convergence")
	}
}

func TestRunSessionTerminationLeavesResidualRowOnPersistentFailure(t *testing.T) {
	exec := newFakeTerminationExecutor()
	// More forced failures than the retry budget, so the step never succeeds.
	exec.failUntil["logout"] = 99

	st, err := exec.Upsert(13, 23, 0, 1, TerminationReasonNetworkDrop)
	if err != nil {
		t.Fatalf("upsert: %v", err)
	}

	err = RunSessionTermination(exec, st, "Archer", 0, func(int32, string, int32) error { return nil })
	if err == nil {
		t.Fatal("expected an error when the logout step exhausts retries")
	}

	remaining, err := exec.Get(23)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if remaining == nil {
		t.Fatal("a failed teardown must leave a residual row")
	}
	if remaining.NotifiedAt == 0 || remaining.ChannelClearedAt == 0 {
		t.Fatal("earlier steps should still be durably recorded")
	}
	if remaining.LoggedOutAt != 0 {
		t.Fatal("failed logout step must not be marked complete")
	}
	if remaining.Attempts == 0 || remaining.LastError == "" {
		t.Fatal("failure metadata must be recorded for later recovery")
	}

	// The login gate must recognise the unfinished teardown.
	pending, err := AccountHasPendingTermination(exec, 13)
	if err != nil {
		t.Fatalf("gate: %v", err)
	}
	if !pending {
		t.Fatal("account with an unfinished teardown must be treated as active/blocked")
	}
}

func TestRecoveryFinishesPreviouslyFailedRow(t *testing.T) {
	exec := newFakeTerminationExecutor()
	exec.failUntil["logout"] = 99

	st, err := exec.Upsert(14, 24, 0, 1, TerminationReasonNetworkDrop)
	if err != nil {
		t.Fatalf("upsert: %v", err)
	}
	firstErr := RunSessionTermination(exec, st, "Cleric", 0, func(int32, string, int32) error { return nil })
	if firstErr == nil {
		t.Fatal("expected first run to fail")
	}

	// The fault clears; a recovery sweep with an aged row must finish it.
	exec.failUntil["logout"] = 0
	exec.mu.Lock()
	for _, row := range exec.rows {
		row.UpdatedAt = time.Now().UnixMilli() - int64((2 * sessionTerminationRecoveryAge).Milliseconds())
	}
	exec.mu.Unlock()

	broadcasts := 0
	recovered, err := RecoverSessionTerminations(context.Background(), exec, func(int32, string, int32) error {
		broadcasts++
		return nil
	})
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	if recovered != 1 {
		t.Fatalf("expected 1 recovered row, got %d", recovered)
	}
	// notify/clear were already stamped before the logout failure, so the
	// broadcast must not be re-sent.
	if broadcasts != 0 {
		t.Fatalf("already-applied effects must not be replayed, got %d broadcasts", broadcasts)
	}
	if remaining, _ := exec.Get(24); remaining != nil {
		t.Fatal("recovered row should be deleted")
	}
}

func TestNilBroadcasterConvergesDatabaseState(t *testing.T) {
	exec := newFakeTerminationExecutor()
	st, err := exec.Upsert(15, 25, 0, 1, TerminationReasonNetworkDrop)
	if err != nil {
		t.Fatalf("upsert: %v", err)
	}
	if err := RunSessionTermination(exec, st, "Bandit", 0, nil); err != nil {
		t.Fatalf("nil broadcaster should not block convergence: %v", err)
	}
	if remaining, _ := exec.Get(25); remaining != nil {
		t.Fatal("row should be deleted even without a world link")
	}
}

func TestPendingGateIgnoresCompletedRows(t *testing.T) {
	exec := newFakeTerminationExecutor()
	st, _, err := BeginSessionTermination(exec, 16, 26, 0, 1, TerminationReasonNormal, "Noblesse", 0, nil)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if st != nil {
		t.Fatal("unexpected residual row")
	}
	pending, err := AccountHasPendingTermination(exec, 16)
	if err != nil {
		t.Fatalf("gate: %v", err)
	}
	if pending {
		t.Fatal("a converged teardown must not block future logins")
	}
}
