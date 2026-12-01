// SPDX-License-Identifier: GPL-3.0-or-later

package release_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	_ "github.com/glebarez/sqlite" // register the pure-Go "sqlite" driver for sample packs
	"github.com/scribe-org/scribe-server/internal/release"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// MARK: Test Fixtures

// langSpec describes one language in a sample release.
type langSpec struct {
	inputCode string // code as supplied to the publisher (may be mixed case)
	canonical string // expected canonical lower-case code
	noun      string // sample noun row
	nouns     int
	verbs     int
	preps     *int
	profanity *int
}

func intPtr(i int) *int { return &i }

// writeSampleSQLitePack creates a real SQLite language pack (with a nouns
// table and one row) under packDir using the given canonical code, and
// returns its path and raw bytes.
func writeSampleSQLitePack(t *testing.T, packDir, canonicalCode, noun string) (string, []byte) {
	t.Helper()

	fileName := release.PackFileNameForCode(canonicalCode)
	path := filepath.Join(packDir, fileName)

	db, err := sql.Open("sqlite", path)
	require.NoError(t, err)
	_, err = db.Exec("CREATE TABLE IF NOT EXISTS nouns (singular TEXT, plural TEXT)")
	require.NoError(t, err)
	_, err = db.Exec("DELETE FROM nouns")
	require.NoError(t, err)
	_, err = db.Exec("INSERT INTO nouns (singular, plural) VALUES (?, ?)", noun, noun+"s")
	require.NoError(t, err)
	require.NoError(t, db.Close())

	content, err := os.ReadFile(path)
	require.NoError(t, err)
	require.NotEmpty(t, content)
	return path, content
}

// buildSampleRelease constructs a complete release with real SQLite packs and
// in-memory data/version/statistics sections for the given language specs.
func buildSampleRelease(t *testing.T, version, packDir string, specs []langSpec) release.Release {
	t.Helper()

	rel := release.Release{Version: version}
	for _, spec := range specs {
		packPath, packBytes := writeSampleSQLitePack(t, packDir, spec.canonical, spec.noun)
		require.NotEmpty(t, packBytes)

		rel.Languages = append(rel.Languages, release.LanguageRelease{
			Code:      spec.inputCode,
			Name:      displayName(spec.canonical),
			DataTypes: []string{"nouns", "verbs"},
			Versions: map[string]string{
				"nouns_last_modified": "2026-11-01 10:00:00",
				"verbs_last_modified": "2026-11-02 10:00:00",
			},
			UpdatedAt: "2026-11-02",
			Data: map[string]release.DataType{
				"nouns": {
					Schema: map[string]string{"singular": "string", "plural": "string"},
					Rows:   []map[string]any{{"singular": spec.noun, "plural": spec.noun + "s"}},
				},
				"verbs": {
					Schema: map[string]string{"infinitive": "string"},
					Rows:   []map[string]any{{"infinitive": "run"}},
				},
			},
			Stats: release.Stats{
				Nouns:        intPtr(spec.nouns),
				Verbs:        intPtr(spec.verbs),
				Prepositions: spec.preps,
				Profanity:    spec.profanity,
			},
			Pack: &release.PackSource{
				Code: spec.inputCode,
				Path: packPath,
			},
		})
	}
	return rel
}

func displayName(code string) string {
	names := map[string]string{
		"en": "English", "fr": "French", "de": "German",
		"es": "Spanish", "it": "Italian", "pt": "Portuguese",
		"ru": "Russian", "sv": "Swedish",
	}
	if name, ok := names[code]; ok {
		return name
	}
	return code
}

// assertDirEmpty asserts that a directory exists and contains no entries.
func assertDirEmpty(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return
	}
	require.NoError(t, err)
	assert.Empty(t, entries, "directory %s should be empty", dir)
}

// generationDirs returns the names of the generation directories.
func generationDirs(t *testing.T, store *release.Store) []string {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(store.Root(), "generations"))
	if os.IsNotExist(err) {
		return nil
	}
	require.NoError(t, err)
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			names = append(names, entry.Name())
		}
	}
	return names
}

// assertSnapshotInternallyConsistent checks the invariants that make a
// snapshot a complete, self-consistent publication.
func assertSnapshotInternallyConsistent(t *testing.T, snap *release.Snapshot) {
	t.Helper()
	require.NotNil(t, snap)

	codes := snap.Codes()
	require.Len(t, codes, len(snap.Languages))
	assert.True(t, sort.StringsAreSorted(codes), "language codes must be sorted: %v", codes)
	assert.Len(t, codes, len(uniqueStrings(codes)))

	packNames := snap.PackNames()
	assert.Len(t, packNames, len(uniqueStrings(packNames)), "pack names must be unique")
	assert.True(t, sort.StringsAreSorted(packNames), "pack names must be sorted: %v", packNames)

	for _, lang := range snap.Languages {
		// Every listed data type has a data section and version map entry.
		for _, dt := range lang.DataTypes {
			_, hasData := lang.Data[dt]
			assert.True(t, hasData, "language %s missing data section %s", lang.Code, dt)
			_, hasVersion := lang.Versions[dt+"_last_modified"]
			assert.True(t, hasVersion, "language %s missing version entry %s", lang.Code, dt)
		}

		// The pack exists, is bound to the same canonical code and its file
		// is present on disk.
		require.NotNil(t, lang.Pack, "language %s must have a pack", lang.Code)
		assert.Equal(t, lang.Code, lang.Pack.Code)
		parsedCode, ok := release.CodeFromPackFileName(lang.Pack.FileName)
		require.True(t, ok)
		assert.Equal(t, lang.Code, parsedCode)

		info, err := os.Stat(lang.Pack.Path())
		require.NoError(t, err, "pack file for %s must exist", lang.Code)
		assert.Equal(t, lang.Pack.Size, info.Size())

		lookup, ok := snap.Language(strings.ToUpper(lang.Code))
		require.True(t, ok)
		assert.Same(t, lang, lookup)

		packLookup, ok := snap.PackByFileName(strings.ToLower(lang.Pack.FileName))
		require.True(t, ok)
		assert.Same(t, lang.Pack, packLookup)
	}
}

func uniqueStrings(in []string) []string {
	seen := make(map[string]bool, len(in))
	out := make([]string, 0, len(in))
	for _, s := range in {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}

// MARK: A1 - Publish Success Converges Every Surface

func TestPublishSuccess_ConvergesSameLanguageSetAndVersion(t *testing.T) {
	t.Parallel()

	store := release.NewStore(t.TempDir())
	packDir := t.TempDir()

	// Mixed-case input codes prove case-insensitive canonicalisation at the
	// publication boundary.
	rel := buildSampleRelease(t, "2026.11.02", packDir, []langSpec{
		{inputCode: "EN", canonical: "en", noun: "book", nouns: 42, verbs: 10, preps: intPtr(3), profanity: intPtr(1)},
		{inputCode: "Fr", canonical: "fr", noun: "maison", nouns: 77, verbs: 21},
	})

	snap, err := store.Publish(context.Background(), rel)
	require.NoError(t, err)
	require.NotNil(t, snap)
	require.Same(t, store.Current(), snap)

	assert.Equal(t, "2026.11.02", snap.Version)
	assert.Equal(t, uint64(1), snap.Sequence)
	assert.Equal(t, []string{"en", "fr"}, snap.Codes())
	assert.Equal(t, []string{"ENLanguageData.sqlite", "FRLanguageData.sqlite"}, snap.PackNames())

	assertSnapshotInternallyConsistent(t, snap)

	// Case-insensitive code correspondence across every lookup surface.
	for _, raw := range []string{"en", "EN", "En", " eN "} {
		lang, ok := snap.Language(raw)
		require.True(t, ok, "code %q should resolve", raw)
		assert.Equal(t, "en", lang.Code)
	}
	if _, ok := snap.Language("de"); ok {
		t.Fatal("de must not be published")
	}
	if _, ok := snap.Language("eng"); ok {
		t.Fatal("three-letter code must not resolve")
	}

	// Case-insensitive pack download lookup returns the same immutable file.
	pack, ok := snap.PackByFileName("enlanguagedata.sqlite")
	require.True(t, ok)
	assert.Equal(t, "ENLanguageData.sqlite", pack.FileName)

	// The materialised pack bytes match the source and are a real SQLite db.
	sourceBytes, err := os.ReadFile(filepath.Join(packDir, "ENLanguageData.sqlite"))
	require.NoError(t, err)
	materialised, err := os.ReadFile(pack.Path())
	require.NoError(t, err)
	assert.Equal(t, sourceBytes, materialised)

	db, err := sql.Open("sqlite", pack.Path())
	require.NoError(t, err)
	defer db.Close()
	var count int
	require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM nouns").Scan(&count))
	assert.Equal(t, 1, count)

	// Disk hygiene: exactly one generation, no staging leftovers.
	assert.Len(t, generationDirs(t, store), 1)
	assertDirEmpty(t, filepath.Join(store.Root(), "staging"))
}

// MARK: A3 - Publish Failure Rolls Back To The Previous Snapshot

func TestPublishFailure_RollbackKeepsPreviousSnapshot(t *testing.T) {
	t.Parallel()

	store := release.NewStore(t.TempDir())
	packDir := t.TempDir()

	v1 := buildSampleRelease(t, "v1", packDir, []langSpec{
		{inputCode: "en", canonical: "en", noun: "book", nouns: 10, verbs: 5},
		{inputCode: "fr", canonical: "fr", noun: "maison", nouns: 20, verbs: 8},
	})
	first, err := store.Publish(context.Background(), v1)
	require.NoError(t, err)
	v1Snap := store.Current()
	require.Same(t, first, v1Snap)

	v2 := buildSampleRelease(t, "v2", packDir, []langSpec{
		{inputCode: "en", canonical: "en", noun: "book", nouns: 11, verbs: 6},
		{inputCode: "fr", canonical: "fr", noun: "maison", nouns: 22, verbs: 9},
		{inputCode: "de", canonical: "de", noun: "haus", nouns: 30, verbs: 12},
	})

	t.Run("invalid release changes nothing", func(t *testing.T) {
		bad := release.Release{Version: "bad", Languages: []release.LanguageRelease{
			{Code: "eng", DataTypes: []string{"nouns"}, Pack: &release.PackSource{Content: []byte("x")}},
		}}
		_, err := store.Publish(context.Background(), bad)
		require.ErrorIs(t, err, release.ErrInvalidRelease)
		assert.Same(t, v1Snap, store.Current())
		assert.Equal(t, []string{"en", "fr"}, store.Current().Codes())
	})

	t.Run("unreadable pack source fails before switch", func(t *testing.T) {
		// A missing source file makes fingerprinting/staging fail; the active
		// snapshot and the disk layout must remain those of v1.
		missingSource := filepath.Join(t.TempDir(), "missing.sqlite")
		bad := release.Release{Version: "v2-bad-source", Languages: []release.LanguageRelease{
			{
				Code:      "en",
				DataTypes: []string{"nouns"},
				Pack:      &release.PackSource{Path: missingSource},
			},
		}}
		_, err := store.Publish(context.Background(), bad)
		require.Error(t, err)
		assert.Same(t, v1Snap, store.Current())
		assert.Equal(t, "v1", store.Current().Version)
		assertDirEmpty(t, filepath.Join(store.Root(), "staging"))
	})

	t.Run("commit hook failure rolls staged generation back", func(t *testing.T) {
		store.Hooks.BeforeCommit = func(*release.Snapshot) error {
			return errors.New("injected commit failure")
		}
		t.Cleanup(func() { store.Hooks.BeforeCommit = nil })

		_, err := store.Publish(context.Background(), v2)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "injected commit failure")

		// The previous complete snapshot is still active and usable.
		current := store.Current()
		require.Same(t, v1Snap, current)
		assert.Equal(t, "v1", current.Version)
		assert.Equal(t, []string{"en", "fr"}, current.Codes())
		_, ok := current.Language("de")
		assert.False(t, ok, "failed release must not expose the new language")
		assert.Equal(t, []string{"ENLanguageData.sqlite", "FRLanguageData.sqlite"}, current.PackNames())

		// No half-published generation or staging directory remains.
		assert.Len(t, generationDirs(t, store), 1)
		assertDirEmpty(t, filepath.Join(store.Root(), "staging"))

		// The old pack bytes are still readable.
		for _, pack := range current.Packs {
			info, statErr := os.Stat(pack.Path())
			require.NoError(t, statErr)
			assert.Greater(t, info.Size(), int64(0))
		}
	})

	t.Run("store remains usable after failure and cleans old generation", func(t *testing.T) {
		snap, err := store.Publish(context.Background(), v2)
		require.NoError(t, err)
		assert.Equal(t, "v2", snap.Version)
		assert.Equal(t, []string{"de", "en", "fr"}, snap.Codes())

		// Only the active generation remains; the v1 generation was cleaned.
		dirs := generationDirs(t, store)
		assert.Len(t, dirs, 1)
		assert.Contains(t, dirs[0], "v2")
		assertDirEmpty(t, filepath.Join(store.Root(), "staging"))
	})
}

// MARK: A7 - Cancellation Restores The Previous Snapshot

func TestPublishCancel_KeepsPreviousSnapshotAndCleansStage(t *testing.T) {
	t.Parallel()

	store := release.NewStore(t.TempDir())
	packDir := t.TempDir()

	v1 := buildSampleRelease(t, "v1", packDir, []langSpec{
		{inputCode: "en", canonical: "en", noun: "book", nouns: 1, verbs: 1},
	})
	v1Snap, err := store.Publish(context.Background(), v1)
	require.NoError(t, err)

	v2 := buildSampleRelease(t, "v2", packDir, []langSpec{
		{inputCode: "en", canonical: "en", noun: "book", nouns: 2, verbs: 2},
		{inputCode: "de", canonical: "de", noun: "haus", nouns: 2, verbs: 2},
	})

	t.Run("cancelled at commit gate", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		store.Hooks.BeforeCommit = func(*release.Snapshot) error {
			cancel() // simulate an operator cancelling the release during switch
			return nil
		}
		t.Cleanup(func() { store.Hooks.BeforeCommit = nil })

		_, err := store.Publish(ctx, v2)
		require.ErrorIs(t, err, context.Canceled)

		assert.Same(t, v1Snap, store.Current())
		assert.Equal(t, "v1", store.Current().Version)
		assert.Equal(t, []string{"en"}, store.Current().Codes())
		assert.Len(t, generationDirs(t, store), 1)
		assertDirEmpty(t, filepath.Join(store.Root(), "staging"))
	})

	t.Run("already-cancelled context", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		_, err := store.Publish(ctx, v2)
		require.ErrorIs(t, err, context.Canceled)
		assert.Same(t, v1Snap, store.Current())
		assertDirEmpty(t, filepath.Join(store.Root(), "staging"))
	})
}

// MARK: A2 - Concurrent Publish And Reads See Only Complete Snapshots

func TestPublishConcurrentReads_AtomicSnapshotSwitch(t *testing.T) {
	t.Parallel()

	store := release.NewStore(t.TempDir())
	packDir := t.TempDir()

	v1 := buildSampleRelease(t, "v1", packDir, []langSpec{
		{inputCode: "en", canonical: "en", noun: "book", nouns: 10, verbs: 5},
		{inputCode: "fr", canonical: "fr", noun: "maison", nouns: 20, verbs: 8},
	})
	v1Snap, err := store.Publish(context.Background(), v1)
	require.NoError(t, err)

	v2 := buildSampleRelease(t, "v2", packDir, []langSpec{
		{inputCode: "en", canonical: "en", noun: "book", nouns: 11, verbs: 6},
		{inputCode: "fr", canonical: "fr", noun: "maison", nouns: 22, verbs: 9},
		{inputCode: "de", canonical: "de", noun: "haus", nouns: 30, verbs: 12},
	})

	commitEntered := make(chan struct{})
	releaseCommit := make(chan struct{})
	store.Hooks.BeforeCommit = func(*release.Snapshot) error {
		close(commitEntered)
		<-releaseCommit // hold the switch while readers observe the old snapshot
		return nil
	}

	var (
		readersWg    sync.WaitGroup
		observedMu   sync.Mutex
		observedVers = map[string]bool{}
		violations   []string
		violationsMu sync.Mutex
		stopReaders  = make(chan struct{})
	)

	recordViolation := func(format string, args ...any) {
		violationsMu.Lock()
		defer violationsMu.Unlock()
		violations = append(violations, fmt.Sprintf(format, args...))
	}

	// Reader pool continuously samples the active snapshot across the switch.
	for i := 0; i < 8; i++ {
		readersWg.Add(1)
		go func(id int) {
			defer readersWg.Done()
			for {
				select {
				case <-stopReaders:
					return
				default:
				}

				// Each sample pins the snapshot with a lease, exactly like an
				// HTTP request serving a pack download; cleanup waits for it.
				func() {
					snap, releaseLease := store.Acquire()
					defer releaseLease()
					if snap == nil {
						recordViolation("reader %d saw nil snapshot", id)
						return
					}

					observedMu.Lock()
					observedVers[snap.Version] = true
					observedMu.Unlock()

					// Every observed snapshot must itself be complete and self-consistent.
					codes := snap.Codes()
					expected := map[string]bool{"en": true, "fr": true}
					if snap.Version == "v2" {
						expected["de"] = true
					}
					if len(codes) != len(expected) {
						recordViolation("reader %d: version %s has codes %v", id, snap.Version, codes)
						return
					}
					for _, code := range codes {
						if !expected[code] {
							recordViolation("reader %d: version %s has unexpected code %s", id, snap.Version, code)
						}
						lang, ok := snap.Language(code)
						if !ok || lang.Pack == nil {
							recordViolation("reader %d: code %s incomplete in %s", id, code, snap.Version)
							continue
						}
						if _, statErr := os.Stat(lang.Pack.Path()); statErr != nil {
							recordViolation("reader %d: pack missing for %s in %s: %v", id, code, snap.Version, statErr)
						}
					}

					// The not-yet-published language must never appear in v1.
					if snap.Version == "v1" && snap.HasLanguage("de") {
						recordViolation("reader %d: v1 snapshot exposed de", id)
					}
				}()
			}
		}(i)
	}

	publishDone := make(chan error, 1)
	go func() {
		_, publishErr := store.Publish(context.Background(), v2)
		publishDone <- publishErr
	}()

	// Wait until the new release is staged and blocked just before the swap.
	select {
	case <-commitEntered:
	case <-time.After(10 * time.Second):
		t.Fatal("publish commit hook was not reached")
	}

	// While the switch is blocked, the active snapshot must remain v1 and
	// fully usable by every reader.
	time.Sleep(100 * time.Millisecond)
	blocked := store.Current()
	require.Same(t, v1Snap, blocked)
	assert.Equal(t, "v1", blocked.Version)
	assert.Equal(t, []string{"en", "fr"}, blocked.Codes())
	assert.False(t, blocked.HasLanguage("de"))

	// Release the switch and wait for publication.
	close(releaseCommit)
	select {
	case err := <-publishDone:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("publish did not finish")
	}

	// Let readers sample the new snapshot before stopping the pool.
	time.Sleep(100 * time.Millisecond)
	close(stopReaders)
	readersWg.Wait()

	violationsMu.Lock()
	defer violationsMu.Unlock()
	assert.Empty(t, violations, "concurrent readers observed inconsistent snapshots: %v", violations)

	observedMu.Lock()
	defer observedMu.Unlock()
	assert.True(t, observedVers["v1"], "readers should have observed the old snapshot during the blocked switch")
	assert.True(t, observedVers["v2"], "readers should have observed the new snapshot after the switch")

	// The final active snapshot is the complete v2 release.
	final := store.Current()
	assert.Equal(t, "v2", final.Version)
	assert.Equal(t, []string{"de", "en", "fr"}, final.Codes())
	assertSnapshotInternallyConsistent(t, final)
	assert.Len(t, generationDirs(t, store), 1)
}

// MARK: A5 - Repeat Publish Is Idempotent And Cleans Up

func TestRepeatPublish_SameVersionProducesNoDuplicatesAndCleans(t *testing.T) {
	t.Parallel()

	store := release.NewStore(t.TempDir())
	packDir := t.TempDir()

	rel := buildSampleRelease(t, "2026.11.01", packDir, []langSpec{
		{inputCode: "en", canonical: "en", noun: "book", nouns: 10, verbs: 5},
		{inputCode: "fr", canonical: "fr", noun: "maison", nouns: 20, verbs: 8},
	})

	first, err := store.Publish(context.Background(), rel)
	require.NoError(t, err)
	firstPtr := store.Current()

	// Republishing the exact same release (same version and artifact bytes)
	// must reuse the snapshot: no new sequence, generation or list entries.
	second, err := store.Publish(context.Background(), rel)
	require.NoError(t, err)
	assert.Same(t, first, second)
	assert.Same(t, firstPtr, store.Current())
	assert.Equal(t, uint64(1), store.Current().Sequence)
	assert.Len(t, generationDirs(t, store), 1)

	names := store.Current().PackNames()
	assert.Equal(t, []string{"ENLanguageData.sqlite", "FRLanguageData.sqlite"}, names)
	assert.Len(t, uniqueStrings(names), len(names))

	// A new version that adds a language commits a fresh snapshot and removes
	// the previous generation and any temporary files.
	relV2 := buildSampleRelease(t, "2026.11.02", packDir, []langSpec{
		{inputCode: "en", canonical: "en", noun: "book", nouns: 10, verbs: 5},
		{inputCode: "fr", canonical: "fr", noun: "maison", nouns: 20, verbs: 8},
		{inputCode: "de", canonical: "de", noun: "haus", nouns: 30, verbs: 12},
	})
	third, err := store.Publish(context.Background(), relV2)
	require.NoError(t, err)
	assert.NotSame(t, firstPtr, third)
	assert.Equal(t, uint64(2), third.Sequence)
	assert.Equal(t, []string{"DELanguageData.sqlite", "ENLanguageData.sqlite", "FRLanguageData.sqlite"}, third.PackNames())

	// Repeating v2 is likewise idempotent.
	fourth, err := store.Publish(context.Background(), relV2)
	require.NoError(t, err)
	assert.Same(t, third, fourth)

	assert.Len(t, generationDirs(t, store), 1)
	assertDirEmpty(t, filepath.Join(store.Root(), "staging"))

	// No temporary publish directories or stray files remain anywhere.
	leftovers, err := filepath.Glob(filepath.Join(store.Root(), "staging", "publish-*"))
	require.NoError(t, err)
	assert.Empty(t, leftovers)
}

// MARK: A4 - Code Normalisation And Unpublished Lookups

func TestCodeNormalisationAndPackNameMapping(t *testing.T) {
	t.Parallel()

	tests := []struct {
		raw    string
		want   string
		wantOK bool
	}{
		{raw: "en", want: "en", wantOK: true},
		{raw: "EN", want: "en", wantOK: true},
		{raw: "En", want: "en", wantOK: true},
		{raw: "  fr ", want: "fr", wantOK: true},
		{raw: "FR", want: "fr", wantOK: true},
		{raw: "ab", want: "ab", wantOK: true},
		{raw: "eng", want: "", wantOK: false},
		{raw: "e", want: "", wantOK: false},
		{raw: "e1", want: "", wantOK: false},
		{raw: "en-US", want: "", wantOK: false},
		{raw: "", want: "", wantOK: false},
		{raw: "english", want: "", wantOK: false},
	}
	for _, tc := range tests {
		got, ok := release.NormalizeCode(tc.raw)
		assert.Equal(t, tc.wantOK, ok, "NormalizeCode(%q) ok", tc.raw)
		assert.Equal(t, tc.want, got, "NormalizeCode(%q) code", tc.raw)
	}

	assert.Equal(t, "ENLanguageData.sqlite", release.PackFileNameForCode("en"))
	assert.Equal(t, "FRLanguageData.sqlite", release.PackFileNameForCode("fr"))

	packTests := []struct {
		name string
		code string
		ok   bool
	}{
		{"ENLanguageData.sqlite", "en", true},
		{"enlanguagedata.sqlite", "en", true},
		{"FrLaNgUaGeDaTa.sqlite", "fr", true},
		{"de.sqlite", "de", true},
		{"/sqlite/ENLanguageData.sqlite", "en", true}, // Base is handled by callers; parser takes base
		{"notes.txt", "", false},
		{"ENLanguageData.json", "", false},
	}
	for _, tc := range packTests {
		got, ok := release.CodeFromPackFileName(filepath.Base(tc.name))
		assert.Equal(t, tc.ok, ok, "CodeFromPackFileName(%q) ok", tc.name)
		if tc.ok {
			assert.Equal(t, tc.code, got, "CodeFromPackFileName(%q)", tc.name)
		}
	}

	assert.True(t, release.MatchPackFileName("ENLANGUAGEDATA.SQLITE", "en"))
	assert.True(t, release.MatchPackFileName("enlanguagedata.sqlite", "en"))
	assert.False(t, release.MatchPackFileName("FRLanguageData.sqlite", "en"))
}

func TestSnapshotUnpublishedLanguageAndPackReturnMiss(t *testing.T) {
	t.Parallel()

	store := release.NewStore(t.TempDir())
	packDir := t.TempDir()
	rel := buildSampleRelease(t, "v1", packDir, []langSpec{
		{inputCode: "en", canonical: "en", noun: "book", nouns: 1, verbs: 1},
	})
	snap, err := store.Publish(context.Background(), rel)
	require.NoError(t, err)

	_, ok := snap.Language("de")
	assert.False(t, ok)
	assert.False(t, snap.HasLanguage("xx"))

	_, ok = snap.PackByFileName("DELanguageData.sqlite")
	assert.False(t, ok)
	_, ok = snap.PackByFileName("missing.sqlite")
	assert.False(t, ok)
}

// MARK: Validation

func TestPublishValidation(t *testing.T) {
	t.Parallel()

	store := release.NewStore(t.TempDir())
	goodPack := &release.PackSource{Content: []byte("not-a-real-sqlite-but-bytes")}

	validLang := func(code string) release.LanguageRelease {
		return release.LanguageRelease{
			Code:      code,
			DataTypes: []string{"nouns"},
			Pack:      goodPack,
		}
	}

	tests := []struct {
		name string
		rel  release.Release
	}{
		{"empty version", release.Release{Version: "  ", Languages: []release.LanguageRelease{validLang("en")}}},
		{"no languages", release.Release{Version: "v1"}},
		{"invalid language code", release.Release{Version: "v1", Languages: []release.LanguageRelease{validLang("eng")}}},
		{"duplicate language codes", release.Release{Version: "v1", Languages: []release.LanguageRelease{validLang("en"), validLang("EN")}}},
		{"no data types", release.Release{Version: "v1", Languages: []release.LanguageRelease{{Code: "en", Pack: goodPack}}}},
		{"missing pack", release.Release{Version: "v1", Languages: []release.LanguageRelease{{Code: "en", DataTypes: []string{"nouns"}}}}},
		{"pack code mismatch", release.Release{Version: "v1", Languages: []release.LanguageRelease{{Code: "en", DataTypes: []string{"nouns"}, Pack: &release.PackSource{Code: "fr", Content: []byte("x")}}}}},
		{"pack without source", release.Release{Version: "v1", Languages: []release.LanguageRelease{{Code: "en", DataTypes: []string{"nouns"}, Pack: &release.PackSource{FileName: "ENLanguageData.sqlite"}}}}},
		{"unsafe pack filename", release.Release{Version: "v1", Languages: []release.LanguageRelease{{Code: "en", DataTypes: []string{"nouns"}, Pack: &release.PackSource{FileName: "../evil.sqlite", Content: []byte("x")}}}}},
		{"non-sqlite pack filename", release.Release{Version: "v1", Languages: []release.LanguageRelease{{Code: "en", DataTypes: []string{"nouns"}, Pack: &release.PackSource{FileName: "ENLanguageData.txt", Content: []byte("x")}}}}},
		{"duplicate pack file names", release.Release{Version: "v1", Languages: []release.LanguageRelease{
			{Code: "en", DataTypes: []string{"nouns"}, Pack: &release.PackSource{FileName: "Same.sqlite", Content: []byte("a")}},
			{Code: "fr", DataTypes: []string{"nouns"}, Pack: &release.PackSource{FileName: "same.SQLITE", Content: []byte("b")}},
		}}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := store.Publish(context.Background(), tc.rel)
			require.Error(t, err)
			assert.ErrorIs(t, err, release.ErrInvalidRelease)
			assert.Nil(t, store.Current(), "no snapshot may be published for an invalid release")
		})
	}
}

// TestDefaultStoreIsLazyAndIsolated checks the process-wide default accessor
// does not touch disk merely by being read.
func TestDefaultStoreAccessors(t *testing.T) {
	store := release.Default()
	require.NotNil(t, store)
	assert.Nil(t, store.Current())
	_, _, ok := store.ActiveVersion()
	assert.False(t, ok)

	custom := release.NewStore(t.TempDir())
	release.SetDefault(custom)
	t.Cleanup(func() { release.SetDefault(release.NewStore(t.TempDir())) })
	assert.Same(t, custom, release.Default())
}

// TestAcquireLeaseAndActiveVersion covers the lease accessor and version
// metadata used by the HTTP read path.
func TestAcquireLeaseAndActiveVersion(t *testing.T) {
	t.Parallel()

	store := release.NewStore(t.TempDir())

	snap, releaseLease := store.Acquire()
	assert.Nil(t, snap)
	require.NotNil(t, releaseLease)
	releaseLease()

	_, _, ok := store.ActiveVersion()
	assert.False(t, ok)

	packDir := t.TempDir()
	rel := buildSampleRelease(t, "lease-v1", packDir, []langSpec{
		{inputCode: "en", canonical: "en", noun: "book", nouns: 1, verbs: 1},
	})
	published, err := store.Publish(context.Background(), rel)
	require.NoError(t, err)

	leased, releaseLease := store.Acquire()
	require.NotNil(t, leased)
	assert.Same(t, published, leased)
	releaseLease()

	version, sequence, ok := store.ActiveVersion()
	assert.True(t, ok)
	assert.Equal(t, "lease-v1", version)
	assert.Equal(t, uint64(1), sequence)
}

// TestConcurrentIdenticalPublishesAreSingleFlights verifies that two
// simultaneous publishes of the same release collapse to one snapshot and one
// generation directory (the under-lock idempotent re-check).
func TestConcurrentIdenticalPublishesAreSingleFlights(t *testing.T) {
	t.Parallel()

	store := release.NewStore(t.TempDir())
	packDir := t.TempDir()
	rel := buildSampleRelease(t, "same-version", packDir, []langSpec{
		{inputCode: "en", canonical: "en", noun: "book", nouns: 1, verbs: 1},
		{inputCode: "fr", canonical: "fr", noun: "maison", nouns: 1, verbs: 1},
	})

	commitEntered := make(chan struct{})
	releaseCommit := make(chan struct{})
	store.Hooks.BeforeCommit = func(*release.Snapshot) error {
		close(commitEntered)
		<-releaseCommit
		return nil
	}

	type publishResult struct {
		snap *release.Snapshot
		err  error
	}
	results := make(chan publishResult, 2)

	go func() {
		snap, err := store.Publish(context.Background(), rel)
		results <- publishResult{snap: snap, err: err}
	}()

	select {
	case <-commitEntered:
	case <-time.After(10 * time.Second):
		t.Fatal("first publish did not reach commit hook")
	}

	// The second identical publish races past the fast-path check and blocks
	// on the publish mutex while the first is gated at the commit hook.
	go func() {
		snap, err := store.Publish(context.Background(), rel)
		results <- publishResult{snap: snap, err: err}
	}()

	time.Sleep(100 * time.Millisecond)
	close(releaseCommit)

	for i := 0; i < 2; i++ {
		select {
		case res := <-results:
			require.NoError(t, res.err)
			require.NotNil(t, res.snap)
		case <-time.After(10 * time.Second):
			t.Fatal("concurrent publish did not finish")
		}
	}

	current := store.Current()
	require.NotNil(t, current)
	assert.Equal(t, uint64(1), current.Sequence, "identical concurrent publishes must commit a single generation")
	assert.Len(t, generationDirs(t, store), 1)
	assert.Equal(t, []string{"en", "fr"}, current.Codes())
}
