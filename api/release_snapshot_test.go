// SPDX-License-Identifier: GPL-3.0-or-later

package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	_ "github.com/glebarez/sqlite" // register the pure-Go "sqlite" driver for sample packs
	"github.com/scribe-org/scribe-server/api/handlers"
	"github.com/scribe-org/scribe-server/internal/release"
	"github.com/scribe-org/scribe-server/models"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// MARK: HTTP Snapshot Test Fixtures

// httpLangSpec describes a language in an HTTP-level sample release.
type httpLangSpec struct {
	inputCode string // code as published (mixed case is used to prove normalisation)
	canonical string
	noun      string
	nouns     int
	verbs     int
}

// writeHTTPSamplePack creates a real SQLite pack file for a language.
func writeHTTPSamplePack(t *testing.T, packDir, canonicalCode, noun string) string {
	t.Helper()

	path := filepath.Join(packDir, release.PackFileNameForCode(canonicalCode))
	db, err := sql.Open("sqlite", path)
	require.NoError(t, err)
	_, err = db.Exec("CREATE TABLE IF NOT EXISTS nouns (singular TEXT)")
	require.NoError(t, err)
	_, err = db.Exec("DELETE FROM nouns")
	require.NoError(t, err)
	_, err = db.Exec("INSERT INTO nouns (singular) VALUES (?)", noun)
	require.NoError(t, err)
	require.NoError(t, db.Close())
	return path
}

// buildHTTPRelease builds a complete release with real SQLite packs. The
// supplied specs define the language set; data types are intentionally passed
// in unsorted order to prove canonical ordering.
func buildHTTPRelease(t *testing.T, version, packDir string, specs []httpLangSpec) release.Release {
	t.Helper()

	rel := release.Release{Version: version}
	for _, spec := range specs {
		packPath := writeHTTPSamplePack(t, packDir, spec.canonical, spec.noun)
		nouns, verbs := spec.nouns, spec.verbs
		rel.Languages = append(rel.Languages, release.LanguageRelease{
			Code:      spec.inputCode,
			Name:      map[string]string{"en": "English", "fr": "French", "de": "German"}[spec.canonical],
			DataTypes: []string{"verbs", "nouns"}, // unsorted on purpose
			Versions: map[string]string{
				"nouns_last_modified": "2026-11-02 10:00:00",
				"verbs_last_modified": "2026-11-01 10:00:00",
			},
			UpdatedAt: "2026-11-02",
			Data: map[string]release.DataType{
				"nouns": {
					Schema: map[string]string{"singular": "string"},
					Rows:   []map[string]any{{"singular": spec.noun}},
				},
				"verbs": {
					Schema: map[string]string{"infinitive": "string"},
					Rows:   []map[string]any{{"infinitive": "run"}},
				},
			},
			Stats: release.Stats{Nouns: &nouns, Verbs: &verbs},
			Pack:  &release.PackSource{Code: spec.inputCode, Path: packPath},
		})
	}
	return rel
}

// setupSnapshotRouter builds the full route tree (API routes plus the
// /packs static handler) and points the handlers' snapshot provider at the
// given isolated store. The viper fileSystem points at an empty packs
// directory so the disk fallback remains available.
func setupSnapshotRouter(t *testing.T, store *release.Store) *gin.Engine {
	t.Helper()

	previousMode := gin.Mode()
	gin.SetMode(gin.TestMode)
	t.Cleanup(func() { gin.SetMode(previousMode) })

	packsRoot := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(packsRoot, "sqlite"), 0o755))
	setViper(t, "fileSystem", packsRoot)

	router := gin.New()
	SetupRoutes(router)
	setupStaticFiles(router)

	replace(t, &handlers.SnapshotAcquirer, func() (*release.Snapshot, func()) {
		return store.Acquire()
	})

	return router
}

func decodeJSON[T any](t *testing.T, body []byte) T {
	t.Helper()
	var out T
	require.NoError(t, json.Unmarshal(body, &out))
	return out
}

func generationCount(t *testing.T, store *release.Store) int {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(store.Root(), "generations"))
	if os.IsNotExist(err) {
		return 0
	}
	require.NoError(t, err)
	count := 0
	for _, entry := range entries {
		if entry.IsDir() {
			count++
		}
	}
	return count
}

// MARK: A1 + A4 + A6 - Five Surfaces Reflect One Snapshot

func TestReleaseSnapshotHTTP_AllSurfacesConverge(t *testing.T) {
	// Sequential: the router tests swap the process-wide handlers snapshot
	// provider and viper configuration, so they must not run in parallel.

	store := release.NewStore(t.TempDir())
	packDir := t.TempDir()
	router := setupSnapshotRouter(t, store)

	rel := buildHTTPRelease(t, "2026.11.02", packDir, []httpLangSpec{
		{inputCode: "EN", canonical: "en", noun: "book", nouns: 42, verbs: 10},
		{inputCode: "Fr", canonical: "fr", noun: "maison", nouns: 77, verbs: 21},
	})
	snap, err := store.Publish(context.Background(), rel)
	require.NoError(t, err)
	require.NotNil(t, snap)

	// 1. Language list: canonical lower-case codes and sorted data types.
	rec := get(router, "/api/v1/languages")
	require.Equal(t, http.StatusOK, rec.Code)
	languagesResp := decodeJSON[models.AvailableLanguagesResponse](t, rec.Body.Bytes())
	require.Len(t, languagesResp.Languages, 2)
	assert.Equal(t, "en", languagesResp.Languages[0].Code)
	assert.Equal(t, []string{"nouns", "verbs"}, languagesResp.Languages[0].DataTypes)
	assert.Equal(t, "fr", languagesResp.Languages[1].Code)
	assert.Equal(t, []string{"nouns", "verbs"}, languagesResp.Languages[1].DataTypes)

	// 2. Data endpoint is case-insensitive and returns the snapshot payload.
	rec = get(router, "/api/v1/data/EN")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	dataResp := decodeJSON[models.LanguageDataResponse](t, rec.Body.Bytes())
	assert.Equal(t, "en", dataResp.Language) // canonical writing, not the request casing
	assert.Equal(t, "1.0.0", dataResp.Contract.Version)
	assert.Equal(t, "2026-11-02", dataResp.Contract.UpdatedAt)
	assert.Equal(t, "string", dataResp.Contract.Fields["nouns"]["singular"])
	assert.NotEmpty(t, dataResp.Data["nouns"])

	rec = get(router, "/api/v1/data/fr")
	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "fr", decodeJSON[models.LanguageDataResponse](t, rec.Body.Bytes()).Language)

	// 3. Version endpoint shares the same canonical code and version map.
	rec = get(router, "/api/v1/data-version/FR")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	versionResp := decodeJSON[models.LanguageVersionResponse](t, rec.Body.Bytes())
	assert.Equal(t, "fr", versionResp.Language)
	assert.Equal(t, "2026-11-02 10:00:00", versionResp.Versions["nouns_last_modified"])

	// 4. Statistics: codes match the language list writing exactly.
	rec = get(router, "/api/v1/language-stats")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	stats := decodeJSON[[]models.LanguageStatisticsReponse](t, rec.Body.Bytes())
	require.Len(t, stats, 2)
	assert.Equal(t, "en", stats[0].Code)
	require.NotNil(t, stats[0].Nouns)
	assert.Equal(t, 42, *stats[0].Nouns)
	assert.Equal(t, "English", *stats[0].LanguageName)
	assert.Equal(t, "fr", stats[1].Code)
	require.NotNil(t, stats[1].Verbs)
	assert.Equal(t, 21, *stats[1].Verbs)

	// Case-insensitive codes filter returns canonical codes in request order.
	rec = get(router, "/api/v1/language-stats?codes=EN,Fr")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	filteredStats := decodeJSON[[]models.LanguageStatisticsReponse](t, rec.Body.Bytes())
	require.Len(t, filteredStats, 2)
	assert.Equal(t, "en", filteredStats[0].Code)
	assert.Equal(t, "fr", filteredStats[1].Code)

	// 5. Pack list reflects exactly the same language set and file names.
	rec = get(router, "/packs/sqlite/list")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var packList []string
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &packList))
	assert.Equal(t, []string{"ENLanguageData.sqlite", "FRLanguageData.sqlite"}, packList)

	// 6. Pack download preserves the existing headers and serves the snapshot bytes.
	sourceEN, err := os.ReadFile(filepath.Join(packDir, "ENLanguageData.sqlite"))
	require.NoError(t, err)

	rec = get(router, "/packs/sqlite/ENLanguageData.sqlite")
	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, sourceEN, rec.Body.Bytes())
	assert.Equal(t, `attachment; filename="ENLanguageData.sqlite"`, rec.Header().Get("Content-Disposition"))
	assert.Equal(t, "application/x-sqlite3", rec.Header().Get("Content-Type"))
	assert.Equal(t, "binary", rec.Header().Get("Content-Transfer-Encoding"))
	assert.Equal(t, "File Transfer", rec.Header().Get("Content-Description"))

	// Case-insensitive file name download resolves to the same pack.
	rec = get(router, "/packs/sqlite/enlanguagedata.sqlite")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	assert.Equal(t, sourceEN, rec.Body.Bytes())
	assert.Equal(t, `attachment; filename="ENLanguageData.sqlite"`, rec.Header().Get("Content-Disposition"))

	// The list endpoint keeps its JSON content type and path.
	recList := get(router, "/packs/sqlite/list")
	assert.Equal(t, "application/json; charset=utf-8", recList.Header().Get("Content-Type"))

	// 7. Unpublished languages return 404 (not 500 or empty objects) on data and stats.
	for _, path := range []string{
		"/api/v1/data/de",
		"/api/v1/data/zz",
	} {
		rec = get(router, path)
		assert.Equal(t, http.StatusNotFound, rec.Code, path+" body="+rec.Body.String())
		var errResp models.ErrorResponse
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &errResp))
		assert.NotEmpty(t, errResp.Error)
	}

	// Malformed code keeps the 400 contract.
	rec = get(router, "/api/v1/data/eng")
	assert.Equal(t, http.StatusBadRequest, rec.Code)
	var invalidResp models.ErrorResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &invalidResp))
	assert.Equal(t, "Invalid language code or not supported. Use ISO 639-1 format (e.g., 'en', 'fr')", invalidResp.Error)

	for _, query := range []string{
		"/api/v1/language-stats?codes=de",
		"/api/v1/language-stats?codes=zz",
		"/api/v1/language-stats?codes=EN,de",
	} {
		rec = get(router, query)
		assert.Equal(t, http.StatusNotFound, rec.Code, query+" body="+rec.Body.String())
	}

	rec = get(router, "/packs/sqlite/DELanguageData.sqlite")
	assert.Equal(t, http.StatusNotFound, rec.Code)
	assert.JSONEq(t, `{"error": "File not found"}`, rec.Body.String())

	// The snapshot is the only generation and staging is clean.
	assert.Equal(t, 1, generationCount(t, store))
	stagingEntries, err := os.ReadDir(filepath.Join(store.Root(), "staging"))
	require.NoError(t, err)
	assert.Empty(t, stagingEntries)
}

// MARK: A3 - Failed Publish Keeps The Previous Snapshot Over HTTP

func TestReleaseSnapshotHTTP_FailedPublishRollsBack(t *testing.T) {
	store := release.NewStore(t.TempDir())
	packDir := t.TempDir()
	router := setupSnapshotRouter(t, store)

	v1 := buildHTTPRelease(t, "v1", packDir, []httpLangSpec{
		{inputCode: "en", canonical: "en", noun: "book", nouns: 10, verbs: 5},
		{inputCode: "fr", canonical: "fr", noun: "maison", nouns: 20, verbs: 8},
	})
	v1Snap, err := store.Publish(context.Background(), v1)
	require.NoError(t, err)

	v2 := buildHTTPRelease(t, "v2", packDir, []httpLangSpec{
		{inputCode: "en", canonical: "en", noun: "book", nouns: 11, verbs: 6},
		{inputCode: "fr", canonical: "fr", noun: "maison", nouns: 22, verbs: 9},
		{inputCode: "de", canonical: "de", noun: "haus", nouns: 30, verbs: 12},
	})

	// Inject a failure at the commit gate, after staging the complete v2.
	store.Hooks.BeforeCommit = func(*release.Snapshot) error {
		return errors.New("simulated publish failure")
	}
	_, err = store.Publish(context.Background(), v2)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "simulated publish failure")
	store.Hooks.BeforeCommit = nil

	// The store still serves the exact previous snapshot.
	assert.Same(t, v1Snap, store.Current())

	// Every HTTP surface still reflects v1 only.
	rec := get(router, "/api/v1/languages")
	require.Equal(t, http.StatusOK, rec.Code)
	langs := decodeJSON[models.AvailableLanguagesResponse](t, rec.Body.Bytes())
	require.Len(t, langs.Languages, 2)
	assert.Equal(t, []string{"en", "fr"}, []string{langs.Languages[0].Code, langs.Languages[1].Code})

	assert.Equal(t, http.StatusNotFound, get(router, "/api/v1/data/de").Code)
	assert.Equal(t, http.StatusNotFound, get(router, "/api/v1/data-version/de").Code)
	assert.Equal(t, http.StatusNotFound, get(router, "/api/v1/language-stats?codes=de").Code)

	rec = get(router, "/api/v1/language-stats")
	require.Equal(t, http.StatusOK, rec.Code)
	stats := decodeJSON[[]models.LanguageStatisticsReponse](t, rec.Body.Bytes())
	require.Len(t, stats, 2)
	assert.Equal(t, "en", stats[0].Code)
	assert.Equal(t, 10, *stats[0].Nouns) // v1 counts, not the failed v2 counts

	rec = get(router, "/packs/sqlite/list")
	require.Equal(t, http.StatusOK, rec.Code)
	var packList []string
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &packList))
	assert.Equal(t, []string{"ENLanguageData.sqlite", "FRLanguageData.sqlite"}, packList)

	// The v1 download still serves the previous pack bytes and headers.
	// Compare against the immutable v1 generation copy: building v2 rewrote
	// the shared source fixture directory, but the snapshot copy is unaffected.
	v1ENPack, ok := v1Snap.PackByFileName("ENLanguageData.sqlite")
	require.True(t, ok)
	v1ENBytes, err := os.ReadFile(v1ENPack.Path())
	require.NoError(t, err)
	rec = get(router, "/packs/sqlite/ENLanguageData.sqlite")
	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, v1ENBytes, rec.Body.Bytes())
	assert.Equal(t, "application/x-sqlite3", rec.Header().Get("Content-Type"))

	// No half-published generation or staging residue.
	assert.Equal(t, 1, generationCount(t, store))
	stagingEntries, err := os.ReadDir(filepath.Join(store.Root(), "staging"))
	require.NoError(t, err)
	assert.Empty(t, stagingEntries)

	// A subsequent valid publish succeeds and converges all surfaces on v2.
	v2Snap, err := store.Publish(context.Background(), v2)
	require.NoError(t, err)
	assert.Equal(t, "v2", v2Snap.Version)

	rec = get(router, "/api/v1/languages")
	langs = decodeJSON[models.AvailableLanguagesResponse](t, rec.Body.Bytes())
	assert.Equal(t, []string{"de", "en", "fr"}, []string{
		langs.Languages[0].Code, langs.Languages[1].Code, langs.Languages[2].Code,
	})
	assert.Equal(t, http.StatusOK, get(router, "/api/v1/data/de").Code)
	assert.Equal(t, http.StatusOK, get(router, "/api/v1/language-stats?codes=de").Code)
	rec = get(router, "/packs/sqlite/list")
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &packList))
	assert.Equal(t, []string{"DELanguageData.sqlite", "ENLanguageData.sqlite", "FRLanguageData.sqlite"}, packList)
	assert.Equal(t, 1, generationCount(t, store))
}

// MARK: A5 - Repeat Publish Over HTTP Produces No Duplicate Entries

func TestReleaseSnapshotHTTP_RepeatPublishNoDuplicates(t *testing.T) {
	store := release.NewStore(t.TempDir())
	packDir := t.TempDir()
	router := setupSnapshotRouter(t, store)

	rel := buildHTTPRelease(t, "repeat-version", packDir, []httpLangSpec{
		{inputCode: "en", canonical: "en", noun: "book", nouns: 1, verbs: 1},
		{inputCode: "fr", canonical: "fr", noun: "maison", nouns: 1, verbs: 1},
	})

	first, err := store.Publish(context.Background(), rel)
	require.NoError(t, err)
	second, err := store.Publish(context.Background(), rel) // exact repeat
	require.NoError(t, err)
	assert.Same(t, first, second)

	for _, path := range []string{"/api/v1/languages", "/api/v1/language-stats", "/packs/sqlite/list"} {
		rec := get(router, path)
		require.Equal(t, http.StatusOK, rec.Code, path)
	}

	langs := decodeJSON[models.AvailableLanguagesResponse](t, get(router, "/api/v1/languages").Body.Bytes())
	assert.Len(t, langs.Languages, 2)
	stats := decodeJSON[[]models.LanguageStatisticsReponse](t, get(router, "/api/v1/language-stats").Body.Bytes())
	assert.Len(t, stats, 2)
	var packList []string
	require.NoError(t, json.Unmarshal(get(router, "/packs/sqlite/list").Body.Bytes(), &packList))
	assert.Len(t, packList, 2)
	assert.Equal(t, len(packList), len(uniqueTestStrings(packList)))
	assert.Equal(t, 1, generationCount(t, store))

	// A new version adding a language must still yield exactly one entry per language.
	relV2 := buildHTTPRelease(t, "repeat-version-2", packDir, []httpLangSpec{
		{inputCode: "en", canonical: "en", noun: "book", nouns: 1, verbs: 1},
		{inputCode: "fr", canonical: "fr", noun: "maison", nouns: 1, verbs: 1},
		{inputCode: "de", canonical: "de", noun: "haus", nouns: 1, verbs: 1},
	})
	_, err = store.Publish(context.Background(), relV2)
	require.NoError(t, err)

	langs = decodeJSON[models.AvailableLanguagesResponse](t, get(router, "/api/v1/languages").Body.Bytes())
	assert.Len(t, langs.Languages, 3)
	stats = decodeJSON[[]models.LanguageStatisticsReponse](t, get(router, "/api/v1/language-stats").Body.Bytes())
	assert.Len(t, stats, 3)
	require.NoError(t, json.Unmarshal(get(router, "/packs/sqlite/list").Body.Bytes(), &packList))
	assert.Len(t, packList, 3)
	assert.Equal(t, 3, len(uniqueTestStrings(packList)))
	assert.Equal(t, 1, generationCount(t, store))
}

func uniqueTestStrings(in []string) []string {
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

// MARK: A2 - Concurrent HTTP Reads During Publish Are Self-Consistent

func TestReleaseSnapshotHTTP_ConcurrentReadsDuringPublish(t *testing.T) {
	store := release.NewStore(t.TempDir())
	packDir := t.TempDir()
	router := setupSnapshotRouter(t, store)

	v1 := buildHTTPRelease(t, "v1", packDir, []httpLangSpec{
		{inputCode: "en", canonical: "en", noun: "book", nouns: 10, verbs: 5},
		{inputCode: "fr", canonical: "fr", noun: "maison", nouns: 20, verbs: 8},
	})
	_, err := store.Publish(context.Background(), v1)
	require.NoError(t, err)

	v2 := buildHTTPRelease(t, "v2", packDir, []httpLangSpec{
		{inputCode: "en", canonical: "en", noun: "book", nouns: 11, verbs: 6},
		{inputCode: "fr", canonical: "fr", noun: "maison", nouns: 22, verbs: 9},
		{inputCode: "de", canonical: "de", noun: "haus", nouns: 30, verbs: 12},
	})

	commitEntered := make(chan struct{})
	releaseCommit := make(chan struct{})
	store.Hooks.BeforeCommit = func(*release.Snapshot) error {
		close(commitEntered)
		<-releaseCommit
		return nil
	}

	var (
		readersWg    sync.WaitGroup
		mu           sync.Mutex
		violations   []string
		seenListSets = map[string]bool{}
		stop         = make(chan struct{})
	)
	recordViolation := func(format string, args ...any) {
		mu.Lock()
		defer mu.Unlock()
		violations = append(violations, fmt.Sprintf(format, args...))
	}
	recordListSet := func(set string) {
		mu.Lock()
		defer mu.Unlock()
		seenListSets[set] = true
	}

	readerPaths := []string{
		"/api/v1/languages",
		"/api/v1/data/en",
		"/api/v1/data/fr",
		"/api/v1/data/de",
		"/api/v1/data-version/en",
		"/api/v1/language-stats",
		"/api/v1/language-stats?codes=en,fr",
		"/packs/sqlite/list",
		"/packs/sqlite/ENLanguageData.sqlite",
	}

	for i := 0; i < 6; i++ {
		readersWg.Add(1)
		go func(id int) {
			defer readersWg.Done()
			iteration := 0
			for {
				select {
				case <-stop:
					return
				default:
				}
				path := readerPaths[iteration%len(readerPaths)]
				iteration++

				rec := get(router, path)
				switch {
				case path == "/api/v1/languages":
					if rec.Code != http.StatusOK {
						recordViolation("reader %d languages status %d", id, rec.Code)
						continue
					}
					var resp models.AvailableLanguagesResponse
					if jsonErr := json.Unmarshal(rec.Body.Bytes(), &resp); jsonErr != nil {
						recordViolation("reader %d languages json: %v", id, jsonErr)
						continue
					}
					codes := make([]string, len(resp.Languages))
					for j, l := range resp.Languages {
						codes[j] = l.Code
					}
					set := fmt.Sprintf("%v", codes)
					recordListSet(set)
					if fmt.Sprint(codes) != "[en fr]" && fmt.Sprint(codes) != "[de en fr]" {
						recordViolation("reader %d saw mixed/partial language set %v", id, codes)
					}
				case path == "/api/v1/data/de":
					// de exists only in the new snapshot: 200 or 404, never 500/empty.
					if rec.Code != http.StatusOK && rec.Code != http.StatusNotFound {
						recordViolation("reader %d /data/de status %d body %s", id, rec.Code, rec.Body.String())
					}
					if rec.Code == http.StatusOK {
						var resp models.LanguageDataResponse
						if jsonErr := json.Unmarshal(rec.Body.Bytes(), &resp); jsonErr != nil {
							recordViolation("reader %d /data/de json: %v", id, jsonErr)
						} else if resp.Language != "de" {
							recordViolation("reader %d /data/de returned language %q", id, resp.Language)
						}
					}
				case path == "/packs/sqlite/list":
					if rec.Code != http.StatusOK {
						recordViolation("reader %d pack list status %d", id, rec.Code)
						continue
					}
					var names []string
					if jsonErr := json.Unmarshal(rec.Body.Bytes(), &names); jsonErr != nil {
						recordViolation("reader %d pack list json: %v", id, jsonErr)
						continue
					}
					set := fmt.Sprintf("%v", names)
					recordListSet(set)
					expectedV1 := "[ENLanguageData.sqlite FRLanguageData.sqlite]"
					expectedV2 := "[DELanguageData.sqlite ENLanguageData.sqlite FRLanguageData.sqlite]"
					if set != expectedV1 && set != expectedV2 {
						recordViolation("reader %d saw partial pack list %v", id, names)
					}
				case path == "/packs/sqlite/ENLanguageData.sqlite":
					if rec.Code != http.StatusOK {
						recordViolation("reader %d EN pack download status %d", id, rec.Code)
					}
					if rec.Header().Get("Content-Type") != "application/x-sqlite3" {
						recordViolation("reader %d EN pack wrong content type %q", id, rec.Header().Get("Content-Type"))
					}
				default:
					if rec.Code != http.StatusOK {
						recordViolation("reader %d %s status %d body %s", id, path, rec.Code, rec.Body.String())
					}
				}
			}
		}(i)
	}

	publishErr := make(chan error, 1)
	go func() {
		_, err := store.Publish(context.Background(), v2)
		publishErr <- err
	}()

	select {
	case <-commitEntered:
	case <-time.After(10 * time.Second):
		t.Fatal("commit hook not reached")
	}

	// During the blocked switch the old snapshot is fully served.
	time.Sleep(150 * time.Millisecond)
	rec := get(router, "/api/v1/languages")
	langs := decodeJSON[models.AvailableLanguagesResponse](t, rec.Body.Bytes())
	assert.Equal(t, []string{"en", "fr"}, []string{langs.Languages[0].Code, langs.Languages[1].Code})
	assert.Equal(t, http.StatusNotFound, get(router, "/api/v1/data/de").Code)
	rec = get(router, "/packs/sqlite/list")
	var blockedPacks []string
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &blockedPacks))
	assert.Equal(t, []string{"ENLanguageData.sqlite", "FRLanguageData.sqlite"}, blockedPacks)

	close(releaseCommit)
	select {
	case err := <-publishErr:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("publish did not finish")
	}

	// Drain readers against the new snapshot, then stop the pool.
	time.Sleep(150 * time.Millisecond)
	close(stop)
	readersWg.Wait()

	mu.Lock()
	defer mu.Unlock()
	assert.Empty(t, violations, "concurrent HTTP readers observed inconsistent responses: %v", violations)
	assert.True(t, seenListSets["[en fr]"], "readers should have observed the old language set")
	assert.True(t, seenListSets["[de en fr]"], "readers should have observed the new language set")
	assert.True(t, seenListSets["[ENLanguageData.sqlite FRLanguageData.sqlite]"], "readers should have observed the old pack list")
	assert.True(t, seenListSets["[DELanguageData.sqlite ENLanguageData.sqlite FRLanguageData.sqlite]"], "readers should have observed the new pack list")
}

// MARK: Baseline - Disk Fallback When No Snapshot Is Active

func TestReleaseSnapshotHTTP_PackRoutesFallBackToDisk(t *testing.T) {
	store := release.NewStore(t.TempDir())
	router := setupSnapshotRouter(t, store)

	// No publish happened; force the acquirer to nil to simulate the legacy
	// deployment path and verify the disk handler semantics are unchanged.
	replace(t, &handlers.SnapshotAcquirer, func() (*release.Snapshot, func()) {
		return nil, func() {}
	})

	packsRoot := viper.GetString("fileSystem")
	writeTestFile(t, filepath.Join(packsRoot, "sqlite", "ENLanguageData.sqlite"), "disk-pack-bytes")

	rec := get(router, "/packs/sqlite/list")
	require.Equal(t, http.StatusOK, rec.Code)
	var files []string
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &files))
	assert.Equal(t, []string{"ENLanguageData.sqlite"}, files)

	rec = get(router, "/packs/sqlite/ENLanguageData.sqlite")
	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "disk-pack-bytes", rec.Body.String())
	assert.Equal(t, `attachment; filename="ENLanguageData.sqlite"`, rec.Header().Get("Content-Disposition"))
	assert.Equal(t, "application/x-sqlite3", rec.Header().Get("Content-Type"))
	assert.Equal(t, "binary", rec.Header().Get("Content-Transfer-Encoding"))
	assert.Equal(t, "File Transfer", rec.Header().Get("Content-Description"))

	rec = get(router, "/packs/sqlite/Missing.sqlite")
	assert.Equal(t, http.StatusNotFound, rec.Code)
	assert.JSONEq(t, `{"error": "File not found"}`, rec.Body.String())
}
