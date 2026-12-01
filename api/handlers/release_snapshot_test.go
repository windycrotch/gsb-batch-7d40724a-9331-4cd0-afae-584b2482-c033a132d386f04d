// SPDX-License-Identifier: GPL-3.0-or-later

package handlers

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/scribe-org/scribe-server/internal/release"
	"github.com/scribe-org/scribe-server/models"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// setupSnapshotHandlerRouter builds a router with the four snapshot-aware
// endpoints and injects an isolated release store through SnapshotAcquirer.
func setupSnapshotHandlerRouter(t *testing.T, store *release.Store) *gin.Engine {
	t.Helper()

	previousMode := gin.Mode()
	gin.SetMode(gin.TestMode)
	t.Cleanup(func() { gin.SetMode(previousMode) })

	original := SnapshotAcquirer
	SnapshotAcquirer = func() (*release.Snapshot, func()) {
		return store.Acquire()
	}
	t.Cleanup(func() { SnapshotAcquirer = original })

	router := gin.New()
	router.GET("/api/v1/languages", GetAvailableLanguages)
	router.GET("/api/v1/data/:lang", GetLanguageData)
	router.GET("/api/v1/data-version/:lang", GetLanguageVersion)
	router.GET("/api/v1/language-stats", GetLanguageStats)
	return router
}

// publishHandlerFixture publishes a small two-language snapshot and returns
// the store and router. Language "en" has no explicit display name so the
// database display-name fallback is exercised.
func publishHandlerFixture(t *testing.T) (*release.Store, *gin.Engine) {
	t.Helper()

	store := release.NewStore(t.TempDir())
	router := setupSnapshotHandlerRouter(t, store)

	nounsEN, verbsEN := 100, 50
	nounsFR, verbsFR := 200, 80
	prepDE := 15
	rel := release.Release{Version: "handler-fixture-v1", Languages: []release.LanguageRelease{
		{
			Code:      "EN", // mixed case input
			Name:      "",   // force the built-in display name fallback ("English")
			DataTypes: []string{"nouns", "verbs"},
			Versions: map[string]string{
				"nouns_last_modified": "2026-10-20 14:32:00",
				"verbs_last_modified": "2026-10-18 09:15:30",
			},
			UpdatedAt: "2026-10-20",
			Data: map[string]release.DataType{
				"nouns": {
					Schema: map[string]string{"singular": "string"},
					Rows:   []map[string]any{{"singular": "book"}},
				},
				"verbs": {
					Schema: map[string]string{"infinitive": "string"},
					Rows:   []map[string]any{{"infinitive": "run"}},
				},
			},
			Stats: release.Stats{Nouns: &nounsEN, Verbs: &verbsEN},
			Pack:  &release.PackSource{Code: "EN", Content: []byte("EN-pack-bytes")},
		},
		{
			Code:      "fr",
			Name:      "French",
			DataTypes: []string{"nouns", "verbs", "prepositions"},
			Versions: map[string]string{
				"nouns_last_modified":        "2026-10-21 08:00:00",
				"verbs_last_modified":        "2026-10-19 08:00:00",
				"prepositions_last_modified": "2026-09-01 00:00:00",
			},
			UpdatedAt: "2026-10-21",
			Data: map[string]release.DataType{
				"nouns":        {Schema: map[string]string{"word": "string"}, Rows: []map[string]any{{"word": "maison"}}},
				"verbs":        {Schema: map[string]string{"infinitive": "string"}, Rows: []map[string]any{{"infinitive": "manger"}}},
				"prepositions": {Schema: map[string]string{"prep": "string"}, Rows: []map[string]any{{"prep": "dans"}}},
			},
			Stats: release.Stats{Nouns: &nounsFR, Verbs: &verbsFR, Prepositions: &prepDE},
			Pack:  &release.PackSource{Code: "fr", Content: []byte("FR-pack-bytes")},
		},
	}}

	_, err := store.Publish(context.Background(), rel)
	require.NoError(t, err)
	return store, router
}

func serveHandlerGet(t *testing.T, router *gin.Engine, path string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	return rec
}

// TestSnapshotHandlers_LanguagesDataVersion covers the list/data/version
// snapshot branches including case-insensitive codes and 404/400 boundaries.
func TestSnapshotHandlers_LanguagesDataVersion(t *testing.T) {
	_, router := publishHandlerFixture(t)

	t.Run("languages list uses canonical codes and sorted data types", func(t *testing.T) {
		rec := serveHandlerGet(t, router, "/api/v1/languages")
		require.Equal(t, http.StatusOK, rec.Code)

		var resp models.AvailableLanguagesResponse
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
		require.Len(t, resp.Languages, 2)
		assert.Equal(t, "en", resp.Languages[0].Code)
		assert.Equal(t, []string{"nouns", "verbs"}, resp.Languages[0].DataTypes)
		assert.Equal(t, "fr", resp.Languages[1].Code)
		assert.Equal(t, []string{"nouns", "prepositions", "verbs"}, resp.Languages[1].DataTypes)
	})

	t.Run("data endpoint is case-insensitive and returns snapshot payload", func(t *testing.T) {
		rec := serveHandlerGet(t, router, "/api/v1/data/EN")
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

		var resp models.LanguageDataResponse
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
		assert.Equal(t, "en", resp.Language)
		assert.Equal(t, "1.0.0", resp.Contract.Version)
		assert.Equal(t, "2026-10-20", resp.Contract.UpdatedAt)
		assert.Equal(t, map[string]string{"singular": "string"}, resp.Contract.Fields["nouns"])
		assert.NotEmpty(t, resp.Data["nouns"])
		assert.NotEmpty(t, resp.Data["verbs"])
	})

	t.Run("version endpoint returns the snapshot version map with canonical code", func(t *testing.T) {
		rec := serveHandlerGet(t, router, "/api/v1/data-version/Fr")
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

		var resp models.LanguageVersionResponse
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
		assert.Equal(t, "fr", resp.Language)
		assert.Equal(t, "2026-10-21 08:00:00", resp.Versions["nouns_last_modified"])
		assert.Equal(t, "2026-09-01 00:00:00", resp.Versions["prepositions_last_modified"])
	})

	t.Run("unpublished language returns 404 on data and version", func(t *testing.T) {
		for _, path := range []string{"/api/v1/data/de", "/api/v1/data/zz", "/api/v1/data-version/de", "/api/v1/data-version/zz"} {
			rec := serveHandlerGet(t, router, path)
			assert.Equal(t, http.StatusNotFound, rec.Code, path+" => "+rec.Body.String())
			var errResp models.ErrorResponse
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &errResp))
			assert.Contains(t, errResp.Error, "not supported")
		}
	})

	t.Run("malformed code returns 400", func(t *testing.T) {
		for _, path := range []string{"/api/v1/data/eng", "/api/v1/data/e", "/api/v1/data-version/english"} {
			rec := serveHandlerGet(t, router, path)
			assert.Equal(t, http.StatusBadRequest, rec.Code, path)
		}
	})
}

// TestSnapshotHandlers_Stats covers the statistics snapshot branch:
// all-languages ordering, canonical codes matching the list, case-insensitive
// filters, duplicate preservation, empty segments and 404 for unpublished.
func TestSnapshotHandlers_Stats(t *testing.T) {
	_, router := publishHandlerFixture(t)

	t.Run("all stats match language list codes and counts", func(t *testing.T) {
		rec := serveHandlerGet(t, router, "/api/v1/language-stats")
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

		var stats []models.LanguageStatisticsReponse
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &stats))
		require.Len(t, stats, 2)

		assert.Equal(t, "en", stats[0].Code)
		require.NotNil(t, stats[0].LanguageName)
		assert.Equal(t, "English", *stats[0].LanguageName) // display-name fallback for empty Name
		require.NotNil(t, stats[0].Nouns)
		assert.Equal(t, 100, *stats[0].Nouns)
		assert.Nil(t, stats[0].Prepositions)

		assert.Equal(t, "fr", stats[1].Code)
		require.NotNil(t, stats[1].LanguageName)
		assert.Equal(t, "French", *stats[1].LanguageName)
		require.NotNil(t, stats[1].Prepositions)
		assert.Equal(t, 15, *stats[1].Prepositions)
	})

	t.Run("case-insensitive codes filter with canonical output", func(t *testing.T) {
		rec := serveHandlerGet(t, router, "/api/v1/language-stats?codes=EN,Fr")
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

		var stats []models.LanguageStatisticsReponse
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &stats))
		require.Len(t, stats, 2)
		assert.Equal(t, "en", stats[0].Code)
		assert.Equal(t, "fr", stats[1].Code)
	})

	t.Run("duplicate codes are preserved per request", func(t *testing.T) {
		rec := serveHandlerGet(t, router, "/api/v1/language-stats?codes=en,EN,en")
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

		var stats []models.LanguageStatisticsReponse
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &stats))
		require.Len(t, stats, 3)
		assert.Equal(t, []string{"en", "en", "en"}, []string{stats[0].Code, stats[1].Code, stats[2].Code})
	})

	t.Run("empty segments are skipped", func(t *testing.T) {
		rec := serveHandlerGet(t, router, "/api/v1/language-stats?codes=,en,,fr,")
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

		var stats []models.LanguageStatisticsReponse
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &stats))
		require.Len(t, stats, 2)
		assert.Equal(t, "en", stats[0].Code)
		assert.Equal(t, "fr", stats[1].Code)
	})

	t.Run("unpublished or malformed codes return 404", func(t *testing.T) {
		for _, query := range []string{
			"/api/v1/language-stats?codes=de",
			"/api/v1/language-stats?codes=zz",
			"/api/v1/language-stats?codes=eng",
			"/api/v1/language-stats?codes=en,de",
			"/api/v1/language-stats?codes=,",
		} {
			rec := serveHandlerGet(t, router, query)
			assert.Equal(t, http.StatusNotFound, rec.Code, query+" => "+rec.Body.String())
			var errResp models.ErrorResponse
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &errResp))
			assert.Equal(t, "No statistics found for requested languages", errResp.Error)
		}
	})

	t.Run("empty codes parameter returns all stats", func(t *testing.T) {
		rec := serveHandlerGet(t, router, "/api/v1/language-stats?codes=")
		require.Equal(t, http.StatusOK, rec.Code)
		var stats []models.LanguageStatisticsReponse
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &stats))
		assert.Len(t, stats, 2)
	})
}

// TestSnapshotHandlers_NilAcquirerFallsBackToLegacyPath ensures a nil
// SnapshotAcquirer does not panic and the legacy function variables are used.
func TestSnapshotHandlers_NilAcquirerFallsBackToLegacyPath(t *testing.T) {
	previous := SnapshotAcquirer
	SnapshotAcquirer = nil
	t.Cleanup(func() { SnapshotAcquirer = previous })

	router := gin.New()
	router.GET("/api/v1/languages", GetAvailableLanguages)

	stubLanguageDatabase(t,
		func() ([]string, error) { return []string{"en"}, nil },
		func(_ string) ([]string, error) { return []string{"nouns"}, nil },
	)

	rec := serveHandlerGet(t, router, "/api/v1/languages")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

	var resp models.AvailableLanguagesResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
	require.Len(t, resp.Languages, 1)
	assert.Equal(t, "en", resp.Languages[0].Code)
}
