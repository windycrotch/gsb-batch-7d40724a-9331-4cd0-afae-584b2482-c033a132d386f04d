// SPDX-License-Identifier: GPL-3.0-or-later

package handlers

import (
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/scribe-org/scribe-server/database"
	"github.com/scribe-org/scribe-server/internal/constants"
	"github.com/scribe-org/scribe-server/internal/release"
	"github.com/scribe-org/scribe-server/models"
)

// SnapshotAcquirer returns the consistent release snapshot currently served
// by the process together with a release callback that pins the snapshot's
// files for the duration of the request. It is a package variable so tests
// can inject an isolated release.Store; the production default acquires a
// lease on the process-wide release store.
//
// A nil snapshot means no release has been published through the snapshot
// layer, in which case the handlers fall back to the existing live database
// and disk reads (preserving the original behaviour and tests).
var SnapshotAcquirer = func() (*release.Snapshot, func()) {
	return release.Default().Acquire()
}

// acquireSnapshot returns the active consistent snapshot and its lease
// release. The release callback is always non-nil and safe to defer.
func acquireSnapshot() (*release.Snapshot, func()) {
	if SnapshotAcquirer == nil {
		return nil, func() {}
	}
	return SnapshotAcquirer()
}

// snapshotLanguageInfo builds the /languages response body from a snapshot.
// Codes are the canonical lower-case codes shared by every surface.
func snapshotLanguageInfo(snap *release.Snapshot) models.AvailableLanguagesResponse {
	languages := make([]models.LanguageInfo, 0, len(snap.Languages))
	for _, lang := range snap.Languages {
		dataTypes := append([]string{}, lang.DataTypes...)
		if dataTypes == nil {
			dataTypes = []string{}
		}
		languages = append(languages, models.LanguageInfo{
			Code:      lang.Code,
			DataTypes: dataTypes,
		})
	}
	return models.AvailableLanguagesResponse{Languages: languages}
}

// serveSnapshotLanguageData handles GET /api/v1/data/:lang from a snapshot.
// It reports 400 for a malformed code and 404 for a code the release does not
// publish (case-insensitive), never a 500 or an empty success object.
func serveSnapshotLanguageData(c *gin.Context, snap *release.Snapshot, rawLang string) {
	code, ok := release.NormalizeCode(rawLang)
	if !ok {
		HandleError(c, http.StatusBadRequest, constants.InvalidLanguageCodeError)
		return
	}

	lang, ok := snap.Language(code)
	if !ok {
		HandleError(c, http.StatusNotFound, "Language '"+code+"' not supported")
		return
	}

	response := models.LanguageDataResponse{
		Language: lang.Code,
		Contract: models.Contract{
			Version:   constants.APIVersion,
			UpdatedAt: lang.UpdatedAt,
			Fields:    make(map[string]map[string]string),
		},
		Data: make(map[string]any),
	}

	for _, dataType := range lang.DataTypes {
		section, exists := lang.Data[dataType]
		if !exists {
			continue
		}
		if section.Schema != nil {
			response.Contract.Fields[dataType] = section.Schema
		}
		if section.Rows != nil {
			response.Data[dataType] = section.Rows
		}
	}

	HandleSuccess(c, response)
}

// serveSnapshotLanguageVersion handles GET /api/v1/data-version/:lang.
func serveSnapshotLanguageVersion(c *gin.Context, snap *release.Snapshot, rawLang string) {
	code, ok := release.NormalizeCode(rawLang)
	if !ok {
		HandleError(c, http.StatusBadRequest, constants.InvalidLanguageCodeError)
		return
	}

	lang, ok := snap.Language(code)
	if !ok {
		HandleError(c, http.StatusNotFound, "Language '"+code+"' not supported")
		return
	}

	versions := lang.Versions
	if versions == nil {
		versions = map[string]string{}
	}

	HandleSuccess(c, models.LanguageVersionResponse{
		Language: lang.Code,
		Versions: versions,
	})
}

// snapshotStatResponse maps a snapshot language to the statistics response
// model. The Code is always the canonical lower-case code, identical to the
// code used in the language list.
func snapshotStatResponse(lang *release.Language) models.LanguageStatisticsReponse {
	name := lang.Name
	if strings.TrimSpace(name) == "" {
		name = database.GetLanguageDisplayName(lang.Code)
	}
	languageName := name

	return models.LanguageStatisticsReponse{
		Code:         lang.Code,
		LanguageName: &languageName,
		Nouns:        lang.Stats.Nouns,
		Verbs:        lang.Stats.Verbs,
		Prepositions: lang.Stats.Prepositions,
		Profanity:    lang.Stats.Profanity,
	}
}

// serveSnapshotLanguageStats handles GET /api/v1/language-stats from a
// snapshot. With no codes parameter it returns every published language in
// snapshot order; with a codes filter every requested code must resolve to a
// published language (case-insensitively) or the request returns 404. The
// requested order and repeated codes are preserved, matching the legacy
// query semantics.
func serveSnapshotLanguageStats(c *gin.Context, snap *release.Snapshot, codesParam string) {
	if strings.TrimSpace(codesParam) == "" {
		stats := make([]models.LanguageStatisticsReponse, 0, len(snap.Languages))
		for _, lang := range snap.Languages {
			stats = append(stats, snapshotStatResponse(lang))
		}
		HandleSuccess(c, stats)
		return
	}

	requested := strings.Split(codesParam, ",")
	statsList := make([]models.LanguageStatisticsReponse, 0, len(requested))

	for _, rawCode := range requested {
		rawCode = strings.TrimSpace(rawCode)
		if rawCode == "" {
			continue
		}

		code, ok := release.NormalizeCode(rawCode)
		if !ok {
			HandleError(c, http.StatusNotFound, "No statistics found for requested languages")
			return
		}

		lang, ok := snap.Language(code)
		if !ok {
			// An unpublished language must be reported as 404, not as a 500
			// or an empty object.
			HandleError(c, http.StatusNotFound, "No statistics found for requested languages")
			return
		}

		statsList = append(statsList, snapshotStatResponse(lang))
	}

	if len(statsList) == 0 {
		HandleError(c, http.StatusNotFound, "No statistics found for requested languages")
		return
	}

	HandleSuccess(c, statsList)
}
