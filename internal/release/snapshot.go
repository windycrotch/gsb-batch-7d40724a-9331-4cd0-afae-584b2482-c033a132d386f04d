// SPDX-License-Identifier: GPL-3.0-or-later

// Package release implements atomic, observable language-release snapshots.
//
// A Release is one complete publication candidate: the full set of languages
// together with their list metadata, data payloads, version maps, statistics
// and SQLite packs. A Store stages every artifact into a private staging
// directory, materialises immutable pack files under a generation directory
// and then publishes an immutable Snapshot with a single atomic pointer swap.
//
// Readers always obtain either the complete previous snapshot or the complete
// new snapshot: the pointer is only swapped after the whole release has been
// staged and validated. A failed or cancelled publish removes its staging
// directory and leaves the active snapshot untouched, so the five read surfaces
// (language list, data, data-version, statistics and the SQLite pack list and
// downloads) never observe a half-updated release.
//
// Language codes are canonicalised to lowercase ASCII ISO 639-1 codes
// (e.g. "EN" and "en" both map to "en"). Pack file names use the repository
// convention "<UPPER_CODE>LanguageData.sqlite" (for example
// "ENLanguageData.sqlite"), and every lookup is case-insensitive.
package release

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// MARK: Errors

// ErrInvalidRelease is returned when a release candidate fails validation.
var ErrInvalidRelease = errors.New("release: invalid release")

// ErrNoSnapshot is returned by helpers that require an active snapshot.
var ErrNoSnapshot = errors.New("release: no published snapshot")

// MARK: Language Code Normalisation

// codeRegexp matches a two-letter ASCII language code (ISO 639-1).
var codeRegexp = regexp.MustCompile(`^[a-z]{2}$`)

// packNameRegexp parses the conventional pack file name
// ("ENLanguageData.sqlite") and captures the two-letter language prefix.
// The match is case-insensitive so any casing of the convention corresponds
// to the same canonical language code.
var packNameRegexp = regexp.MustCompile(`(?i)^([A-Za-z]{2})LanguageData\.sqlite$`)

// NormalizeCode canonicalises a language code: surrounding whitespace is
// trimmed and the result is lower-cased. It returns false unless the result is
// exactly two ASCII letters, so "EN", " En " and "en" all normalise to "en"
// while "eng" and "e1" are rejected.
func NormalizeCode(raw string) (string, bool) {
	code := strings.ToLower(strings.TrimSpace(raw))
	if !codeRegexp.MatchString(code) {
		return "", false
	}
	return code, true
}

// PackFileNameForCode returns the conventional SQLite pack file name for a
// canonical language code, e.g. ("en") -> "ENLanguageData.sqlite".
func PackFileNameForCode(code string) string {
	return strings.ToUpper(code) + "LanguageData.sqlite"
}

// CodeFromPackFileName extracts the canonical language code from a pack file
// name. It understands both the conventional "<CC>LanguageData.sqlite" name
// and the simpler "<cc>.sqlite" form. The match is case-insensitive.
func CodeFromPackFileName(name string) (string, bool) {
	base := filepath.Base(strings.TrimSpace(name))
	if match := packNameRegexp.FindStringSubmatch(base); len(match) == 2 {
		return NormalizeCode(match[1])
	}

	ext := filepath.Ext(base)
	if strings.EqualFold(ext, ".sqlite") {
		stem := strings.TrimSuffix(base, ext)
		if code, ok := NormalizeCode(stem); ok {
			return code, true
		}
	}

	return "", false
}

// MatchPackFileName reports whether a requested pack file name refers to the
// given canonical code. Comparison is case-insensitive and ignores path
// separators (the caller is responsible for rejecting traversal).
func MatchPackFileName(requestedFileName, code string) bool {
	requested := strings.ToLower(filepath.Base(strings.TrimSpace(requestedFileName)))
	if parsed, ok := CodeFromPackFileName(requested); ok {
		return parsed == code
	}
	return requested == strings.ToLower(PackFileNameForCode(code))
}

// MARK: Release Input Model

// DataType is one published data section for a language.
type DataType struct {
	// Schema maps column/field names to their contract type (e.g. "singular": "string").
	Schema map[string]string `json:"schema"`
	// Rows are the data records, matching the shape returned by the database layer.
	Rows []map[string]any `json:"rows"`
}

// Stats holds the entry counts shown by /api/v1/language-stats. A nil pointer
// means the language has no section of that data type and the API emits null.
type Stats struct {
	Nouns        *int `json:"nouns,omitempty"`
	Verbs        *int `json:"verbs,omitempty"`
	Prepositions *int `json:"prepositions,omitempty"`
	Profanity    *int `json:"profanity,omitempty"`
}

// PackSource describes the SQLite pack that belongs to a language release.
// Exactly one of Path or Content must be provided.
type PackSource struct {
	// Code is the language the pack belongs to. Empty means the containing
	// LanguageRelease.Code is used. It is normalised case-insensitively.
	Code string
	// FileName is the basename served under /packs/sqlite. When empty the
	// conventional name PackFileNameForCode(code) is used.
	FileName string
	// Path is a source .sqlite file on disk that is copied into the snapshot.
	Path string
	// Content is the raw pack bytes used when Path is empty.
	Content []byte
}

// LanguageRelease is the complete published content for one language.
type LanguageRelease struct {
	// Code is the ISO 639-1 language code (any case; canonicalised).
	Code string
	// Name is the human-readable language name (e.g. "English"). Optional.
	Name string
	// DataTypes are the published data section names in display order
	// (e.g. "nouns", "verbs").
	DataTypes []string
	// Versions maps "<dataType>_last_modified" to a timestamp/date string,
	// matching the /api/v1/data-version response shape.
	Versions map[string]string
	// UpdatedAt is the YYYY-MM-DD date exposed in the data contract.
	UpdatedAt string
	// Data holds schema and rows per data type.
	Data map[string]DataType
	// Stats holds the language-statistics counts.
	Stats Stats
	// Pack is the SQLite language pack. Required for a complete release.
	Pack *PackSource
}

// Release is one complete publication candidate.
type Release struct {
	// Version identifies the release (e.g. a date or content version).
	// Publishing the same version with identical content is idempotent.
	Version string
	// Languages is the complete set of languages in this release.
	Languages []LanguageRelease
}

// MARK: Snapshot Read Model

// Pack is an immutable SQLite pack inside a Snapshot.
type Pack struct {
	// Code is the canonical lowercase language code.
	Code string `json:"code"`
	// FileName is the basename exposed by /packs/sqlite/list and downloads.
	FileName string `json:"file_name"`
	// Version is the release version the pack belongs to.
	Version string `json:"version"`
	// Size is the materialised file size in bytes.
	Size int64 `json:"size"`
	// SHA256 is the hex-encoded checksum of the pack bytes.
	SHA256 string `json:"sha256"`
	// path is the absolute path of the immutable materialised pack file.
	path string
}

// Path returns the absolute path of the pack file inside the snapshot.
func (p *Pack) Path() string { return p.path }

// Language is the complete immutable read model for one language.
type Language struct {
	Code      string              `json:"code"`
	Name      string              `json:"language_name,omitempty"`
	DataTypes []string            `json:"data_types"`
	Versions  map[string]string   `json:"versions"`
	UpdatedAt string              `json:"updated_at"`
	Data      map[string]DataType `json:"data,omitempty"`
	Stats     Stats               `json:"stats"`
	Pack      *Pack               `json:"pack,omitempty"`
}

// Snapshot is an immutable, fully consistent published release. All fields
// are treated as read-only after the snapshot is handed to readers.
type Snapshot struct {
	// Version is the release version label.
	Version string `json:"version"`
	// Sequence is the monotonic publication number assigned by the Store.
	Sequence uint64 `json:"sequence"`
	// Fingerprint identifies the exact release content (used for idempotent replays).
	Fingerprint string `json:"fingerprint,omitempty"`
	// PublishedAt is when the snapshot was committed.
	PublishedAt time.Time `json:"published_at"`
	// Dir is the generation directory containing the sqlite/ pack directory.
	Dir string `json:"dir,omitempty"`

	// Languages is sorted by canonical Code.
	Languages []*Language `json:"languages"`
	// Packs is sorted by FileName.
	Packs []*Pack `json:"packs"`

	languageByCode map[string]*Language
	packByName     map[string]*Pack // key: lower-cased file name
}

// Codes returns the canonical language codes in list order.
func (s *Snapshot) Codes() []string {
	codes := make([]string, 0, len(s.Languages))
	for _, lang := range s.Languages {
		codes = append(codes, lang.Code)
	}
	return codes
}

// Language returns the language for a code, matching case-insensitively.
// The returned pointer is part of the immutable snapshot and must not be mutated.
func (s *Snapshot) Language(code string) (*Language, bool) {
	canonical, ok := NormalizeCode(code)
	if !ok {
		return nil, false
	}
	lang, ok := s.languageByCode[canonical]
	return lang, ok
}

// PackNames returns the exposed pack file names in sorted order. Every name
// is unique within a snapshot, so repeated publications never produce
// duplicate list entries.
func (s *Snapshot) PackNames() []string {
	names := make([]string, 0, len(s.Packs))
	for _, pack := range s.Packs {
		names = append(names, pack.FileName)
	}
	return names
}

// PackByFileName returns the pack for a download request, matching the file
// name case-insensitively and ignoring any directory component.
func (s *Snapshot) PackByFileName(requestedName string) (*Pack, bool) {
	base := strings.ToLower(filepath.Base(strings.TrimSpace(requestedName)))
	if pack, ok := s.packByName[base]; ok {
		return pack, true
	}
	// Fall back to language-code correspondence for unconventional names.
	if code, ok := CodeFromPackFileName(base); ok {
		if lang, ok := s.languageByCode[code]; ok && lang.Pack != nil {
			return lang.Pack, true
		}
	}
	return nil, false
}

// HasLanguage reports whether the snapshot publishes the given code
// (case-insensitive).
func (s *Snapshot) HasLanguage(code string) bool {
	_, ok := s.Language(code)
	return ok
}

// MARK: Store

// PublishHooks provides optional instrumentation and deterministic test
// gates. The zero value is ready to use.
type PublishHooks struct {
	// BeforeCommit is called after the release has been fully staged and
	// validated and immediately before the atomic pointer swap. A non-nil
	// error aborts the publication and rolls the staging directory back.
	BeforeCommit func(snap *Snapshot) error
}

// Store owns the snapshot root directory and the active snapshot pointer.
// A Store is safe for concurrent use: reads load the atomic pointer and
// publications are serialised by an internal mutex. Readers that need the
// snapshot's files (for example a SQLite download) should hold an Acquire
// lease; old generation directories are only removed after all such leases
// have been released, so an in-flight read always completes against a
// complete snapshot.
type Store struct {
	root string

	publishMu sync.Mutex
	// readMu fences generation cleanup against in-flight readers. Acquire
	// holds the read lock for the lifetime of a request; cleanup takes the
	// write lock after the pointer swap, which waits for existing readers
	// and blocks new ones until the old generation is removed.
	readMu   sync.RWMutex
	current  atomic.Pointer[Snapshot]
	sequence atomic.Uint64

	// Hooks are invoked while holding publishMu. They are intended for
	// tests and operational instrumentation.
	Hooks PublishHooks
}

// NewStore creates a Store rooted at root. The root and its subdirectories
// are created lazily by Publish, so constructing a Store never touches disk.
func NewStore(root string) *Store {
	return &Store{root: root}
}

// Root returns the store root directory.
func (s *Store) Root() string { return s.root }

// Current returns the active snapshot, or nil before the first successful
// publication. Every call returns a complete, immutable snapshot. It does
// not pin the snapshot's files; callers that serve files across a request
// should use Acquire.
func (s *Store) Current() *Snapshot { return s.current.Load() }

// Acquire returns the active snapshot together with a release function that
// must be called when the request is finished (typically via defer). While
// the lease is held, the snapshot's generation directory is guaranteed not
// to be removed by a concurrent publication cleanup. If no snapshot is
// active it returns nil and a no-op release.
func (s *Store) Acquire() (*Snapshot, func()) {
	s.readMu.RLock()
	snap := s.current.Load()
	if snap == nil {
		s.readMu.RUnlock()
		return nil, func() {}
	}
	return snap, s.readMu.RUnlock
}

// ActiveVersion returns the version and sequence of the active snapshot.
// The boolean is false when no snapshot has been published.
func (s *Store) ActiveVersion() (version string, sequence uint64, ok bool) {
	snap := s.current.Load()
	if snap == nil {
		return "", 0, false
	}
	return snap.Version, snap.Sequence, true
}

// Publish validates, stages and atomically commits a release. On success it
// returns the new active snapshot. If the exact same version and content is
// already active, the call is idempotent and returns the existing snapshot
// without creating generation directories or list entries.
//
// On validation, staging, cancellation or commit failure the active snapshot
// is unchanged and all staging artifacts are removed; the returned error
// wraps the cause (and may wrap context.Canceled / context.DeadlineExceeded).
func (s *Store) Publish(ctx context.Context, rel Release) (*Snapshot, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	// Validate and compute the content fingerprint before touching disk.
	prepared, fp, err := prepareRelease(rel)
	if err != nil {
		return nil, err
	}
	version := strings.TrimSpace(rel.Version)

	// Fast idempotent replay: identical version and content already active.
	if cur := s.current.Load(); cur != nil && cur.Version == version && cur.Fingerprint == fp {
		log.Printf("release: version %q already active with identical content; reusing snapshot #%d", version, cur.Sequence)
		return cur, nil
	}

	s.publishMu.Lock()
	defer s.publishMu.Unlock()

	// Re-check under the lock: a concurrent publish may have committed the
	// same release while we were waiting.
	if cur := s.current.Load(); cur != nil && cur.Version == version && cur.Fingerprint == fp {
		return cur, nil
	}

	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("release publish cancelled before staging: %w", err)
	}

	// Ensure the staging root exists and sweep directories left by crashed
	// or aborted earlier attempts.
	stagingRoot := filepath.Join(s.root, stagingDir)
	if err := os.MkdirAll(stagingRoot, 0o755); err != nil {
		return nil, fmt.Errorf("release: create staging root: %w", err)
	}
	s.sweepStaging()

	seq := s.sequence.Add(1)
	stageDir, err := os.MkdirTemp(stagingRoot, "publish-*")
	if err != nil {
		return nil, fmt.Errorf("release: create staging directory: %w", err)
	}

	committed := false
	defer func() {
		if !committed {
			if rmErr := os.RemoveAll(stageDir); rmErr != nil {
				log.Printf("release: warning: failed to remove staging directory %s: %v", stageDir, rmErr)
			}
		}
	}()

	packDir := filepath.Join(stageDir, packSubdir)
	if err := os.MkdirAll(packDir, 0o755); err != nil {
		return nil, fmt.Errorf("release: create pack directory: %w", err)
	}

	snap := &Snapshot{
		Version:     strings.TrimSpace(rel.Version),
		Sequence:    seq,
		Fingerprint: fp,
		Languages:   make([]*Language, 0, len(prepared)),
		Packs:       make([]*Pack, 0, len(prepared)),
	}
	snap.languageByCode = make(map[string]*Language, len(prepared))
	snap.packByName = make(map[string]*Pack, len(prepared))

	for _, lr := range prepared {
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("release publish cancelled while staging %s: %w", lr.Code, err)
		}

		lang := &Language{
			Code:      lr.Code,
			Name:      lr.Name,
			DataTypes: slices.Clone(lr.DataTypes),
			Versions:  mapsClone(lr.Versions),
			UpdatedAt: lr.UpdatedAt,
			Data:      cloneDataMap(lr.Data),
			Stats:     lr.Stats,
		}

		source := lr.Pack
		fileName := source.FileName
		dstPath := filepath.Join(packDir, fileName)

		size, checksum, copyErr := copyPackSource(ctx, source, dstPath)
		if copyErr != nil {
			return nil, fmt.Errorf("release: stage pack for %s (%s): %w", lr.Code, fileName, copyErr)
		}

		pack := &Pack{
			Code:     lr.Code,
			FileName: fileName,
			Version:  snap.Version,
			Size:     size,
			SHA256:   checksum,
			path:     dstPath,
		}
		lang.Pack = pack

		snap.Languages = append(snap.Languages, lang)
		snap.Packs = append(snap.Packs, pack)
		snap.languageByCode[lang.Code] = lang
		snap.packByName[strings.ToLower(fileName)] = pack
	}

	// Deterministic ordering for consumers and tests.
	sort.Slice(snap.Languages, func(i, j int) bool { return snap.Languages[i].Code < snap.Languages[j].Code })
	sort.Slice(snap.Packs, func(i, j int) bool { return snap.Packs[i].FileName < snap.Packs[j].FileName })

	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("release publish cancelled before commit: %w", err)
	}

	if s.Hooks.BeforeCommit != nil {
		if err := s.Hooks.BeforeCommit(snap); err != nil {
			return nil, fmt.Errorf("release: commit hook rejected snapshot #%d: %w", seq, err)
		}
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("release publish cancelled at commit: %w", err)
		}
	}

	// Atomically move the staged generation into the generations directory.
	genName := fmt.Sprintf("%06d-%s", seq, slugify(snap.Version))
	genDir := filepath.Join(s.root, generationsDir, genName)
	if err := os.MkdirAll(filepath.Join(s.root, generationsDir), 0o755); err != nil {
		return nil, fmt.Errorf("release: create generations root: %w", err)
	}
	if err := os.Rename(stageDir, genDir); err != nil {
		return nil, fmt.Errorf("release: move staging into generations: %w", err)
	}

	// Rewrite pack paths to their final generation location.
	finalPackDir := filepath.Join(genDir, packSubdir)
	for _, pack := range snap.Packs {
		pack.path = filepath.Join(finalPackDir, pack.FileName)
	}
	snap.Dir = genDir
	snap.PublishedAt = time.Now()

	// The single linearisation point: readers atomically switch from the old
	// complete snapshot to the new complete snapshot.
	s.current.Store(snap)
	committed = true

	log.Printf("release: published snapshot #%d version %q with %d language(s) and %d pack(s) at %s",
		seq, snap.Version, len(snap.Languages), len(snap.Packs), genDir)

	// Clean up previous generations and abandoned staging artifacts. The
	// active generation is always retained. The write fence waits for every
	// in-flight Acquire lease (which may still be serving an old snapshot's
	// pack file) to finish and blocks new leases while old generations are
	// removed, so readers never observe a complete snapshot whose files were
	// deleted underneath them.
	s.readMu.Lock()
	s.cleanupOldGenerations(genDir)
	s.readMu.Unlock()
	s.sweepStaging()

	return snap, nil
}

// cleanupOldGenerations removes every generation directory except activeDir.
// Removal is retried briefly to tolerate transient Windows file sharing.
func (s *Store) cleanupOldGenerations(activeDir string) {
	genRoot := filepath.Join(s.root, generationsDir)
	entries, err := os.ReadDir(genRoot)
	if err != nil {
		if !os.IsNotExist(err) {
			log.Printf("release: warning: cannot read generations directory %s: %v", genRoot, err)
		}
		return
	}

	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		dir := filepath.Join(genRoot, entry.Name())
		if filepath.Clean(dir) == filepath.Clean(activeDir) {
			continue
		}
		if err := removeAllWithRetry(dir, 3, 25*time.Millisecond); err != nil {
			log.Printf("release: warning: failed to remove old generation %s: %v", dir, err)
		}
	}
}

// sweepStaging removes leftover entries in the staging directory. Under the
// publish mutex this only touches directories from crashed earlier attempts;
// the current attempt's directory has already been renamed on success or
// removed by the failure defer.
func (s *Store) sweepStaging() {
	stagingRoot := filepath.Join(s.root, stagingDir)
	entries, err := os.ReadDir(stagingRoot)
	if err != nil {
		return
	}
	for _, entry := range entries {
		dir := filepath.Join(stagingRoot, entry.Name())
		if err := removeAllWithRetry(dir, 2, 10*time.Millisecond); err != nil {
			log.Printf("release: warning: failed to sweep staging entry %s: %v", dir, err)
		}
	}
}

// removeAllWithRetry removes path, retrying on failure.
func removeAllWithRetry(path string, attempts int, delay time.Duration) error {
	var lastErr error
	for i := 0; i < attempts; i++ {
		lastErr = os.RemoveAll(path)
		if lastErr == nil {
			return nil
		}
		time.Sleep(delay)
	}
	return lastErr
}

// MARK: Default Store

// defaultStore is the process-wide store used by the HTTP handlers when no
// explicit provider has been installed.
var defaultStore atomic.Pointer[Store]

// Default returns the process-wide release store. It never creates directories
// until a publication is attempted.
func Default() *Store {
	if store := defaultStore.Load(); store != nil {
		return store
	}
	store := NewStore(defaultRoot())
	defaultStore.CompareAndSwap(nil, store)
	return defaultStore.Load()
}

// SetDefault replaces the process-wide store. It is intended for application
// wiring and tests that want an isolated temporary root.
func SetDefault(store *Store) {
	defaultStore.Store(store)
}

// defaultRoot resolves the default snapshot root from SCRIBE_RELEASE_DIR or
// the hidden .scribe-release directory at the working directory root. It is
// intentionally outside the web-served packs directory so snapshot internals
// are not exposed by the generic packs file server.
func defaultRoot() string {
	if dir := strings.TrimSpace(os.Getenv("SCRIBE_RELEASE_DIR")); dir != "" {
		return dir
	}
	return filepath.Join(".", ".scribe-release")
}

// MARK: Validation and Preparation

const (
	stagingDir     = "staging"
	generationsDir = "generations"
	packSubdir     = "sqlite"
)

var dataTypeNameRegexp = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)

// preparedLanguage is the validated, canonicalised form of a LanguageRelease.
type preparedLanguage struct {
	Code      string
	Name      string
	DataTypes []string
	Versions  map[string]string
	UpdatedAt string
	Data      map[string]DataType
	Stats     Stats
	Pack      *PackSource
}

// prepareRelease validates the candidate and returns canonicalised languages
// sorted by code plus a deterministic content fingerprint.
func prepareRelease(rel Release) ([]preparedLanguage, string, error) {
	version := strings.TrimSpace(rel.Version)
	if version == "" {
		return nil, "", fmt.Errorf("%w: version is required", ErrInvalidRelease)
	}
	if len(rel.Languages) == 0 {
		return nil, "", fmt.Errorf("%w: release %q contains no languages", ErrInvalidRelease, version)
	}

	prepared := make([]preparedLanguage, 0, len(rel.Languages))
	seenCodes := make(map[string]bool, len(rel.Languages))
	seenPackFiles := make(map[string]bool, len(rel.Languages))

	for i, lr := range rel.Languages {
		code, ok := NormalizeCode(lr.Code)
		if !ok {
			return nil, "", fmt.Errorf("%w: language #%d has invalid code %q (want two ASCII letters)", ErrInvalidRelease, i+1, lr.Code)
		}
		if seenCodes[code] {
			return nil, "", fmt.Errorf("%w: duplicate language code %q in release %q", ErrInvalidRelease, code, version)
		}
		seenCodes[code] = true

		if len(lr.DataTypes) == 0 {
			return nil, "", fmt.Errorf("%w: language %s has no data types", ErrInvalidRelease, code)
		}

		dataTypes := make([]string, 0, len(lr.DataTypes))
		seenTypes := make(map[string]bool, len(lr.DataTypes))
		for _, dt := range lr.DataTypes {
			dt = strings.ToLower(strings.TrimSpace(dt))
			if !dataTypeNameRegexp.MatchString(dt) {
				return nil, "", fmt.Errorf("%w: language %s has invalid data type %q", ErrInvalidRelease, code, dt)
			}
			if seenTypes[dt] {
				continue
			}
			seenTypes[dt] = true
			dataTypes = append(dataTypes, dt)
		}
		sort.Strings(dataTypes)

		if lr.Pack == nil {
			return nil, "", fmt.Errorf("%w: language %s is missing its SQLite pack", ErrInvalidRelease, code)
		}

		pack := *lr.Pack // copy so normalisation does not mutate the caller's value
		packCode := code
		if strings.TrimSpace(pack.Code) != "" {
			normalisedPackCode, ok := NormalizeCode(pack.Code)
			if !ok {
				return nil, "", fmt.Errorf("%w: pack for language %s has invalid code %q", ErrInvalidRelease, code, pack.Code)
			}
			packCode = normalisedPackCode
		}
		if packCode != code {
			return nil, "", fmt.Errorf("%w: pack code %q does not match language code %q", ErrInvalidRelease, packCode, code)
		}

		fileName := strings.TrimSpace(pack.FileName)
		if fileName == "" {
			fileName = PackFileNameForCode(code)
		}
		if filepath.Base(fileName) != fileName || strings.ContainsAny(fileName, `/\`) || fileName == "." || fileName == ".." {
			return nil, "", fmt.Errorf("%w: pack file name %q is not a safe basename", ErrInvalidRelease, pack.FileName)
		}
		if !strings.HasSuffix(strings.ToLower(fileName), ".sqlite") {
			return nil, "", fmt.Errorf("%w: pack file name %q must end with .sqlite", ErrInvalidRelease, fileName)
		}
		if strings.Contains(fileName, "..") {
			return nil, "", fmt.Errorf("%w: pack file name %q must not contain parent references", ErrInvalidRelease, fileName)
		}
		lowerName := strings.ToLower(fileName)
		if seenPackFiles[lowerName] {
			return nil, "", fmt.Errorf("%w: duplicate pack file name %q in release %q", ErrInvalidRelease, fileName, version)
		}
		seenPackFiles[lowerName] = true
		pack.FileName = fileName
		pack.Code = code

		if pack.Path == "" && len(pack.Content) == 0 {
			return nil, "", fmt.Errorf("%w: pack for %s must provide Path or Content", ErrInvalidRelease, code)
		}

		prepared = append(prepared, preparedLanguage{
			Code:      code,
			Name:      strings.TrimSpace(lr.Name),
			DataTypes: dataTypes,
			Versions:  mapsClone(lr.Versions),
			UpdatedAt: strings.TrimSpace(lr.UpdatedAt),
			Data:      cloneDataMap(lr.Data),
			Stats:     lr.Stats,
			Pack:      &pack,
		})
	}

	sort.Slice(prepared, func(i, j int) bool { return prepared[i].Code < prepared[j].Code })

	fp, err := fingerprint(version, prepared)
	if err != nil {
		return nil, "", err
	}
	return prepared, fp, nil
}

// fingerprint computes a stable content hash for idempotent replay detection.
// Pack source bytes are hashed as part of the fingerprint so identical
// version labels with changed pack content are not treated as replays.
func fingerprint(version string, languages []preparedLanguage) (string, error) {
	type packFP struct {
		FileName   string `json:"file_name"`
		Size       int64  `json:"size"`
		SHA256     string `json:"sha256"`
		SourceKind string `json:"source_kind"`
	}
	type langFP struct {
		Code      string              `json:"code"`
		Name      string              `json:"name"`
		DataTypes []string            `json:"data_types"`
		Versions  map[string]string   `json:"versions"`
		UpdatedAt string              `json:"updated_at"`
		Data      map[string]DataType `json:"data"`
		Stats     Stats               `json:"stats"`
		Pack      packFP              `json:"pack"`
	}

	out := struct {
		Version   string   `json:"version"`
		Languages []langFP `json:"languages"`
	}{Version: version, Languages: make([]langFP, 0, len(languages))}

	for _, lr := range languages {
		size, sum, kind, err := hashPackSource(lr.Pack)
		if err != nil {
			return "", fmt.Errorf("release: fingerprint pack for %s: %w", lr.Code, err)
		}
		out.Languages = append(out.Languages, langFP{
			Code:      lr.Code,
			Name:      lr.Name,
			DataTypes: lr.DataTypes,
			Versions:  lr.Versions,
			UpdatedAt: lr.UpdatedAt,
			Data:      lr.Data,
			Stats:     lr.Stats,
			Pack:      packFP{FileName: lr.Pack.FileName, Size: size, SHA256: sum, SourceKind: kind},
		})
	}

	encoded, err := json.Marshal(out)
	if err != nil {
		return "", fmt.Errorf("release: fingerprint marshal: %w", err)
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:]), nil
}

// hashPackSource returns the size and SHA-256 of a pack source without
// copying it.
func hashPackSource(source *PackSource) (int64, string, string, error) {
	if len(source.Content) > 0 {
		sum := sha256.Sum256(source.Content)
		return int64(len(source.Content)), hex.EncodeToString(sum[:]), "content", nil
	}

	file, err := os.Open(source.Path)
	if err != nil {
		return 0, "", "", err
	}
	defer file.Close()

	info, err := file.Stat()
	if err != nil {
		return 0, "", "", err
	}
	hash := sha256.New()
	if _, err := io.Copy(hash, file); err != nil {
		return 0, "", "", err
	}
	return info.Size(), hex.EncodeToString(hash.Sum(nil)), "path", nil
}

// copyPackSource streams a pack source into dstPath, honouring ctx
// cancellation and returning the byte count and SHA-256 of the written file.
func copyPackSource(ctx context.Context, source *PackSource, dstPath string) (int64, string, error) {
	var reader io.Reader
	var closer io.Closer

	if len(source.Content) > 0 {
		reader = bytes.NewReader(source.Content)
	} else {
		file, err := os.Open(source.Path)
		if err != nil {
			return 0, "", err
		}
		reader = file
		closer = file
	}
	if closer != nil {
		defer closer.Close()
	}

	if err := ctx.Err(); err != nil {
		return 0, "", err
	}

	if err := os.MkdirAll(filepath.Dir(dstPath), 0o755); err != nil {
		return 0, "", err
	}

	out, err := os.OpenFile(dstPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return 0, "", err
	}

	hash := sha256.New()
	cancellable := &contextReader{ctx: ctx, reader: io.TeeReader(reader, hash)}
	n, copyErr := io.CopyBuffer(out, cancellable, make([]byte, 32*1024))
	closeErr := out.Close()
	if copyErr != nil {
		return 0, "", copyErr
	}
	if closeErr != nil {
		return 0, "", closeErr
	}
	return n, hex.EncodeToString(hash.Sum(nil)), nil
}

// contextReader returns the context error before each Read so a cancelled
// publish aborts an in-flight pack copy promptly.
type contextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r *contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.reader.Read(p)
}

// MARK: Helpers

func mapsClone(in map[string]string) map[string]string {
	if in == nil {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func cloneDataMap(in map[string]DataType) map[string]DataType {
	if in == nil {
		return nil
	}
	out := make(map[string]DataType, len(in))
	for k, section := range in {
		cloned := section
		if section.Schema != nil {
			cloned.Schema = mapsClone(section.Schema)
		}
		if section.Rows != nil {
			cloned.Rows = make([]map[string]any, len(section.Rows))
			for i, row := range section.Rows {
				rowCopy := make(map[string]any, len(row))
				for key, value := range row {
					rowCopy[key] = value
				}
				cloned.Rows[i] = rowCopy
			}
		}
		out[k] = cloned
	}
	return out
}

// slugify turns a version label into a safe directory name component.
func slugify(version string) string {
	lower := strings.ToLower(strings.TrimSpace(version))
	var b strings.Builder
	prevDash := false
	for _, r := range lower {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9':
			b.WriteRune(r)
			prevDash = false
		case r == '.', r == '-', r == '_':
			if !prevDash {
				b.WriteRune('-')
				prevDash = true
			}
		default:
			if !prevDash {
				b.WriteRune('-')
				prevDash = true
			}
		}
	}
	slug := strings.Trim(b.String(), "-")
	if slug == "" {
		slug = "release"
	}
	if len(slug) > 64 {
		slug = slug[:64]
	}
	return slug
}
