// Package secrets stores per-tenant secret values on a central server.
// Tenant configs keep only "${NAME}" references; the values live here, under
// {dataDir}/env/{tenant}.json, and are resolved when a tenant config is
// loaded. Values are never written into tenant configs or served by the API.
package secrets

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"unicode/utf8"
)

// MaxValueBytes caps a single secret value.
const MaxValueBytes = 1 << 16 // 64 KiB

// ErrNotUTF8 rejects values that aren't valid UTF-8: they would corrupt the
// JSON store and the configs the values are resolved into.
var ErrNotUTF8 = errors.New("secret value must be valid UTF-8")

// tenantRe mirrors the tenant ids the CLI generates; anything else would be
// a path-traversal risk because the id becomes a file name.
var tenantRe = regexp.MustCompile(`^[a-z0-9_]{1,64}$`)

// nameRe mirrors envref.NameRe: secrets are referenced as ${NAME}.
var nameRe = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

// Store keeps each tenant's secrets in one JSON file under dir.
type Store struct {
	dir string
}

// New returns the store rooted at the server's data directory.
func New(dataDir string) *Store {
	return &Store{dir: filepath.Join(dataDir, "env")}
}

func (s *Store) path(tenant string) (string, error) {
	if !tenantRe.MatchString(tenant) {
		return "", fmt.Errorf("invalid tenant id %q", tenant)
	}
	return filepath.Join(s.dir, tenant+".json"), nil
}

// Values returns the tenant's name→value map, empty when none are set.
func (s *Store) Values(tenant string) (map[string]string, error) {
	path, err := s.path(tenant)
	if err != nil {
		return nil, err
	}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return map[string]string{}, nil
	}
	if err != nil {
		return nil, err
	}
	vals := map[string]string{}
	if err := json.Unmarshal(data, &vals); err != nil {
		return nil, fmt.Errorf("parse secrets for %s: %w", tenant, err)
	}
	return vals, nil
}

// Names lists the tenant's secret names, sorted; values stay in the store.
func (s *Store) Names(tenant string) ([]string, error) {
	vals, err := s.Values(tenant)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(vals))
	for n := range vals {
		names = append(names, n)
	}
	sort.Strings(names)
	return names, nil
}

// Set stores or replaces one secret value.
func (s *Store) Set(tenant, name, value string) error {
	if !nameRe.MatchString(name) {
		return fmt.Errorf("invalid secret name %q", name)
	}
	if !utf8.ValidString(value) {
		return ErrNotUTF8
	}
	if len(value) > MaxValueBytes {
		return fmt.Errorf("secret value exceeds %d bytes", MaxValueBytes)
	}
	vals, err := s.Values(tenant)
	if err != nil {
		return err
	}
	vals[name] = value
	return s.write(tenant, vals)
}

// Unset deletes one secret; a missing name is not an error.
func (s *Store) Unset(tenant, name string) error {
	vals, err := s.Values(tenant)
	if err != nil {
		return err
	}
	if _, ok := vals[name]; !ok {
		return nil
	}
	delete(vals, name)
	return s.write(tenant, vals)
}

// Remove deletes all of the tenant's secrets; a missing file is not an error.
func (s *Store) Remove(tenant string) error {
	path, err := s.path(tenant)
	if err != nil {
		return err
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func (s *Store) write(tenant string, vals map[string]string) error {
	path, err := s.path(tenant)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(s.dir, 0o700); err != nil {
		return err
	}
	data, err := json.MarshalIndent(vals, "", "  ")
	if err != nil {
		return err
	}
	// Write via a temp file so a crash can't leave a half-written store.
	tmp, err := os.CreateTemp(s.dir, ".tmp-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}
