// SPDX-License-Identifier: GPL-3.0-or-later

package release

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSlugify(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		input string
		want  string
	}{
		{"date version", "2026.11.02", "2026-11-02"},
		{"spaces and punctuation", "English Release v2!", "english-release-v2"},
		{"underscores and dashes", "v1_0-rc.1", "v1-0-rc-1"},
		{"only punctuation falls back", "!!!", "release"},
		{"empty falls back", "   ", "release"},
		{"unicode letters become separators", "français", "fran-ais"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := slugify(tc.input)
			assert.Equal(t, tc.want, got)
			assert.LessOrEqual(t, len(got), 64)
		})
	}

	long := slugify(strings.Repeat("a", 200))
	assert.Len(t, long, 64)
}

func TestDefaultRootEnv(t *testing.T) {
	// t.Setenv restores the previous value after the test.
	t.Setenv("SCRIBE_RELEASE_DIR", `D:\custom\scribe-release`)
	assert.Equal(t, `D:\custom\scribe-release`, defaultRoot())

	t.Setenv("SCRIBE_RELEASE_DIR", "   ")
	assert.Equal(t, filepath.Join(".", ".scribe-release"), defaultRoot())

	t.Setenv("SCRIBE_RELEASE_DIR", "")
	assert.Equal(t, filepath.Join(".", ".scribe-release"), defaultRoot())
}

func TestRemoveAllWithRetry(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "pack.sqlite"), []byte("x"), 0o644))
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "sub"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "sub", "y"), []byte("y"), 0o644))

	require.NoError(t, removeAllWithRetry(dir, 3, time.Millisecond))
	_, err := os.Stat(dir)
	assert.True(t, os.IsNotExist(err))

	// Removing an already-missing path is not an error.
	assert.NoError(t, removeAllWithRetry(dir, 1, time.Millisecond))
}

func TestContextReader(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	reader := &contextReader{ctx: ctx, reader: strings.NewReader("hello")}

	buf := make([]byte, 3)
	n, err := reader.Read(buf)
	require.NoError(t, err)
	assert.Equal(t, 3, n)
	assert.Equal(t, "hel", string(buf))

	cancel()
	_, err = reader.Read(buf)
	assert.ErrorIs(t, err, context.Canceled)
}

func TestMapsCloneAndDataClone(t *testing.T) {
	t.Parallel()

	src := map[string]string{"a": "1"}
	cloned := mapsClone(src)
	cloned["a"] = "changed"
	assert.Equal(t, "1", src["a"])

	data := map[string]DataType{
		"nouns": {
			Schema: map[string]string{"singular": "string"},
			Rows:   []map[string]any{{"singular": "cat"}},
		},
	}
	clonedData := cloneDataMap(data)
	clonedData["nouns"].Schema["singular"] = "int"
	clonedData["nouns"].Rows[0]["singular"] = "dog"
	assert.Equal(t, "string", data["nouns"].Schema["singular"])
	assert.Equal(t, "cat", data["nouns"].Rows[0]["singular"])

	assert.Nil(t, mapsClone(nil))
	assert.Nil(t, cloneDataMap(nil))
}
