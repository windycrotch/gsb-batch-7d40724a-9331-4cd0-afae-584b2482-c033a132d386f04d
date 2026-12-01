package openapi

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	filehelpers "github.com/turbot/go-kit/files"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
)

// resolveSourceFiles lists the files matched by a configured source path.
//
// Local paths are resolved by the plugin itself: the SDK getter relies on
// go-kit glob matching, which assumes forward-slash paths and mis-handles
// Windows paths (it panics on wildcard sources and matches nothing when
// paths contain backslashes). Remote sources (git, S3, HTTP) are delegated
// to the SDK getter, which downloads them locally before matching.
func resolveSourceFiles(ctx context.Context, d *plugin.QueryData, source string) ([]string, error) {
	files, isLocal, err := localSourceFiles(source)
	if err != nil {
		return nil, err
	}
	if isLocal {
		return files, nil
	}
	return d.GetSourceFiles(source)
}

// localSourceFiles resolves a local file, directory or glob pattern to the
// list of matching paths. The second return value reports whether the source
// referred to a local path at all; if not, the caller should treat it as a
// remote source.
func localSourceFiles(source string) ([]string, bool, error) {
	if source == "" {
		return nil, true, errors.New("source cannot be empty")
	}

	// resolve ~ and make the path absolute
	absSource, err := filehelpers.Tildefy(source)
	if err != nil {
		return nil, true, err
	}

	if !hasGlobMeta(absSource) {
		switch {
		case filehelpers.FileExists(absSource):
			// a single file
			return []string{absSource}, true, nil
		case filehelpers.DirectoryExists(absSource):
			// a directory - match its direct children, mirroring the SDK
			// getter behaviour for plain directory sources
			entries, err := os.ReadDir(absSource)
			if err != nil {
				return nil, true, err
			}
			var files []string
			for _, e := range entries {
				files = append(files, filepath.Join(absSource, e.Name()))
			}
			return files, true, nil
		default:
			// does not exist locally - may be a remote source
			return nil, false, nil
		}
	}

	// glob pattern - find the root directory (the portion before the first
	// segment containing glob meta characters)
	root := globRoot(absSource)
	if !filehelpers.DirectoryExists(root) {
		// the pattern root does not exist locally - may be a remote source
		return nil, false, nil
	}

	// Walk the root and match with the same matcher the SDK uses, but with
	// slash-normalised paths so it behaves the same on all platforms.
	pattern := filepath.ToSlash(absSource)
	var matches []string
	err = filepath.WalkDir(root, func(p string, _ fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if filehelpers.Match(pattern, filepath.ToSlash(p)) {
			matches = append(matches, p)
		}
		return nil
	})
	if err != nil {
		return nil, true, err
	}
	return matches, true, nil
}

func hasGlobMeta(path string) bool {
	return strings.ContainsAny(path, "*?[")
}

// globRoot returns the directory portion of a glob pattern up to (but not
// including) the first segment containing glob meta characters.
func globRoot(pattern string) string {
	sep := string(os.PathSeparator)
	segments := strings.Split(pattern, sep)
	for i, s := range segments {
		if hasGlobMeta(s) {
			if i == 0 {
				return sep
			}
			return strings.Join(segments[:i], sep)
		}
	}
	return pattern
}
