/*
File:    helpers_io.go
Version: 1.5.0
Last Updated: 30-Nov-2026 08:00 CET

Description:
  Shared atomic disk-I/O, JSON, and gob serialization helpers for sdproxy.

Changes:
  1.5.0 - [OPTIMIZE/DEDUP] Unified `atomicWrite` and `atomicWriteBuf` behind
          `atomicWriteFile`, and added `loadJSONFile` and `saveJSONAtomic` to
          remove repeated JSON persistence boilerplate across subsystems.
  1.4.0 - [FIX] Enabled binary cache corruption warnings in `loadASNBinCache`
          when `logSystem` or `logIdentity` is active.
  1.3.0 - [FIX] Replaced generic `loadGob` and `saveGob` declarations with
          bracket-free `loadGobInto` and `saveGob`.
  1.2.0 - [FIX] Added `loadCompiledPolicyGob` non-generic helper.
  1.1.0 - [SECURITY/FIX] Unique temp-file creation via `os.CreateTemp`.
  1.0.0 - Initial extraction.
*/

package main

import (
	"bufio"
	"encoding/gob"
	"encoding/json"
	"log"
	"net/netip"
	"os"
	"path/filepath"
)

func syncDirForFile(filePath string) {
	if d, err := os.Open(filepath.Dir(filePath)); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
}

func atomicWriteFile(path string, perm os.FileMode, fn func(*os.File) error) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}

	f, err := os.CreateTemp(dir, filepath.Base(path)+".*.tmp")
	if err != nil {
		return err
	}
	tmp := f.Name()

	fail := func(e error) error {
		_ = f.Close()
		_ = os.Remove(tmp)
		return e
	}

	if err := fn(f); err != nil {
		return fail(err)
	}
	if err := f.Sync(); err != nil {
		return fail(err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Chmod(tmp, perm); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	syncDirForFile(path)
	return nil
}

func atomicWrite(path string, data []byte, perm os.FileMode) error {
	return atomicWriteFile(path, perm, func(f *os.File) error {
		_, err := f.Write(data)
		return err
	})
}

func atomicWriteBuf(path string, perm os.FileMode, fn func(*bufio.Writer) error) error {
	return atomicWriteFile(path, perm, func(f *os.File) error {
		bw := bufio.NewWriterSize(f, 64*1024)
		if err := fn(bw); err != nil {
			return err
		}
		return bw.Flush()
	})
}

func loadJSONFile(path string, dst any) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, dst)
}

func saveJSONAtomic(path string, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return atomicWrite(path, b, 0644)
}

func loadGobInto(path string, dst any) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return gob.NewDecoder(bufio.NewReaderSize(f, 64*1024)).Decode(dst)
}

func loadCompiledPolicyGob(path string) (CompiledPolicy, error) {
	var v CompiledPolicy
	err := loadGobInto(path, &v)
	return v, err
}

func saveGob(path string, v any) error {
	return atomicWriteBuf(path, 0644, func(bw *bufio.Writer) error {
		return gob.NewEncoder(bw).Encode(v)
	})
}

func loadASNBinCache(path string) ([]AsnRange, bool) {
	var gobParsed []AsnRangeGob
	if err := loadGobInto(path, &gobParsed); err != nil {
		if (logIdentity || logSystem) && !os.IsNotExist(err) {
			log.Printf("[IDENTITY-ASN] WARNING: binary cache unusable (%s): %v — may be corrupt or from an older version",
				filepath.Base(path), err)
		}
		return nil, false
	}

	out := make([]AsnRange, 0, len(gobParsed))
	for _, g := range gobParsed {
		start, err1 := netip.ParseAddr(g.Start)
		end, err2 := netip.ParseAddr(g.End)
		if err1 == nil && err2 == nil {
			out = append(out, AsnRange{
				Start: start, End: end,
				ASN: g.ASN, Name: g.Name, Country: g.Country,
			})
		}
	}
	return out, true
}

func saveASNBinCache(path string, ranges []AsnRange) error {
	g := make([]AsnRangeGob, 0, len(ranges))
	for _, p := range ranges {
		g = append(g, AsnRangeGob{
			Start: p.Start.String(), End: p.End.String(),
			ASN: p.ASN, Name: p.Name, Country: p.Country,
		})
	}
	return saveGob(path, g)
}
