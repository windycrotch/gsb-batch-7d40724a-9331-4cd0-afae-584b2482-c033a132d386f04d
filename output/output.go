package output

import (
	"context"
	"encoding/csv"
	"fmt"
	"os"
	"sort"
	"sync"

	"github.com/chainbound/apollo/db"
	"github.com/chainbound/apollo/generate"
	"github.com/chainbound/apollo/log"
	"github.com/chainbound/apollo/types"
	"github.com/rs/zerolog"
	"github.com/zclconf/go-cty/cty"
)

type OutputHandler struct {
	stdout bool
	csv    *CsvHandler
	db     *db.DB
	// tables keeps track of which tables have been created
	tables map[string]bool
	logger zerolog.Logger

	// mu protects tables, files and seen from concurrent writers. All result
	// handling goes through HandleResult, which holds this lock, so output
	// stays consistent across retries and the backfill -> realtime switch.
	mu sync.Mutex
	// seen holds the identity keys already written per query. Re-delivered
	// rows (shard retries, subscription catch-up overlap) are dropped here,
	// guaranteeing every logical row is written at most once within a run.
	seen map[string]map[string]struct{}
}

func NewOutputHandler() *OutputHandler {
	handler := &OutputHandler{
		db:     nil,
		tables: make(map[string]bool),
		seen:   make(map[string]map[string]struct{}),
		logger: log.NewLogger("output"),
	}

	return handler
}

func (o *OutputHandler) WithDB(db *db.DB) *OutputHandler {
	o.logger.Trace().Str("name", db.Settings.Name).Msg("running with db output")
	o.db = db
	return o
}

func (o *OutputHandler) WithStdOut() *OutputHandler {
	o.logger.Trace().Msg("running with stdout output")
	o.stdout = true
	return o
}

func (o *OutputHandler) WithCsv(csv *CsvHandler) *OutputHandler {
	o.logger.Trace().Msg("running with csv output")
	o.csv = csv
	return o
}

// CsvCloser returns the CSV handler when CSV output is enabled, otherwise nil.
func (o *OutputHandler) CsvCloser() *CsvHandler {
	return o.csv
}

func (o *OutputHandler) LogMap(m map[string]cty.Value) {
	fmt.Println()
	for k, v := range convertCtyMap(m) {
		o.logger.Info().Msg(fmt.Sprintf("%s: %s", k, v))
	}
}

func convertCtyMap(m map[string]cty.Value) map[string]string {
	new := make(map[string]string)
	for k, v := range m {
		switch v.Type() {
		case cty.Number:
			new[k] = v.AsBigFloat().String()

		case cty.String:
			new[k] = v.AsString()
		}
	}

	return new
}

// ResultKey builds a stable identity key for a result. Events are uniquely
// identified by their on-chain log position; method results by the block and
// contract they were evaluated at. Two results with the same key represent
// the same logical row.
func ResultKey(res types.CallResult) string {
	switch res.Type {
	case types.Event, types.GlobalEvent:
		return fmt.Sprintf("event:%s:%d:%s:%d",
			res.ContractAddress.Hex(), res.BlockNumber, res.TxHash.Hex(), res.LogIndex)
	default:
		return fmt.Sprintf("method:%s:%d", res.ContractAddress.Hex(), res.BlockNumber)
	}
}

// HandleResult takes a result and writes it to every configured output. It is
// idempotent: a result whose identity key has already been handled for this
// query is skipped, so shard retries and the overlapping catch-up during the
// backfill -> realtime switch can never produce duplicate rows. Each query
// keeps exactly one CSV file / database table with a stable, sorted column
// order.
func (o *OutputHandler) HandleResult(queryName string, res types.CallResult, save map[string]cty.Value) error {
	o.mu.Lock()
	defer o.mu.Unlock()

	key := ResultKey(res)
	if seen, ok := o.seen[queryName]; ok {
		if _, dup := seen[key]; dup {
			o.logger.Trace().Str("query", queryName).Str("key", key).
				Msg("dropping duplicate result")
			return nil
		}
	} else {
		o.seen[queryName] = make(map[string]struct{})
	}
	o.seen[queryName][key] = struct{}{}

	if o.stdout {
		o.LogMap(save)
	}

	strRes := convertCtyMap(save)

	if o.db != nil {
		if ok := o.tables[queryName]; !ok {
			if err := o.db.CreateTable(context.Background(), queryName, save); err != nil {
				return err
			}
			o.tables[queryName] = true
		}

		if err := o.db.InsertResult(queryName, strRes); err != nil {
			return err
		}
	}

	if o.csv != nil {
		w, ok := o.csv.files[queryName]
		if !ok {
			if err := o.csv.AddCsv(queryName, save); err != nil {
				return err
			}
			w = o.csv.files[queryName]
		}

		if err := w.Write(o.csv.generateCsvEntry(queryName, strRes)); err != nil {
			return err
		}

		w.Flush()
	}

	return nil
}

type CsvHandler struct {
	// headers maps queries to header names, for matching
	headers map[string][]string
	// files maps queries to csv writers
	files map[string]*csv.Writer
	// handles keeps the open file handles so they can be closed on Close.
	handles map[string]*os.File
	mu      sync.Mutex
}

func NewCsvHandler() *CsvHandler {
	return &CsvHandler{
		headers: make(map[string][]string),
		files:   make(map[string]*csv.Writer),
		handles: make(map[string]*os.File),
	}
}

// AddCsv opens (creating if needed) the query's CSV file. An existing file is
// appended to rather than truncated, so a re-run does not destroy rows that
// were already written. The header is only written for a fresh file, and the
// columns are sorted for a stable, deterministic order.
func (c *CsvHandler) AddCsv(name string, cols map[string]cty.Value) error {
	filename := name + ".csv"

	f, err := os.OpenFile(filename, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}

	w := csv.NewWriter(f)

	header := generate.GenerateCsvHeader(cols)
	// Stable, sorted column order.
	sort.Strings(header)

	// Only write the header when the file is empty.
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return err
	}
	if info.Size() == 0 {
		if err := w.Write(header); err != nil {
			f.Close()
			return err
		}
		w.Flush()
		if err := w.Error(); err != nil {
			f.Close()
			return err
		}
	}

	c.mu.Lock()
	c.files[name] = w
	c.headers[name] = header
	c.handles[name] = f
	c.mu.Unlock()

	return nil
}

// Close flushes every writer and closes every open file.
func (c *CsvHandler) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	var firstErr error
	for name, w := range c.files {
		w.Flush()
		if err := w.Error(); err != nil && firstErr == nil {
			firstErr = err
		}
		if f, ok := c.handles[name]; ok {
			if err := f.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

func (c *CsvHandler) generateCsvEntry(name string, res map[string]string) []string {
	header := c.headers[name]
	entries := make([]string, len(header))

	// This loop makes sure the entries (which are not of a set order)
	// are written in the correct order determined by the header.
	for k, v := range res {
		for i, h := range header {
			if k == h {
				entries[i] = fmt.Sprint(v)
			}
		}
	}

	return entries
}
