package output

import (
	"encoding/csv"
	"os"
	"testing"

	"github.com/chainbound/apollo/types"
	"github.com/ethereum/go-ethereum/common"
	"github.com/zclconf/go-cty/cty"
)

func eventResult(block uint64, logIndex uint) types.CallResult {
	return types.CallResult{
		Type:            types.Event,
		QueryName:       "q",
		ContractAddress: common.HexToAddress("0x01"),
		BlockNumber:     block,
		TxHash:          common.BigToHash(common.Big1),
		LogIndex:        logIndex,
	}
}

func saveMap() map[string]cty.Value {
	return map[string]cty.Value{
		"zeta":  cty.NumberIntVal(1),
		"alpha": cty.StringVal("a"),
		"mid":   cty.NumberIntVal(2),
	}
}

// TestHandleResultDeduplicates verifies the same logical row is written once,
// even when it is delivered repeatedly (shard retry / catch-up overlap).
func TestHandleResultDeduplicates(t *testing.T) {
	dir := t.TempDir()
	cwd, _ := os.Getwd()
	defer os.Chdir(cwd)
	if err := os.Chdir(dir); err != nil {
		t.Fatal(err)
	}

	h := NewOutputHandler().WithCsv(NewCsvHandler())
	res := eventResult(10, 0)
	save := saveMap()

	for i := 0; i < 3; i++ {
		if err := h.HandleResult("dup_query", res, save); err != nil {
			t.Fatalf("handle %d: %v", i, err)
		}
	}

	// A distinct row is still written.
	other := eventResult(11, 0)
	if err := h.HandleResult("dup_query", other, save); err != nil {
		t.Fatal(err)
	}
	if err := h.CsvCloser().Close(); err != nil {
		t.Fatal(err)
	}

	f, err := os.Open("dup_query.csv")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	rows, err := csv.NewReader(f).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	// Header + 2 unique data rows (the triple delivery of block 10 counts once).
	if len(rows) != 3 {
		t.Fatalf("expected 3 rows (header + 2), got %d: %v", len(rows), rows)
	}
}

// TestCsvHeaderIsSortedAndStable verifies deterministic, sorted column order.
func TestCsvHeaderIsSortedAndStable(t *testing.T) {
	dir := t.TempDir()
	cwd, _ := os.Getwd()
	defer os.Chdir(cwd)
	if err := os.Chdir(dir); err != nil {
		t.Fatal(err)
	}

	csvh := NewCsvHandler()
	if err := csvh.AddCsv("sorted", saveMap()); err != nil {
		t.Fatal(err)
	}
	defer csvh.Close()
	want := []string{"alpha", "mid", "zeta"}
	for i, h := range csvh.headers["sorted"] {
		if h != want[i] {
			t.Fatalf("header[%d] = %q, want %q (full: %v)", i, h, want[i], csvh.headers["sorted"])
		}
	}
}

// TestResultKeyUniqueness verifies event identity distinguishes log position.
func TestResultKeyUniqueness(t *testing.T) {
	a := eventResult(10, 0)
	b := eventResult(10, 1)
	c := eventResult(11, 0)
	keys := map[string]bool{}
	for _, r := range []types.CallResult{a, b, c} {
		k := ResultKey(r)
		if keys[k] {
			t.Fatalf("duplicate key %s", k)
		}
		keys[k] = true
	}
	if ResultKey(a) != ResultKey(eventResult(10, 0)) {
		t.Fatal("identical results must have equal keys")
	}
}
