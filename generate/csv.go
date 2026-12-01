package generate

import (
	"sort"

	"github.com/zclconf/go-cty/cty"
)

// GenerateCsvHeader returns the column names for a CSV file, sorted so the
// header order is stable and deterministic across retries and runs.
func GenerateCsvHeader(cols map[string]cty.Value) []string {
	columns := make([]string, 0, len(cols))

	for k := range cols {
		columns = append(columns, k)
	}

	sort.Strings(columns)
	return columns
}
