package cli

import (
	"os"
	"strings"
	"testing"
)

func TestPaint_DisabledReturnsPlainText(t *testing.T) {
	orig := colorEnabled
	colorEnabled = false
	defer func() { colorEnabled = orig }()

	if got := red("hello"); got != "hello" {
		t.Errorf("expected plain text when color disabled, got %q", got)
	}
}

func TestPaint_EnabledWrapsInAnsiCodes(t *testing.T) {
	orig := colorEnabled
	colorEnabled = true
	defer func() { colorEnabled = orig }()

	got := red("hello")
	if !strings.HasPrefix(got, ansiRed) || !strings.HasSuffix(got, ansiReset) {
		t.Errorf("expected %q to be wrapped in ANSI red/reset codes, got %q", "hello", got)
	}
	if !strings.Contains(got, "hello") {
		t.Errorf("expected the original text to survive, got %q", got)
	}
}

func TestColorHelpers_AllRespectColorEnabled(t *testing.T) {
	orig := colorEnabled
	colorEnabled = false
	defer func() { colorEnabled = orig }()

	for name, fn := range map[string]func(string) string{
		"bold": bold, "dim": dim, "red": red, "green": green,
		"yellow": yellow, "blue": blue, "magenta": magenta, "cyan": cyan,
	} {
		if got := fn("x"); got != "x" {
			t.Errorf("%s: expected plain text with color disabled, got %q", name, got)
		}
	}
}

func TestOkAndFail_PrefixGlyphs(t *testing.T) {
	orig := colorEnabled
	colorEnabled = false
	defer func() { colorEnabled = orig }()

	if got := ok("done"); got != "✓ done" {
		t.Errorf("expected '✓ done', got %q", got)
	}
	if got := fail("nope"); got != "✗ nope" {
		t.Errorf("expected '✗ nope', got %q", got)
	}
}

func TestIsTerminal_FalseForNonTTYFile(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "not-a-tty")
	if err != nil {
		t.Fatalf("failed to create temp file: %v", err)
	}
	defer func() { _ = f.Close() }()

	if isTerminal(f) {
		t.Error("expected a regular file to not be reported as a terminal")
	}
}

func TestStatusColor_MapsKnownStatuses(t *testing.T) {
	orig := colorEnabled
	colorEnabled = true
	defer func() { colorEnabled = orig }()

	cases := map[string]string{"active": ansiGreen, "overdue": ansiRed, "returned": ansiDim, "unknown": ansiDim}
	for status, wantCode := range cases {
		got := statusColor(status)(status)
		if !strings.HasPrefix(got, wantCode) {
			t.Errorf("status %q: expected prefix %q, got %q", status, wantCode, got)
		}
	}
}

// TestRenderTable_AlignsColumnsWithColorDisabled guards against the bug
// class where coloring cells *before* handing them to tabwriter inflates
// their byte length with invisible ANSI codes and breaks column
// alignment. With color disabled this is directly observable: the
// output must be identical to what plain tabwriter would produce.
func TestRenderTable_AlignsColumnsWithColorDisabled(t *testing.T) {
	orig := colorEnabled
	colorEnabled = false
	defer func() { colorEnabled = orig }()

	old := os.Stdout
	r, w, _ := os.Pipe()
	os.Stdout = w
	renderTable("ID\tNAME", []string{"1\tAda", "22\tGrace"})
	_ = w.Close()
	os.Stdout = old

	buf := make([]byte, 4096)
	n, _ := r.Read(buf)
	out := string(buf[:n])

	lines := strings.Split(strings.TrimRight(out, "\n"), "\n")
	if len(lines) != 3 {
		t.Fatalf("expected 3 lines (header + 2 rows), got %d: %q", len(lines), out)
	}
	// The NAME column must start at the same byte offset on every line —
	// the whole point of formatting before colorizing.
	nameCol := strings.Index(lines[0], "NAME")
	if idx := strings.Index(lines[1], "Ada"); idx != nameCol {
		t.Errorf("expected 'Ada' to start at column %d (matching header), got %d\n%s", nameCol, idx, out)
	}
	if idx := strings.Index(lines[2], "Grace"); idx != nameCol {
		t.Errorf("expected 'Grace' to start at column %d (matching header), got %d\n%s", nameCol, idx, out)
	}
}
