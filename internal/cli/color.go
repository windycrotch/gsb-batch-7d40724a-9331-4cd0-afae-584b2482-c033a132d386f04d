package cli

import (
	"bytes"
	"fmt"
	"os"
	"strings"
	"text/tabwriter"
)

// ANSI SGR codes. Kept minimal and dependency-free — this is a small,
// deliberately tasteful set of colors for CLI/REPL output, not a full
// terminal-styling library.
const (
	ansiReset   = "\033[0m"
	ansiBold    = "\033[1m"
	ansiDim     = "\033[2m"
	ansiRed     = "\033[31m"
	ansiGreen   = "\033[32m"
	ansiYellow  = "\033[33m"
	ansiBlue    = "\033[34m"
	ansiMagenta = "\033[35m"
	ansiCyan    = "\033[36m"
)

// colorEnabled follows the standard conventions: off when NO_COLOR is
// set (see https://no-color.org), off when stdout isn't a terminal
// (piped to a file, redirected in a script, captured by a test), on
// otherwise. The --no-color flag (see root.go) can also force it off.
var colorEnabled = os.Getenv("NO_COLOR") == "" && isTerminal(os.Stdout)

func isTerminal(f *os.File) bool {
	stat, err := f.Stat()
	if err != nil {
		return false
	}
	return (stat.Mode() & os.ModeCharDevice) != 0
}

func paint(code, s string) string {
	if !colorEnabled {
		return s
	}
	return code + s + ansiReset
}

func bold(s string) string    { return paint(ansiBold, s) }
func dim(s string) string     { return paint(ansiDim, s) }
func red(s string) string     { return paint(ansiRed, s) }
func green(s string) string   { return paint(ansiGreen, s) }
func yellow(s string) string  { return paint(ansiYellow, s) }
func blue(s string) string    { return paint(ansiBlue, s) }
func magenta(s string) string { return paint(ansiMagenta, s) }
func cyan(s string) string    { return paint(ansiCyan, s) }

// ok/fail prefix a message with a colored glyph — the one visual cue
// used consistently everywhere the CLI reports an outcome.
func ok(s string) string   { return green("✓") + " " + s }
func fail(s string) string { return red("✗") + " " + s }

// renderTable formats a tab-separated header + rows through tabwriter
// as plain text first, then colorizes the *already-aligned* output:
// bold header, cyan leading (ID) field per row. tabwriter sizes columns
// from each cell's byte length, so coloring cells before handing them
// to it would count invisible ANSI escape bytes toward that width and
// break alignment — coloring the finished, correctly-padded text is
// safe because a terminal renders escape codes as zero-width.
func renderTable(header string, rows []string) {
	var buf bytes.Buffer
	w := tabwriter.NewWriter(&buf, 0, 2, 2, ' ', 0)
	_, _ = fmt.Fprintln(w, header)
	for _, r := range rows {
		_, _ = fmt.Fprintln(w, r)
	}
	_ = w.Flush()

	lines := strings.Split(strings.TrimRight(buf.String(), "\n"), "\n")
	for i, line := range lines {
		if i == 0 {
			fmt.Println(bold(line))
			continue
		}
		fmt.Println(colorizeLeadingField(line))
	}
}

func colorizeLeadingField(line string) string {
	idEnd := strings.IndexByte(line, ' ')
	if idEnd < 0 {
		return line
	}
	return cyan(line[:idEnd]) + line[idEnd:]
}

// statusColor maps a loan status to a color carrying its usual
// connotation: active is fine (green), overdue needs attention (red),
// returned is done-and-neutral (dim) rather than a fourth arbitrary hue.
func statusColor(status string) func(string) string {
	switch status {
	case "active":
		return green
	case "overdue":
		return red
	default:
		return dim
	}
}
