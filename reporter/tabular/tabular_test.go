package tabular

import (
	"bytes"
	"errors"
	"strings"
	"testing"
)

func TestWriterAlignsColumnsAndPreservesIndentation(t *testing.T) {
	var output bytes.Buffer
	writer := NewWriter(&output)

	if err := writer.WriteRow("TIME", "EVENT"); err != nil {
		t.Fatalf("write header: %v", err)
	}
	if err := writer.WriteRow("[2026-12-01 12:30:00]", "LOP_BEGIN_XACT"); err != nil {
		t.Fatalf("write event: %v", err)
	}
	if err := writer.WriteRow("", "  |--> LOP_MODIFY"); err != nil {
		t.Fatalf("write indented event: %v", err)
	}
	if err := writer.Flush(); err != nil {
		t.Fatalf("flush output: %v", err)
	}

	lines := strings.Split(strings.TrimSuffix(output.String(), "\n"), "\n")
	if len(lines) != 3 {
		t.Fatalf("got %d output lines, want 3: %q", len(lines), output.String())
	}
	eventColumn := strings.Index(lines[0], "EVENT")
	if eventColumn < 0 {
		t.Fatalf("header missing EVENT column: %q", lines[0])
	}
	if got := strings.Index(lines[1], "LOP_"); got != eventColumn {
		t.Errorf("event column starts at %d, want %d in %q", got, eventColumn, lines[1])
	}
	if got := strings.Index(lines[2], "  |--> LOP_MODIFY"); got != eventColumn {
		t.Errorf("indented cell starts at %d, want %d in %q", got, eventColumn, lines[2])
	}
	if !strings.Contains(lines[2], "  |--> LOP_MODIFY") {
		t.Errorf("indentation was not preserved: %q", lines[2])
	}
}

type failingWriter struct {
	err error
}

func (w failingWriter) Write([]byte) (int, error) {
	return 0, w.err
}

func TestWriterReturnsFlushError(t *testing.T) {
	wantErr := errors.New("write failed")
	writer := NewWriter(failingWriter{err: wantErr})
	if err := writer.WriteRow("header"); !errors.Is(err, wantErr) {
		t.Errorf("write error = %v, want %v", err, wantErr)
	}
}
