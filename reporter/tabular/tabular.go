// Package tabular provides aligned tabular output for reports.
package tabular

import (
	"io"
	"text/tabwriter"
)

// Writer formats rows of cells into aligned columns.
type Writer struct {
	writer *tabwriter.Writer
}

// NewWriter creates a tabular writer that writes to output.
func NewWriter(output io.Writer) *Writer {
	return &Writer{
		writer: tabwriter.NewWriter(output, 0, 4, 2, ' ', 0),
	}
}

// WriteRow writes cells as one tab-separated row. Indentation can be included
// in a cell's contents.
func (w *Writer) WriteRow(cells ...string) error {
	for idx, cell := range cells {
		if idx > 0 {
			if _, err := io.WriteString(w.writer, "\t"); err != nil {
				return err
			}
		}
		if _, err := io.WriteString(w.writer, cell); err != nil {
			return err
		}
	}
	_, err := io.WriteString(w.writer, "\n")
	return err
}

// Flush writes any buffered tabular output to the underlying writer.
func (w *Writer) Flush() error {
	return w.writer.Flush()
}
