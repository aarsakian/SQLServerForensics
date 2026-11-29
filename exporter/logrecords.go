package exporter

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"

	LDF "MSSQLParser/ldf"
	"MSSQLParser/utils"
)

func logRecordOutputName(sourceFile string) string {
	sourceName := filepath.Base(sourceFile)
	filename := strings.TrimSuffix(sourceName, filepath.Ext(sourceName))
	if filename == "" || filename == "." {
		filename = "log"
	}
	sourcePathHash := sha256.Sum256([]byte(filepath.Clean(sourceFile)))
	return filename + "_" + hex.EncodeToString(sourcePathHash[:4]) + "_log_records"
}

func (exp Exporter) ExportLogRecords(sourceFile string, records LDF.Records) error {
	if exp.Path == "" {
		return fmt.Errorf("log-record export requires an export path")
	}
	if exp.Format != "csv" && exp.Format != "xlsx" && exp.Format != "html" {
		return fmt.Errorf("unsupported log-record export format %q", exp.Format)
	}

	headers := records.GetLogRecordHeaders()

	sourceName := filepath.Base(sourceFile)
	filename := logRecordOutputName(sourceFile)

	outputDir := filepath.Join(exp.Path, "Log Records")
	if err := os.MkdirAll(outputDir, 0750); err != nil {
		return fmt.Errorf("creating log-record export directory: %w", err)
	}
	if exp.Format == "csv" {
		csvPath := filepath.Join(outputDir, filename+".csv")
		if err := os.Remove(csvPath); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("replacing log-record CSV %s: %w", csvPath, err)
		}
	}

	recordsChannel := make(chan utils.Record, 1000)
	exportErr := make(chan error, 1)
	go func() {
		defer close(recordsChannel)
		for index, record := range records {
			values, err := record.GetLogRecordValues()
			if err != nil {
				exportErr <- fmt.Errorf("exporting LDF record %d from %s: %w", index, sourceFile, err)
				return
			}
			recordsChannel <- utils.Record{
				Vals:   values,
				Carved: exp.Format == "html" && !record.IsActive,
			}
		}
		exportErr <- nil
	}()

	var writer Writer
	var xlsxExporter *XLSXExporter
	switch exp.Format {
	case "csv":
		writer = &CSVExporter{Path: outputDir}
	case "xlsx":
		xlsxExporter = &XLSXExporter{Path: outputDir}
		xlsxExporter.InitializeXlsxTemplates(filename)
		xlsxExporter.recordStyle = func(_ utils.Record, rowIndex int) string {
			if rowIndex < len(records) && !records[rowIndex].IsActive {
				return "3"
			}
			return ""
		}
		writer = xlsxExporter
	case "html":
		htmlExporter := &HTMLExporter{
			Path:                outputDir,
			SourceFilename:      sourceName,
			IsLogRecordExport: true,
		}
		htmlExporter.InitalizeTemplates()
		writer = htmlExporter
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go writer.WriteRecords(&wg, recordsChannel, headers, filename)
	wg.Wait()
	if xlsxExporter != nil {
		if err := xlsxExporter.Close(); err != nil {
			return fmt.Errorf("closing log-record XLSX: %w", err)
		}
	}
	return <-exportErr
}
