package exporter

import (
	"MSSQLParser/db"
	"MSSQLParser/db/tables"
	"MSSQLParser/timeline"
	"MSSQLParser/utils"
	"embed"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

//go:embed templates/*tmpl
var tmplFS embed.FS

type Writer interface {
	WriteRecords(*sync.WaitGroup, <-chan utils.Record, []string, string)

	WriteSchema([]tables.Column, string)
	WriteIndexRecords(*sync.WaitGroup, string, <-chan utils.Record, tables.Index)
}

type Exporter struct {
	Format            string
	Blobs             bool
	Path              string
	Index             bool
	Schema            bool
	PageInfo          bool
	LogInfo           bool
	LinkedLogInfo     bool
	IncludeLogRecords bool
	FromRow           int
	ToRow             int
	RowRangeSet       bool
}

func (exp Exporter) exportHeaders(headers []string) []string {
	if len(headers) < 2 {
		return headers
	}

	result := append([]string(nil), headers[:len(headers)-2]...)
	if exp.LogInfo {
		result = append(result, "log information")
	}
	if exp.PageInfo {
		result = append(result, "page Id : Slot Number")
	}
	if exp.LinkedLogInfo {
		result = append(result, "Log-based linked row")
	}
	return result
}

func recordValuesWithMetadata(record utils.Record, includeLogInfo, includePageInfo bool) []string {
	values := append([]string(nil), record.Vals...)
	if includeLogInfo {
		values = append(values, record.LoggedOperation)
	}
	if includePageInfo {
		pageSlot := ""
		if len(record.PageInfo) >= 2 {
			pageSlot = record.PageInfo[0] + ":" + record.PageInfo[1]
		}
		values = append(values, pageSlot)
	}
	return values
}

func exportedRowCount(table *db.Table, selectedTableRow []int) int {
	if len(selectedTableRow) == 0 {
		return len(table.Rows)
	}

	rowCount := 0
	countedRows := make(map[int]struct{}, len(selectedTableRow))
	for _, rowNum := range selectedTableRow {
		if rowNum < 1 || rowNum > len(table.Rows) {
			continue
		}
		if _, counted := countedRows[rowNum]; counted {
			continue
		}
		countedRows[rowNum] = struct{}{}
		rowCount++
	}

	return rowCount
}

func exportRowsInRange(rowCount int, selectedRows []int, fromRow, toRow int) []int {
	firstRow := fromRow
	if firstRow < 1 {
		firstRow = 1
	}

	lastRow := rowCount
	if toRow != -1 {
		lastRow = toRow
		if lastRow > rowCount {
			lastRow = rowCount
		}
	}

	if firstRow > lastRow {
		return []int{0}
	}

	selected := make(map[int]struct{}, len(selectedRows))
	for _, rowNum := range selectedRows {
		selected[rowNum] = struct{}{}
	}

	rows := make([]int, 0, lastRow-firstRow+1)
	for rowNum := firstRow; rowNum <= lastRow; rowNum++ {
		if len(selectedRows) == 0 {
			rows = append(rows, rowNum)
			continue
		}
		if _, ok := selected[rowNum]; ok {
			rows = append(rows, rowNum)
		}
	}

	if len(rows) == 0 {
		return []int{0}
	}
	return rows
}

func sanitizeDatabaseName(dbfname string) string {
	vol := filepath.VolumeName(dbfname)
	if vol != "" {
		return dbfname[len(vol):]
	}
	return dbfname
}

func sanitizeDatabaseFolder(databaseFolder string) string {
	cleaned := filepath.Clean(databaseFolder)
	if cleaned == "." {
		return ""
	}

	cleaned = strings.TrimPrefix(cleaned, filepath.VolumeName(cleaned))
	cleaned = strings.TrimLeft(cleaned, `/\\`)

	parts := strings.FieldsFunc(cleaned, func(r rune) bool {
		return r == '\\' || r == '/'
	})

	safeParts := make([]string, 0, len(parts))
	for _, part := range parts {
		if part == "" || part == "." || part == ".." {
			continue
		}
		safeParts = append(safeParts, part)
	}

	if len(safeParts) == 0 {
		return ""
	}

	return filepath.Join(safeParts...)
}

func (exp Exporter) CreateExportPath(databaseName string, dbName string, tableType string, tableName string) string {

	expPath := filepath.Join(exp.Path, databaseName, dbName, tableType, tableName)

	err := os.MkdirAll(expPath, 0750)
	if err != nil && !os.IsExist(err) {
		log.Fatal(err)
	}
	return expPath

}

func (exp Exporter) ExportTimeline(sourceName string, databaseName string, tm *timeline.Timeline) error {
	if exp.Path == "" {
		return fmt.Errorf("timeline export requires an export path")
	}
	if tm == nil {
		return fmt.Errorf("timeline export requires a timeline")
	}

	sourceFolder := sanitizeDatabaseFolder(sourceName)
	databaseFolder := sanitizeDatabaseFolder(databaseName)
	if sourceFolder == "" || databaseFolder == "" {
		return fmt.Errorf("timeline export requires valid source and database names")
	}
	outputDir := filepath.Join(exp.Path, sourceFolder, databaseFolder)
	if err := os.MkdirAll(outputDir, 0750); err != nil {
		return fmt.Errorf("create timeline export directory %s: %w", outputDir, err)
	}

	outputPath := filepath.Join(outputDir, "timeline.html")
	file, err := os.Create(outputPath)
	if err != nil {
		return fmt.Errorf("create timeline export %s: %w", outputPath, err)
	}
	if err := tm.RenderHTML(file); err != nil {
		closeErr := file.Close()
		if closeErr != nil {
			return fmt.Errorf("render timeline %s: %v; close file: %w", outputPath, err, closeErr)
		}
		return fmt.Errorf("render timeline %s: %w", outputPath, err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("close timeline export %s: %w", outputPath, err)
	}

	fmt.Printf("Exported timeline to %s\n", outputPath)
	return nil
}

func (exp Exporter) Export(expWg *sync.WaitGroup, selectedTableRow []int, colnames []string,
	databaseName string, sourceFilename string, databaseFolder string, dbName string, tables <-chan *db.Table) {
	defer expWg.Done()

	databaseFolder = sanitizeDatabaseFolder(databaseFolder)
	dbName = sanitizeDatabaseName(dbName)

	var writer Writer
	var indexFile *os.File
	htmlExporter := HTMLExporter{
		SourceFilename:   sourceFilename,
		DatabaseName:     databaseName,
		IncludePageInfo:  exp.PageInfo,
		IncludeLogInfo:   exp.LogInfo,
		IncludeLinkedRow: exp.LinkedLogInfo,
	}
	tocRowsByType := make(map[string][]tocTable)
	var tocTypeOrder []string

	err := os.RemoveAll(filepath.Join(exp.Path, databaseName, dbName))
	if err != nil {
		log.Fatal(err)
	}
	err = os.MkdirAll(filepath.Join(exp.Path, databaseName, dbName), 0750)
	if err != nil && !os.IsExist(err) {
		log.Fatal(err)
	}

	if exp.Format == "html" {
		indexPath := filepath.Join(exp.Path, databaseName, dbName, "index.html")
		indexFile, err = os.Create(indexPath)
		if err != nil {
			log.Fatal(err)
		}
		defer indexFile.Close()
		htmlExporter.InitalizeTemplates()
		htmlExporter.writeTOCHeader(indexFile, sourceFilename, dbName)
	}

	for table := range tables {

		wg := new(sync.WaitGroup)
		tableRows := selectedTableRow
		if exp.RowRangeSet {
			tableRows = exportRowsInRange(len(table.Rows), selectedTableRow, exp.FromRow, exp.ToRow)
		}

		expPath := exp.CreateExportPath(databaseName, dbName, table.Type, table.Name)

		if exp.Blobs {
			wginner := new(sync.WaitGroup)
			blobs := make(chan utils.Blob, 10)

			wginner.Add(1)
			go table.GetBlobs(wginner, tableRows, blobs)
			wginner.Add(1)
			go writeBlobs(wginner, blobs, expPath)
			wginner.Wait()

		}
		if exp.Format != "html" && exp.Format != "csv" && exp.Format != "xlsx" {
			continue
		}

		records := make(chan utils.Record, 1000)

		headers := table.GetHeader(colnames)
		headers = exp.exportHeaders(headers)
		hasLinkedRows := false
		if exp.Format == "html" {
			htmlExporter.LinkedRowHeaders = append([]string(nil), table.GetHeader(nil)[:len(table.Schema)]...)
			if exp.LogInfo {
				htmlExporter.LinkedRowHeaders = append(htmlExporter.LinkedRowHeaders, "log information")
			}
			for _, row := range table.Rows {
				if exp.LinkedLogInfo && row != nil && (row.PrevRow != nil || row.ForwardRow != nil) {
					hasLinkedRows = true
					break
				}
			}

		}

		switch exp.Format {
		case "html":
			htmlExporter.Path = expPath
			htmlExporter.IncludeLinkedRow = hasLinkedRows
			writer = &htmlExporter
		case "csv":
			csvExporter := CSVExporter{
				Path:            expPath,
				IncludeLogInfo:  exp.LogInfo,
				IncludePageInfo: exp.PageInfo,
			}
			writer = csvExporter
		case "xlsx":
			xlsxExporter := &XLSXExporter{
				Path:            expPath,
				IncludeLogInfo:  exp.LogInfo,
				IncludePageInfo: exp.PageInfo,
			}
			xlsxExporter.InitializeXlsxTemplates(table.Name)
			writer = xlsxExporter
		}

		indexRecordsMap := make(map[string]chan utils.Record)

		wg.Add(1)
		go table.GetRecords(wg, tableRows, colnames, records)
		wg.Add(1)
		go writer.WriteRecords(wg, records, headers, table.Name)

		if exp.Index {
			for _, index := range table.Indexes {

				wg.Add(1)
				indexRecordsMap[index.Name] = make(chan utils.Record, 100)
				go index.GetRecords(wg, tableRows, colnames, indexRecordsMap[index.Name])
			}
		}
		if exp.Schema {
			writer.WriteSchema(table.Schema, table.Name)
		}

		if exp.Index {
			for _, index := range table.Indexes {
				wg.Add(1)
				go writer.WriteIndexRecords(wg, table.Name, indexRecordsMap[index.Name], index)
			}
		}
		wg.Wait()

		if xlsxExporter, ok := writer.(*XLSXExporter); ok {
			if err := xlsxExporter.Close(); err != nil {
				log.Fatal(err)
			}
		}

		if exp.Format == "html" {
			paginatedPath := filepath.Join(expPath, table.Name+"_0.html")
			_, err := os.Stat(paginatedPath)
			includePaginated := err == nil
			if err != nil && !os.IsNotExist(err) {
				log.Fatal(err)
			}

			if _, ok := tocRowsByType[table.Type]; !ok {
				tocTypeOrder = append(tocTypeOrder, table.Type)
			}
			tocRowsByType[table.Type] = append(tocRowsByType[table.Type], tocTable{
				table:            table,
				tablePath:        expPath,
				rowCount:         exportedRowCount(table, tableRows),
				includePaginated: includePaginated,
				includeSchema:    exp.Schema,
				includeIndexes:   exp.Index,
			})
		}
	}

	if exp.Format == "html" {
		for _, tableType := range tocTypeOrder {
			htmlExporter.writeTOCGroup(indexFile, tableType, tocRowsByType[tableType])
		}
		htmlExporter.writeTOCFooter(indexFile)
	}
}
