package exporter

import (
	"bytes"
	"fmt"
	"html/template"
	"io"
	"log"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"MSSQLParser/db"
	"MSSQLParser/db/tables"
	mslogger "MSSQLParser/logger"
	"MSSQLParser/utils"
)

type HTMLExporter struct {
	Path              string
	SourceFilename    string
	DatabaseName      string
	IncludePageInfo   bool
	IncludeLogInfo    bool
	IncludeLinkedRow  bool
	IsLogRecordExport bool
	LinkedRowHeaders  []string
	Templates         map[string]*template.Template
}

type rowTemplateData struct {
	Row              utils.Record
	IncludeLogInfo   bool
	IncludePageInfo  bool
	IncludeLinkedRow bool
	LinkedRowPage    string
}

type tableTemplateData struct {
	Headers           []string
	PrevPage          string
	NextPage          string
	CurPage           string
	Name              string
	SourceFile        string
	Database          string
	IsPaginated       bool
	PageCount         string
	IsLogRecordExport bool
}

const pageCountPlaceholder = "__PAGE_COUNT__"

var funcMap = template.FuncMap{
	"pathBase":   path.Base,
	"replaceAll": strings.ReplaceAll,
}

func (h *HTMLExporter) InitalizeTemplates() {
	h.Templates = make(map[string]*template.Template)
	var err error

	h.Templates["table"], err = template.New("table.tmpl").Funcs(funcMap).ParseFS(tmplFS, "templates/table.tmpl")
	if err != nil {
		log.Fatal(err)
	}

	h.Templates["schema"], err = template.New("schema.tmpl").Funcs(funcMap).ParseFS(tmplFS, "templates/schema.tmpl")
	if err != nil {
		log.Fatal(err)
	}

	h.Templates["indexes"], err = template.New("index_records.tmpl").Funcs(funcMap).ParseFS(tmplFS, "templates/index_records.tmpl")
	if err != nil {
		log.Fatal(err)
	}

	h.Templates["toc"], err = template.New("toc.tmpl").Funcs(funcMap).ParseFS(tmplFS, "templates/toc.tmpl")
	if err != nil {
		log.Fatal(err)
	}

}

func paginatedPageName(filename string, page int) string {
	return fmt.Sprintf("%s_%d.html", filename, page)
}

func (h HTMLExporter) WriteRecords(wg *sync.WaitGroup, records <-chan utils.Record,
	headers []string, filename string) {
	defer wg.Done()

	var paginatedRows bytes.Buffer
	pageOpen := false

	msg := fmt.Sprintf("Exporting data from %s to %s", filename, h.Path)
	fmt.Printf("%s \n", msg)
	mslogger.Mslogger.Info(msg)

	data := tableTemplateData{Headers: headers,
		Name: filename, SourceFile: h.SourceFilename, Database: h.DatabaseName, IsPaginated: false,
		IsLogRecordExport: h.IsLogRecordExport}

	fpath := filepath.Join(h.Path, fmt.Sprintf("%s.html", filename))
	file, err := os.OpenFile(fpath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0644)
	if err != nil {
		log.Fatal(err)
	}
	defer file.Close()

	if err = h.Templates["table"].ExecuteTemplate(file, "header", data); err != nil {
		log.Fatal(err)
	}

	nofRows := 0
	RowsPerPage := 1000
	pageIdx := -1
	pageRowCount := 0
	paginationEnabled := false
	firstPageBuffer := make([]rowTemplateData, 0, RowsPerPage)

	openPaginatedPage := func(idx int) {
		paginatedRows.Reset()
		pageOpen = true
	}

	closePaginatedPage := func(hasNext bool) {
		if !pageOpen {
			return
		}

		pageData := data
		pageData.IsPaginated = true
		pageData.CurPage = fmt.Sprintf("%d", pageIdx+1)
		pageData.PageCount = pageCountPlaceholder
		if pageIdx == 0 {
			pageData.PrevPage = ""
		} else {
			pageData.PrevPage = paginatedPageName(filename, pageIdx-1)
		}
		if hasNext {
			pageData.NextPage = paginatedPageName(filename, pageIdx+1)
		} else {
			pageData.NextPage = ""
		}

		fpath := filepath.Join(h.Path, fmt.Sprintf("%s_%d.html", filename, pageIdx))
		paginatedFile, err := os.OpenFile(fpath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0644)
		if err != nil {
			log.Fatal(err)
		}
		if err := h.Templates["table"].ExecuteTemplate(paginatedFile, "header", pageData); err != nil {
			log.Fatal(err)
		}
		if _, err := paginatedFile.Write(paginatedRows.Bytes()); err != nil {
			log.Fatal(err)
		}
		if err := h.Templates["table"].ExecuteTemplate(paginatedFile, "footer", pageData); err != nil {
			log.Fatal(err)
		}
		if err := paginatedFile.Close(); err != nil {
			log.Fatal(err)
		}
		pageOpen = false
	}

	for record := range records {
		// Render full HTML row
		data.IsPaginated = false

		linkedRowPage := ""
		if h.IncludeLinkedRow && len(record.LinkedLogRecords) > 0 {
			if len(record.PageInfo) != 2 {
				log.Fatal("linked row is missing page ID or slot ID")
			}
			linkedRowPage = fmt.Sprintf("%s_%s_logged.html", record.PageInfo[0], record.PageInfo[1])
			h.writeLinkedRowPage(headers, record.LinkedLogRecords, filename, linkedRowPage)
		}
		rowTmpl := rowTemplateData{
			Row:              record,
			IncludeLogInfo:   h.IncludeLogInfo,
			IncludePageInfo:  h.IncludePageInfo,
			IncludeLinkedRow: h.IncludeLinkedRow,
			LinkedRowPage:    linkedRowPage,
		}

		if err := h.Templates["table"].ExecuteTemplate(file, "row", rowTmpl); err != nil {
			log.Fatal(err)
		}
		nofRows++

		if !paginationEnabled {
			firstPageBuffer = append(firstPageBuffer, rowTmpl)
			if nofRows == RowsPerPage {
				paginationEnabled = true
				pageIdx = 0
				openPaginatedPage(pageIdx)
				for _, bufferedRecord := range firstPageBuffer {
					if err := h.Templates["table"].ExecuteTemplate(&paginatedRows, "row", bufferedRecord); err != nil {
						log.Fatal(err)
					}
				}
				pageRowCount = len(firstPageBuffer)
				firstPageBuffer = nil
			}
			continue
		}

		if pageRowCount == RowsPerPage {
			closePaginatedPage(true)
			pageIdx++
			openPaginatedPage(pageIdx)
			pageRowCount = 0
		}

		if err := h.Templates["table"].ExecuteTemplate(&paginatedRows, "row", rowTmpl); err != nil {
			log.Fatal(err)
		}
		pageRowCount++
	}

	if paginationEnabled {
		//rewrite page count in all paginated pages
		closePaginatedPage(false)
		pageCount := fmt.Sprintf("%d", pageIdx+1)
		for page := 0; page <= pageIdx; page++ {
			fpath := filepath.Join(h.Path, paginatedPageName(filename, page))
			content, err := os.ReadFile(fpath)
			if err != nil {
				log.Fatal(err)
			}
			content = bytes.ReplaceAll(content, []byte(pageCountPlaceholder), []byte(pageCount))
			if err := os.WriteFile(fpath, content, 0644); err != nil {
				log.Fatal(err)
			}
		}
	}

	// Render full HTML footer
	data.IsPaginated = false
	data.PrevPage = ""
	data.NextPage = ""
	data.CurPage = ""
	if err := h.Templates["table"].ExecuteTemplate(file, "footer", data); err != nil {
		log.Fatal(err)
	}

}

func (h HTMLExporter) writeLinkedRowPage(headers []string, linkedRows []utils.LinkedLogRecord, tableName string, pageName string) {
	filename := filepath.Join(h.Path, pageName)
	file, err := os.Create(filename)
	if err != nil {
		log.Fatal(err)
	}
	defer file.Close()

	data := tableTemplateData{
		Headers:    append(append([]string(nil), h.LinkedRowHeaders...), "LSN"),
		Name:       tableName + " log-based linked row",
		SourceFile: h.SourceFilename,
		Database:   h.DatabaseName,
	}
	if len(h.LinkedRowHeaders) == 0 {
		data.Headers = append(append([]string(nil), headers...), "LSN")
	}
	if err := h.Templates["table"].ExecuteTemplate(file, "header", data); err != nil {
		log.Fatal(err)
	}

	for _, linkedRow := range linkedRows {
		values := make([]string, 0, len(linkedRow.Vals)+1)
		values = append(values, linkedRow.Vals...)
		if h.IncludeLogInfo {
			values = append(values, linkedRow.LoggedOperation)
		}
		values = append(values, linkedRow.LSN.ToStr())

		rowTmpl := rowTemplateData{
			Row:              utils.Record{Vals: values, Logged: true},
			IncludeLogInfo:   false,
			IncludePageInfo:  false,
			IncludeLinkedRow: false,
		}

		if err := h.Templates["table"].ExecuteTemplate(file, "row", rowTmpl); err != nil {
			log.Fatal(err)
		}
	}

	if err := h.Templates["table"].ExecuteTemplate(file, "footer", data); err != nil {
		log.Fatal(err)
	}
}

func (h HTMLExporter) WriteSchema(schema []tables.Column, filename string) {
	fpath := filepath.Join(h.Path, fmt.Sprintf("%s_schema.html", filename))
	file, err := os.Create(fpath)
	if err != nil {
		log.Fatal(err)
	}
	defer file.Close()

	tmpl, err := template.ParseFS(tmplFS, "templates/schema.tmpl")
	if err != nil {
		log.Fatal(err)
	}

	data := struct {
		TableName  string
		SourceFile string
		Database   string

		Columns []tables.Column
	}{
		TableName:  filename,
		SourceFile: h.SourceFilename,
		Database:   h.DatabaseName,

		Columns: schema,
	}

	if err := tmpl.ExecuteTemplate(file, "schema", data); err != nil {
		log.Fatal(err)
	}
}

func (h *HTMLExporter) writeTOCHeader(indexFile io.Writer, sourceFilename string, databaseName string) {
	data := struct {
		Filename     string
		DatabaseName string
	}{
		Filename:     sourceFilename,
		DatabaseName: databaseName,
	}
	if err := h.Templates["toc"].ExecuteTemplate(indexFile, "header", data); err != nil {
		log.Fatal(err)
	}

}

func (h *HTMLExporter) writeTOCGroupStart(indexFile io.Writer, tableType string) {
	if err := h.Templates["toc"].ExecuteTemplate(indexFile, "groupStart", tableType); err != nil {
		log.Fatal(err)
	}
}

func (h *HTMLExporter) writeTOCGroupEnd(indexFile io.Writer) {
	if err := h.Templates["toc"].ExecuteTemplate(indexFile, "groupEnd", nil); err != nil {
		log.Fatal(err)
	}
}

type tocTable struct {
	table            *db.Table
	tablePath        string
	rowCount         int
	includePaginated bool
	includeSchema    bool
	includeIndexes   bool
}

func (h *HTMLExporter) writeTOCGroup(indexFile io.Writer, tableType string, tables []tocTable) {
	sort.SliceStable(tables, func(i, j int) bool {
		nameI := strings.ToLower(tables[i].table.Name)
		nameJ := strings.ToLower(tables[j].table.Name)
		if nameI == nameJ {
			return tables[i].table.Name < tables[j].table.Name
		}
		return nameI < nameJ
	})

	h.writeTOCGroupStart(indexFile, tableType)
	for _, table := range tables {
		h.writeTOC(indexFile, table.table, table.tablePath, table.rowCount,
			table.includePaginated, table.includeSchema, table.includeIndexes)
	}
	h.writeTOCGroupEnd(indexFile)
}

func (h *HTMLExporter) writeTOCFooter(indexFile io.Writer) {
	if err := h.Templates["toc"].ExecuteTemplate(indexFile, "footer", nil); err != nil {
		log.Fatal(err)
	}
}

func (h *HTMLExporter) writeTOC(indexFile io.Writer, table *db.Table,
	tablePath string, rowCount int, includePaginated bool, includeSchema bool, includeIndexes bool) {

	exportPaths := make([]string, 0, len(table.Indexes)+2)
	pageIDLinks := make(map[string]string, len(table.PageIDsPerType))
	for pageType, pageIDs := range table.PageIDsPerType {
		if len(pageIDs) == 0 {
			continue
		}

		filename := fmt.Sprintf("%s_pages.html", pageType)
		writePageIDs(filepath.Join(tablePath, filename), table.Name, pageType, pageIDs)
		pageIDLinks[pageType] = filepath.ToSlash(filepath.Join(table.Type, table.Name, filename))
	}

	exportPaths = append(exportPaths, filepath.ToSlash(filepath.Join(table.Type, table.Name, table.Name+".html")))
	if includePaginated {
		exportPaths = append(exportPaths, filepath.ToSlash(filepath.Join(table.Type, table.Name, fmt.Sprintf("%s_0.html", table.Name))))
	}
	if includeSchema {
		exportPaths = append(exportPaths, filepath.ToSlash(filepath.Join(table.Type, table.Name, table.Name+"_schema.html")))
	}

	if includeIndexes {
		for _, index := range table.Indexes {
			exportPaths = append(exportPaths, filepath.ToSlash(filepath.Join(table.Type, table.Name, fmt.Sprintf("%s_index.html", index.Name))))
		}
	}

	rowData := struct {
		Name           string
		Type           string
		RowCount       int
		PageIDsPerType map[string][]uint32
		PageIDLinks    map[string]string
		ExportPaths    []string
	}{
		Name:           table.Name,
		Type:           table.Type,
		RowCount:       rowCount,
		PageIDsPerType: table.PageIDsPerType,
		PageIDLinks:    pageIDLinks,
		ExportPaths:    exportPaths,
	}
	if err := h.Templates["toc"].ExecuteTemplate(indexFile, "row", rowData); err != nil {
		log.Fatal(err)
	}
}

func writePageIDs(filename string, tableName string, pageType string, pageIDs []uint32) {
	tmpl, err := template.ParseFS(tmplFS, "templates/page_ids.tmpl")
	if err != nil {
		log.Fatal(err)
	}

	file, err := os.Create(filename)
	if err != nil {
		log.Fatal(err)
	}
	defer file.Close()

	data := struct {
		TableName string
		PageType  string
		PageIDs   []uint32
	}{
		TableName: tableName,
		PageType:  pageType,
		PageIDs:   pageIDs,
	}
	if err := tmpl.ExecuteTemplate(file, "pageIDs", data); err != nil {
		log.Fatal(err)
	}
}

func (h HTMLExporter) WriteIndexRecords(wg *sync.WaitGroup, tableName string,
	indexRecords <-chan utils.Record, index tables.Index) {

	defer wg.Done()
	fpath := filepath.Join(h.Path, fmt.Sprintf("%s_index.html", index.Name))
	file, err := os.OpenFile(fpath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0644)

	if err != nil {
		mslogger.Mslogger.Error(fmt.Sprintf("failed to open file %s", err))
		fmt.Printf("%s\n", err)
	}
	defer file.Close()
	tmpl, err := template.ParseFS(tmplFS, "templates/index_records.tmpl")
	if err != nil {
		log.Fatal(err)
	}
	msg := fmt.Sprintf("Exporting index %s data from %s to %s", index.Name, tableName, fpath)
	fmt.Printf("%s \n", msg)
	mslogger.Mslogger.Info(msg)

	var headers []string
	for _, col := range index.Columns {
		headers = append(headers, col.Name)
	}

	data := struct {
		TableName  string
		IndexName  string
		SourceFile string
		Database   string
		Headers    []string
	}{
		TableName:  tableName,
		IndexName:  index.Name,
		SourceFile: h.SourceFilename,
		Database:   h.DatabaseName,
		Headers:    headers,
	}

	if err := tmpl.ExecuteTemplate(file, "header", data); err != nil {
		log.Fatal(err)
	}

	for record := range indexRecords {
		if err := tmpl.ExecuteTemplate(file, "row", record.Vals); err != nil {
			log.Fatal(err)
			fmt.Printf("%s\n", err)
		}
	}

	if err := tmpl.ExecuteTemplate(file, "footer", nil); err != nil {
		log.Fatal(err)
	}
}
