package manager

import (
	"MSSQLParser/channels"
	"MSSQLParser/correlation"
	"MSSQLParser/db"

	"MSSQLParser/exporter"
	LDF "MSSQLParser/ldf"
	"MSSQLParser/logger"
	mslogger "MSSQLParser/logger"
	"MSSQLParser/page"
	"MSSQLParser/reporter"
	"MSSQLParser/timeline"
	"context"
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"path/filepath"
	"strings"
	"sync"

	"github.com/aarsakian/FileSystemForensics/utils"
)

var CHANNEL_SIZE = 100000

type ProcessManager struct {
	reporter           reporter.Reporter
	Exporter           exporter.Exporter
	Databases          map[string]db.Database
	BaseDatabase       *db.Database
	Comparisons        map[string]DatabaseComparison
	TableConfiguration TableProcessorConfiguration
	BroadcastService   channels.BroadcastServer
	CorrelationEngine  map[string]correlation.CorrelationEngine
	Timelines          map[string]*timeline.Timeline
	logFiles           []processedLogFile
}

type processedLogFile struct {
	sourceFile string
	records    LDF.Records
}

type TableProcessorConfiguration struct {
	SelectedTables  []string
	SelectedColumns []string
	SelectedPages   []int
	SelectedType    string
}

func (PM *ProcessManager) Initialize(showDBInfo bool, showGamExtents bool, showSGamExtents bool,
	showIAMExtents bool,
	showDataCols bool, showPFS bool, showBCM bool,
	showDiffMap bool, showComparisons bool, showHeader bool, showSlots bool, showTableSchema bool,
	showTableContent bool, showTableAllocation string,
	showTableIndex bool, showPageStats bool, showIndex bool, toTableRow int,
	showTimeline bool,
	skippedTableRows int, selectedTableRows []int, showcarved bool, showTableLDF bool,
	showLDF bool, tabletype string, raw bool, colnames []string,
	exportFormat string, exportBlob bool, exportPath string, exportIndex bool,
	exportSchema bool, rowPageInfo bool, rowLogInfo bool,
	sortByLSN string,
	walkpageLSN string, walkLSN string, rowLinkedLogInfo bool, showPageLDF bool) {

	PM.Timelines = make(map[string]*timeline.Timeline)

	PM.reporter = reporter.Reporter{
		ShowDBInfo:          showDBInfo,
		ShowGamExtents:      showGamExtents,
		ShowSGamExtents:     showSGamExtents,
		ShowIAMExtents:      showIAMExtents,
		ShowDataCols:        showDataCols,
		ShowPFS:             showPFS,
		ShowBCMExtents:      showBCM,
		ShowDiffMapExtents:  showDiffMap,
		ShowComparisons:     showComparisons,
		ShowHeader:          showHeader,
		ShowSlots:           showSlots,
		ShowTableSchema:     showTableSchema,
		ShowTableContent:    showTableContent,
		ShowTableAllocation: showTableAllocation,
		ShowTableIndex:      showTableIndex,
		ShowPageStats:       showPageStats,
		ShowPageLDF:         showPageLDF,
		ShowRowPageInfo:     rowPageInfo,
		ShowRowLogInfo:      rowLogInfo,
		ShowLinkedLogInfo:   rowLinkedLogInfo,
		ShowIndex:           showIndex,
		ShowTimeline:        showTimeline,
		ToTableRow:          toTableRow,
		SkippedTableRows:    skippedTableRows,
		SelectedTableRows:   selectedTableRows,
		ShowCarved:          showcarved,
		ShowTableLDF:        showTableLDF,
		ShowLDF:             showLDF,
		TableType:           tabletype,
		Raw:                 raw,
		ShowColNames:        colnames,
		SortByLSN:           sortByLSN,
		WalkPageLSN:         walkpageLSN,
		WalkLSN:             walkLSN,
	}

	PM.Exporter = exporter.Exporter{
		Format:        exportFormat,
		Blobs:         exportBlob,
		Path:          exportPath,
		Index:         exportIndex,
		Schema:        exportSchema,
		PageInfo:      rowPageInfo,
		LogInfo:       rowLogInfo,
		LinkedLogInfo: rowLinkedLogInfo,
		FromRow:       skippedTableRows,
		ToRow:         toTableRow,
		RowRangeSet:   skippedTableRows != 0 || toTableRow != -1,
	}

}

func (PM *ProcessManager) SetExportPath(path string) {
	PM.Exporter.Path = path
}

func (PM *ProcessManager) SetShowCarve(showcarve bool) {
	PM.reporter.ShowCarved = showcarve
}

func (PM *ProcessManager) ProcessBAKFiles(bakPayloads []string) int {
	var database db.Database
	totalProcessedPages := 0
	PM.Databases = make(map[string]db.Database)
	for _, bakPayload := range bakPayloads {
		database = db.Database{BakName: bakPayload}
		processedPages, err := database.ProcessBAK(false)
		if err != nil {
			continue
		}
		totalProcessedPages += processedPages
		database.ProcessSystemTables()
		database.LinkPartitionIdToObjectId()
		PM.Databases[utils.StringifyGUID(database.BindingID[:])] = database
	}
	return totalProcessedPages

}

func (PM *ProcessManager) ProcessDBFiles(mdffiles []string, ldffiles []string,
	selectedPages []int, fromPage int, toPage int, carve bool) int {

	var dbkey string

	processedPages := 0
	// ensure one to one match
	PM.Databases = make(map[string]db.Database)
	PM.logFiles = nil
	for _, inputFile := range mdffiles {

		database := db.Database{Fname: inputFile}

		/*processing pages stage */
		totalProcessedPages, err := database.ProcessMDF(selectedPages, fromPage, toPage, carve)
		if err != nil {
			fmt.Printf("Database error %s\n", err.Error())
			continue
		}

		if totalProcessedPages == 0 {
			fmt.Printf("no pages found skipped processing\n")
			continue
		}

		database.ProcessSystemTables()
		database.LinkPartitionIdToObjectId()

		processedPages += totalProcessedPages

		dir, _ := filepath.Split(inputFile)

		keyb := append([]byte(dir), database.DbiCheckptLSN.ToBytes()...)
		sum := md5.Sum(keyb)

		key := fmt.Sprintf("%s_%s", database.GetBindingID(), hex.EncodeToString(sum[:]))

		PM.Databases[key] = database
	}

	for _, inputFile := range ldffiles {
		dir, _ := filepath.Split(inputFile)

		logdb := new(db.LogDB)
		ldfRecordsProcessed, err := logdb.ProcessLDF(inputFile, carve)
		if err != nil {
			fmt.Printf("skipping processing of ldf file %s due to error %s \n", inputFile, err)
			continue

		} else {
			fmt.Printf("processed %d log records from ldf file %s \n", ldfRecordsProcessed, inputFile)

		}
		if PM.Exporter.IncludeLogRecords {
			PM.logFiles = append(PM.logFiles, processedLogFile{
				sourceFile: inputFile,
				records:    logdb.GetRecords(),
			})
		}

		beginLSN, _, err2 := logdb.GetDbiCheckptLSNRange()
		if err2 != nil {
			fmt.Printf("skipping processing of ldf file %s due to error getting calculated DbiCheckpt LSN %s \n", inputFile, err2)
			continue
		}

		minLsn, _ := logdb.GetMinLSN(beginLSN)

		keyb := append([]byte(dir), beginLSN.ToBytes()...)
		sum := md5.Sum(keyb)

		dbkey = fmt.Sprintf("%s_%s", logdb.GetBindingID(), hex.EncodeToString(sum[:]))

		database, ok := PM.Databases[dbkey]

		//located db sharing the same binding id and directory with the ldf file
		if ok {
			logger.Mslogger.Info(fmt.Sprintf("Located ldf file %s with matching dbkey %s",
				inputFile, dbkey))

			database.UpdateState(minLsn)

			database.LogDB = logdb
			database.Lname = inputFile

			//need to confirm that the checkpoint LSN is valid before adding log records to database and correlating with pages

			database.AddLogRecords()
			fmt.Printf("Correlating log records to pages for database %s \n", database.Name)
			database.CorrelateLDFToPages(PM.CorrelationEngine[dbkey].ByPage)

			PM.Databases[dbkey] = database

		} else {
			for _, database := range PM.Databases {
				//already matched skip
				if database.Lname != "" {
					continue
				}
				//same database
				dbdir, _ := filepath.Split(database.Fname)
				if database.GetBindingID() == logdb.GetBindingID() && dir == dbdir {
					logdb.LocateDirtyPages(database.DbiCheckptLSN)
					fmt.Printf(`cannot locate last completed checkpoint LSN %s in log file %s for database %s \n`,
						database.DbiCheckptLSN.ToStr(), inputFile, database.Name)
				}

			}

		}

	}

	return processedPages

}

func (PM *ProcessManager) FilterDatabases(pageType string, systemTables string) {
	for guid, database := range PM.Databases {
		if pageType != "" {
			database.FilterPagesByTypeMutable(pageType) //mutable

		}

		if systemTables != "" {
			database.FilterPagesBySystemTables(systemTables)

		}

		PM.Databases[guid] = database
	}

}

func (PM *ProcessManager) ProcessTables() (int, int) {
	totalTables := 0
	totalRows := 0

	for guid, database := range PM.Databases {
		wg := new(sync.WaitGroup)
		ctx, cancel := context.WithCancel(context.Background())

		var listener2 <-chan *db.Table
		tablesCH := make(chan *db.Table, CHANNEL_SIZE)

		broadcaster := channels.NewBroadcastServer(ctx, tablesCH)

		if database.Tables == nil {
			database.Tables = make([]*db.Table, 0, len(database.GetTablesInfo()))
		}

		msg := fmt.Sprintf("Processing tables of database %s from %s ", database.Name, database.Fname)
		fmt.Printf("%s \n", msg)
		mslogger.Mslogger.Info(msg)

		listener2 = broadcaster.Subscribe()

		go database.ProcessTables(ctx, PM.TableConfiguration.SelectedTables, PM.TableConfiguration.SelectedType,
			tablesCH, PM.TableConfiguration.SelectedPages)

		wg.Add(1)
		go func(wgs *sync.WaitGroup) {
			defer wgs.Done()
			for table := range listener2 {

				database.Tables = append(database.Tables, table)
				totalRows += len(table.Rows)

			}
			totalTables += len(database.Tables)
			PM.Databases[guid] = database
		}(wg)

		wg.Wait()
		cancel()
	}

	return totalTables, totalRows
}

func (PM ProcessManager) ProcessTablesSystemInfo() {
	for _, database := range PM.Databases {
		TablesSystemInfo := database.ProcessTablesSystem(PM.TableConfiguration.SelectedTables, PM.TableConfiguration.SelectedType)
		fmt.Printf("Database %s Tables System Info:\n", database.Name)
		for tablename, info := range TablesSystemInfo {
			fmt.Printf("\nTable: %s\nInfo: %s", tablename, info)
		}
	}
}

func (PM ProcessManager) ShowTableInfo() {
	for _, database := range PM.Databases {
		tablesCH := make(chan *db.Table, len(database.Tables))
		for _, table := range database.Tables {
			tablesCH <- table
		}
		close(tablesCH)

		wg := new(sync.WaitGroup)
		wg.Add(1)
		go PM.reporter.ShowTableInfo(wg, tablesCH)
		wg.Wait()
	}

}

func (PM ProcessManager) ExportTables(selectedTableRows []int) {
	if PM.Exporter.Path == "" {
		return
	}

	for _, database := range PM.Databases {
		if len(database.Tables) == 0 {
			continue
		}

		tablesCH := make(chan *db.Table, len(database.Tables))
		for _, table := range database.Tables {
			tablesCH <- table
		}
		close(tablesCH)

		wg := new(sync.WaitGroup)
		wg.Add(1)
		databaseFolder := ""
		sourceFilename := filepath.Base(database.Fname)
		dbFolderName := strings.TrimSuffix(sourceFilename, filepath.Ext(sourceFilename))
		go PM.Exporter.Export(wg, selectedTableRows, PM.TableConfiguration.SelectedColumns,
			dbFolderName, sourceFilename, databaseFolder, database.Name, tablesCH)
		wg.Wait()
	}

}

// ExportTimelines writes each built timeline using the configured exporter.
func (PM ProcessManager) ExportTimelines() error {
	if len(PM.Timelines) == 0 {
		return fmt.Errorf("no timelines are available to export")
	}
	for databaseID, databaseTimeline := range PM.Timelines {
		database, ok := PM.Databases[databaseID]
		if !ok {
			return fmt.Errorf("no database found for timeline %q", databaseID)
		}
		sourceFilename := filepath.Base(database.Fname)
		sourceName := strings.TrimSuffix(sourceFilename, filepath.Ext(sourceFilename))
		if err := PM.Exporter.ExportTimeline(sourceName, database.Name, databaseTimeline); err != nil {
			return err
		}
	}
	return nil
}

func (PM ProcessManager) ExportLogRecords() error {
	if !PM.Exporter.IncludeLogRecords {
		return nil
	}
	if PM.Exporter.Path == "" {
		return fmt.Errorf("log-record export requires an export path")
	}
	if len(PM.logFiles) == 0 {
		return fmt.Errorf("no LDF records were processed for export")
	}
	for _, logFile := range PM.logFiles {
		if err := PM.Exporter.ExportLogRecords(logFile.sourceFile, logFile.records); err != nil {
			return err
		}
	}
	return nil
}

func (PM *ProcessManager) Correlate() {
	for guid, database := range PM.Databases {
		if database.LogDB == nil {
			continue
		}

		logRecords := database.LogDB.GetRecords()
		engine := correlation.CorrelationEngine{}
		engine.CorrelateRecords(logRecords, database.PartitionIdToObjectID)
		PM.CorrelationEngine[guid] = engine

	}

}

func (PM *ProcessManager) BuildTimelines() {
	for guid, database := range PM.Databases {
		if database.LogDB == nil {
			continue
		}
		tm := timeline.Timeline{}
		tablePages := make(map[uint32]struct {
			ObjectId int32
			Name     string
		})

		tableCreationDates := make(map[int32]struct {
			CreationDate, Name string
		})

		rowsByID := make(timeline.TableRows)
		pagesByID := make(map[uint32]*page.Page)

		for _, table := range database.Tables {

			tableCreationDates[table.ObjectId] = struct {
				CreationDate, Name string
			}{
				CreationDate: table.CreationDate,
				Name:         table.Name,
			}

			nofCorrelatedRecords := table.AddChangesHistory(PM.CorrelationEngine[guid].ByObjectID,
				database.PagesPerAllocUnitID)

			for _, pagesPerType := range table.PageIDsPerType {
				for _, pageID := range pagesPerType {
					tablePages[pageID] = struct {
						ObjectId int32
						Name     string
					}{
						ObjectId: table.ObjectId,
						Name:     table.Name,
					}
				}

			}

			for _, pageID := range table.PageIDsPerType["INDEX"] {
				tablePages[pageID] = struct {
					ObjectId int32
					Name     string
				}{
					ObjectId: table.ObjectId,
					Name:     table.Name,
				}

			}
			for _, row := range table.Rows {
				if row == nil {
					continue
				}
				key := timeline.TableRowKey{ObjectID: table.ObjectId, RowID: row.RowId}
				rowsByID[key] = row
			}

			if nofCorrelatedRecords > 0 {
				msg := fmt.Sprintf("Correlated %d records to table %s for database %s", nofCorrelatedRecords, table.Name, database.Name)
				logger.Mslogger.Info(msg)
				fmt.Printf("%s\n", msg)
			}

		}

		node := database.PagesPerAllocUnitID.GetHeadNode()
		for node != nil {
			for idx := range node.Pages {
				page := &node.Pages[idx]
				pagesByID[page.Header.PageId] = page
			}
			node = node.Next
		}

		tm.AddEvents(PM.CorrelationEngine[guid], pagesByID,
			tablePages, rowsByID, tableCreationDates)

		PM.Timelines[guid] = &tm
		PM.Databases[guid] = database

	}
}

func (PM ProcessManager) GetDatabaseNames() []string {
	var databaseNames []string
	for _, db := range PM.Databases {
		databaseNames = append(databaseNames, db.Name)
	}
	return databaseNames
}

func (PM ProcessManager) ShowInfo(selectedPages []uint32, filterlop string) error {
	for _, database := range PM.Databases {
		PM.reporter.ShowPageInfo(database, selectedPages, filterlop)
		PM.reporter.ShowLDFInfo(database, selectedPages, filterlop)
	}
	for _, timeline := range PM.Timelines {
		if err := PM.reporter.ShowTimelineInfo(timeline); err != nil {
			return err
		}
	}
	return nil
}

func (PM ProcessManager) NewBroadcastServer(ctx context.Context, source <-chan int) {

}

func (PM ProcessManager) Show(selectedPageIds []uint32, filter_lop string) error {

	PM.ShowTableInfo()

	if err := PM.ShowInfo(selectedPageIds, filter_lop); err != nil {
		return err
	}

	if PM.reporter.ShowComparisons {
		PM.ShowComparisons()
	}

	return nil
}
