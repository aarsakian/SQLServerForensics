package db

import (
	"MSSQLParser/correlation"
	"MSSQLParser/data"
	tables "MSSQLParser/db/tables"
	LDF "MSSQLParser/ldf"
	"MSSQLParser/logger"
	mslogger "MSSQLParser/logger"
	"MSSQLParser/page"
	"MSSQLParser/utils"
	"cmp"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"sync"
)

type PageIDsPerTypeMap map[string][]uint32

type Table struct {
	Name                           string
	ObjectId                       int32
	Type                           string
	Rows                           []*tables.Row
	AllocationUnitIdTopartitionId  map[uint64]uint64
	PartitionIdToAllocationsUnitId map[uint64][]uint64
	Schema                         []tables.Column
	Indexes                        []tables.Index
	VarLenCols                     []int
	PageIDsPerType                 PageIDsPerTypeMap //pageType ->pageID
	IndexType                      string
	CreationDate                   string
	ModifiedDate                   string
}

type ByRowId []tables.ColMap

type ByColOrder []tables.Column

type ByOffsetOrder []tables.Column

func (b ByColOrder) Less(i, j int) bool {

	return b[i].Id < b[j].Id
}

func (b ByColOrder) Swap(i, j int) {

	b[i], b[j] = b[j], b[i]
}

func (b ByColOrder) Len() int {
	return len(b)

}

type ByActionDate []tables.Row

func (row ByActionDate) Less(i, j int) bool {

	return row[i].LogDate.Before(row[j].LogDate)
}

func (row ByActionDate) Swap(i, j int) {

	row[i], row[j] = row[j], row[i]
}

func (row ByActionDate) Len() int {
	return len(row)

}

func (table Table) sortByColOrder() {
	// sort by col order
	sort.Sort(ByColOrder(table.Schema))
}

func (table *Table) sortByOffsetOrder(partitionId uint64) error {
	for _, c := range table.Schema {
		if c.OffsetMap == nil {
			return errors.New("nil offsetmap")
		}
	}
	slices.SortFunc(table.Schema, func(c1, c2 tables.Column) int {
		c1_offset := c1.OffsetMap[uint64(partitionId)]
		c2_offset := c2.OffsetMap[uint64(partitionId)]

		return cmp.Compare(c1_offset, c2_offset)

	})
	return nil

}

type OrderedRows []tables.Row

type partitionPageKey struct {
	PartitionID uint64
	PageID      uint32
}

func (table Table) doesNotHaveVarLenCols() bool {
	for _, c := range table.Schema {
		if !c.IsStatic() {
			return false
		}
	}
	return true
}

func (table *Table) udateColIndex(sysiscols tables.SysIsCols) {
	for _, sysiscol := range sysiscols {
		for indexIdx, indexInfo := range table.Indexes {
			if indexInfo.Id != sysiscol.Idminor {
				continue
			}
			for idx, col := range table.Schema {
				if col.Id != uint16(sysiscol.Intprop) {
					continue

				}
				table.Indexes[indexIdx].Columns = append(table.Indexes[indexIdx].Columns,
					&table.Schema[idx])

			}

		}

	}
}

func (table *Table) AddChangesHistory(byObjectID map[int32][]*correlation.CorrelatedRecord,
	pagesPerAllocUnitID page.PagesPerId[uint64]) int {

	correlatedRecords := byObjectID[table.ObjectId]
	partitionIDToMap := make(map[partitionPageKey]*page.Page)
	rowsByRowID := make(map[utils.RowId]*tables.Row)

	nofCorrelatedRecords := 0

	for _, row := range table.Rows {
		rowsByRowID[row.RowId] = row
	}

	for _, record := range correlatedRecords {
		if record.ObjectID != table.ObjectId {
			continue
		}

		if record.RowId != nil {
			rowKey := *record.RowId
			rowKey.FileId = 0

			allocunitids := table.PartitionIdToAllocationsUnitId[record.PartitionId]
			for _, alloc := range allocunitids {
				pagesPerIdNode := pagesPerAllocUnitID.Lookup[alloc]
				if pagesPerIdNode == nil {
					msg := fmt.Sprintf("Allocation unit id %d not found in pages per allocation unit id for partition id %d and record LSN %s",
						alloc, record.PartitionId, record.LSN.ToStr())
					mslogger.Mslogger.Warning(msg)
					continue
				}
				pageRecord, err := pagesPerIdNode.GetPage(record.RowId.PageId)
				if err != nil {
					continue
				}
				key := partitionPageKey{PartitionID: record.PartitionId, PageID: record.RowId.PageId}
				partitionIDToMap[key] = &pageRecord
			}

			key := partitionPageKey{PartitionID: record.PartitionId, PageID: record.RowId.PageId}
			page, ok := partitionIDToMap[key]
			if !ok {
				continue
			}

			if row := rowsByRowID[rowKey]; row != nil {

				if !row.LSN.Equals(record.LogRecord.CurrentLSN) {

					row.AddLogBasedRow(record.LogRecord)
				}

			} else {
				//not existing row add to table
				table.AddLogBasedRow(record.LogRecord, page.Header.LSN)
			}
			nofCorrelatedRecords++
		}
	}

	//second pass to update existing rows with log records
	for _, record := range correlatedRecords {

		if record.RowId != nil {
			rowKey := *record.RowId
			rowKey.FileId = 0

			if row := rowsByRowID[rowKey]; row != nil {

				row.UpdateRowDataWithLogRecord(record.LogRecord, table.Schema)
			}
		}

	}

	return nofCorrelatedRecords

}

func (table Table) GetAllocatedPageIds() []uint32 {
	var allocatedPages []uint32
	for _, pages := range table.PageIDsPerType {
		for _, pageId := range pages {
			allocatedPages = append(allocatedPages, pageId)
		}
	}
	return allocatedPages
}

func (table *Table) AddLogBasedRow(record *LDF.Record, lsn utils.LSN) {

	switch record.GetOperationType() {
	case "LOP_DELETE_ROW":
		_ = table.AddPurgedRow(*record, true, lsn)

	case "LOP_INSERT_ROW":
		table.AddRow(record, true)

	}

}

func (table *Table) addIndex(indexInfo tables.SysIdxStats, hasallocunits bool, sysallocunits []tables.SysAllocUnits) {
	//determine key size
	keysize := uint32(0)
	for _, col := range table.Schema {
		if uint32(col.Id) == indexInfo.Indid {
			keysize = uint32(col.Size)
			break
		}
	}
	tableIndex := tables.Index{Id: indexInfo.Indid, Name: indexInfo.GetName(), KeySize: uint32(keysize),
		IsClustered: indexInfo.Type == 1}

	if hasallocunits {
		for _, sysallocunit := range sysallocunits {
			tableIndex.AddAllocatedPages(sysallocunit)

		}
	}

	table.Indexes = append(table.Indexes, tableIndex)

}

func (table *Table) setIndexContent(indexPages page.PagesPerId[uint32]) []uint32 {
	var indexedDataPages []uint32

	for idx := range table.Indexes {
		if !table.Indexes[idx].IsClustered {
			continue
		}

		indexedDataPages = table.Indexes[idx].Populate(indexPages)

	}

	return indexedDataPages

	/*for _, indexrow := range page.IndexRows {

		if indexrow.NoNLeaf == nil {
			continue
		}

		data := indexrow.NoNLeaf.KeyValue

			if tindex.IsClustered && int(c.Size) != len(indexrow.NoNLeaf.KeyValue)-4 && //4 bytes to ensure uniqueness of cluster key
				int(c.Size) != len(indexrow.NoNLeaf.KeyValue) {
				break
			}
			keystr := c.toString(indexrow.NoNLeaf.KeyValue)
			if keystr == "0" { //?
				break
			}

		for rowid, row := range table.Rows {
			startOffset := 0
			located := false
			for _, c := range tindex.columns {
				//must match every column in the index
				if c.toString(row.ColMap[c.Name].Content) !=
					c.toString(data[startOffset:startOffset+int(c.Size)]) {

					located = false
					break
				}
				located = true
				startOffset += int(c.Size)
			}
			if located {
				table.orderedRows = append(table.orderedRows, &table.Rows[rowid])
			}

		}

	}

	*/

}

func (table *Table) AddRow(record *LDF.Record, carved bool) {

	lobPages := page.PagesPerId[uint32]{}
	textLobPages := page.PagesPerId[uint32]{}
	colMap := make(tables.ColMap)

	for _, col := range table.Schema {
		if record.Lop_Insert_Delete.DataRow == nil {
			lsn := record.CurrentLSN.ToStr()
			msg := fmt.Sprintf("Lop Insert Record missing DataRow %s", lsn)
			mslogger.Mslogger.Warning(msg)
			continue
		}

		colval, e := col.AddContent(*record.Lop_Insert_Delete.DataRow, lobPages, textLobPages, record.Lop_Insert_Delete.PartitionID)
		if e == nil {
			colMap[col.Name] = tables.ColData{Content: colval}
		}

	}

	loggedOperation := "Inserted at "
	loggedOperation += record.GetBeginCommitDate()
	loggedOperation += fmt.Sprintf(" commited at %s", record.GetEndCommitDate())

	table.Rows = append(table.Rows, &tables.Row{ColMap: colMap,
		LoggedOperation: loggedOperation,
		RowId:           record.Lop_Insert_Delete.RowId,
		LogDate:         record.GetBeginCommitDateObj(), Carved: carved, Logged: true})
}

func (table *Table) AddPurgedRow(record LDF.Record, carved bool, lsn utils.LSN) error {
	foundRowMatch := false

	loggedOperation := "Deleted at " + record.GetBeginCommitDate() +
		fmt.Sprintf(" commited at %s previous slot %d", record.GetEndCommitDate(),
			record.Lop_Insert_Delete.RowId.SlotNumber)
	if record.Lop_Insert_Delete.DataRow == nil {
		msg := fmt.Sprintf("Table %s and record LSN %s with LOP_INSERT_DELETE has no datarow",
			table.Name, record.CurrentLSN.ToStr())
		mslogger.Mslogger.Warning(msg)
		return errors.New(msg)

	}
	row := table.ProcessRow(*record.Lop_Insert_Delete.DataRow,
		page.PagesPerId[uint32]{}, page.PagesPerId[uint32]{}, record.Lop_Insert_Delete.PartitionID, lsn)

	//before adding a purged row check if the same row was carved
	for rowid, existingRow := range table.Rows {
		if !existingRow.Carved {
			continue
		}
		if reflect.DeepEqual(existingRow.ColMap, row.ColMap) {
			existingRow.Carved = carved
			existingRow.Logged = true
			existingRow.LoggedOperation = loggedOperation
			existingRow.LogDate = record.GetBeginCommitDateObj()
			table.Rows[rowid] = existingRow

			foundRowMatch = true
		}
	}

	if !foundRowMatch {
		row.RowId = record.Lop_Insert_Delete.RowId
		row.Carved = carved
		row.Logged = true
		row.LoggedOperation = loggedOperation
		row.LogDate = record.GetBeginCommitDateObj()
		table.Rows = append(table.Rows, &row)
	}

	return nil
}

func (table *Table) addColumn(column tables.Column) {

	table.Schema = append(table.Schema, column)

}

func (table *Table) setVarLenCols() {

	vid := 0
	for idx := range table.Schema {
		if table.Schema[idx].IsStatic() {
			continue
		}
		if table.Schema[idx].IsComputed {
			continue
		}
		table.Schema[idx].VarLenOrder = uint16(vid)

		vid++
	}
}

func (table *Table) setMetadataBlobs(sysobjvalues []tables.SysObjValues) {

	for _, sysobjvalue := range sysobjvalues {
		// metadata fragment
		if sysobjvalue.Valclass == 2 && int(sysobjvalue.Subobjid-1) < len(table.Schema) {
			for colidx := range table.Schema {
				if table.Schema[colidx].Id != uint16(sysobjvalue.Subobjid) {
					continue
				}
				table.Schema[colidx].Computed = &tables.Computed{Definition: string(sysobjvalue.Imageval[:])}
			}

		}

	}

}

func (table *Table) addColumns(columns []tables.SysColpars) {

	for _, col := range columns {

		codepage, _, err := utils.LocateEncoding(fmt.Sprintf("%d", col.Collationid))

		if err == nil {

			table.addColumn(tables.Column{Name: col.GetName(), Type: col.GetType(),
				Size: int16(col.Length), Id: col.Colid, CollationId: col.Collationid,
				Charmap:   utils.LocateWindowsCharmap(codepage),
				CodePage:  codepage,
				Precision: col.Prec, Scale: col.Scale,
				OffsetMap:    map[uint64]int16{},
				IsNullable:   col.IsNullable(),
				IsAnsiPadded: col.IsAnsiPadded(),
				IsIdentity:   col.IsIdentity(),
				IsRowGUIDCol: col.IsRowGUIDCol(),
				IsComputed:   col.IsComputed(),
				IsColumnSet:  col.IsColumnSet(),
				IsFilestream: col.IsFilestream(),
				IsPersisted:  col.IsPersisted(),
			})

		} else {
			table.addColumn(tables.Column{Name: col.GetName(), Type: col.GetType(),
				Size: int16(col.Length), Id: col.Colid, CollationId: col.Collationid,
				Precision: col.Prec, Scale: col.Scale,
				IsNullable: col.IsNullable(),
				OffsetMap:  map[uint64]int16{}, IsAnsiPadded: col.IsAnsiPadded(),
				IsIdentity: col.IsIdentity(), IsRowGUIDCol: col.IsRowGUIDCol(),
				IsComputed: col.IsComputed(), IsColumnSet: col.IsColumnSet(),
				IsFilestream: col.IsFilestream(), IsPersisted: col.IsPersisted()})
		}

	}

}

func (table Table) printSchema() {
	if table.Schema != nil {

		fmt.Printf("Static cols \n")
		for _, col := range table.Schema {
			if !col.IsStatic() {
				continue
			}
			fmt.Printf(" | %s %s Padded %t Identity %t RowGUID %t Computed %t Filestream %t",
				col.Name, col.Type, col.IsAnsiPadded, col.IsIdentity, col.IsRowGUIDCol, col.IsComputed, col.IsFilestream)
		}
		fmt.Printf("\nDynamic cols\n")
		for _, col := range table.Schema {
			if col.IsStatic() {
				continue
			}
			fmt.Printf("| %s %s Padded %t Identity %t RowGUID %t Computed %t Filestream %t",
				col.Name, col.Type, col.IsAnsiPadded, col.IsIdentity, col.IsRowGUIDCol, col.IsComputed, col.IsFilestream)
		}
		fmt.Printf("\n")
	}

}

func (table Table) printTableInfo() {
	fmt.Printf("table index type %s \n", table.IndexType)
	fmt.Printf("objectID %d \n",
		table.ObjectId)
	fmt.Printf("Partition ids:\n")
	for _, partitionId := range table.AllocationUnitIdTopartitionId {
		fmt.Printf("%d \n", partitionId)
	}

	fmt.Print("Allocation unit ids \n")
	for allocationUnitId := range table.AllocationUnitIdTopartitionId {
		fmt.Printf("%d \n", allocationUnitId)
	}

}

func (table Table) Show(showSchema bool, showContent bool,
	showAllocation string, showIndex bool, tabletype string, showtorow int, skiprows int,
	showrows []int, showcarved bool, showtableldf bool, showcolnames []string, showrawdata bool,
	showRowPageInfo, showRowLogInfo, showRowLinkedLogInfo bool) {
	//the order of presentation
	table.sortByColOrder()

	if showSchema || showContent || showtableldf || showAllocation != "" {
		fmt.Printf("Table %s\n", table.Name)
	}
	if showSchema {
		table.printSchema()
	}
	if showContent {

		fmt.Printf("(l) - logged (c) - carved\n")
		table.printHeader(showcolnames, showtableldf, showRowPageInfo, showRowLogInfo, showRowLinkedLogInfo)
		table.printData(showtorow, skiprows, showrows, showcarved, showtableldf, showcolnames, showrawdata,
			showRowPageInfo, showRowLogInfo, showRowLinkedLogInfo)
		table.cleverPrintData()
	}
	if showtableldf {
		table.printLog()
	}

	if showIndex {
		table.printIndexes()
	}

	switch showAllocation {
	case "sorted":
		table.printAllocationSorted()
	case "links":
		table.printAllocationWithLinks()
	case "simple":
		table.printAllocation()
	}

}

func (table Table) printLog() {
	fmt.Printf("Table %s log records\n", table.Name)
	for id, record := range table.Rows {
		if record.Logged {
			fmt.Printf("Row %d logged operation %s at %s\n", id+1, record.LoggedOperation, record.LogDate)

		}
	}

}

func (table Table) printAllocationWithLinks() {
	table.printTableInfo()

	fmt.Print("Page Ids\n")

	for pageType, pagesType := range table.PageIDsPerType {
		slices.Sort(pagesType)
		if len(pagesType) == 0 {
			continue
		}
		fmt.Printf("%s", pageType)
		/*for _, pageId := range pagesType {
			fmt.Printf(" %d <- %d -> %d", pages[pageId].GetPrevPage(), pageId, pages[pageId].GetNextPage())
		}*/
		fmt.Print("\n")
	}
	fmt.Print("\n")

}

func (table Table) printAllocation() {
	table.printTableInfo()

	fmt.Print("Page Ids\n")

	for pageType, pagesType := range table.PageIDsPerType {

		if len(pagesType) == 0 {
			continue
		}
		fmt.Printf("%s:\n", pageType)
		for _, pageId := range pagesType {
			fmt.Printf(" %d\t", pageId)
		}
		fmt.Print("\n")
	}

}

func (table Table) printAllocationSorted() {
	table.printTableInfo()

	fmt.Print("Page Ids\n")

	for pageType, pagesType := range table.PageIDsPerType {
		slices.Sort(pagesType)

		if len(pagesType) == 0 {
			continue
		}
		fmt.Printf("%s", pageType)
		for _, pageId := range pagesType {
			fmt.Printf(" %d", pageId)
		}
		fmt.Print("\n")
	}
	fmt.Print("\n")

}

func (table Table) GetHeader(colnames []string) []string {
	var names []string
	for _, c := range table.Schema {

		for _, colname := range colnames {
			if colname != "" && colname != c.Name {
				continue
			}
			names = append(names, c.Name)
		}
		if len(colnames) == 0 {
			names = append(names, c.Name)
		}
	}
	names = append(names, "log information")
	names = append(names, "page Id : Slot Number")
	return names

}

func (table Table) GetRecords(wg *sync.WaitGroup, selectedRows []int, colnames []string,
	records chan<- utils.Record) {
	defer wg.Done()

	locatedRow := true
	table.sortByColOrder()
	for rowidx, row := range table.Rows {
		var record utils.Record

		for _, rownum := range selectedRows {
			if rowidx+1 == rownum {
				locatedRow = true
				break
			} else {
				locatedRow = false
			}
		}

		if len(selectedRows) != 0 && !locatedRow {
			continue
		}

		vals := table.GetVals(row, colnames)
		loggedCellData := table.GetLoggedCellData(row, colnames)

		pageInfo := []string{strconv.FormatUint(uint64(row.RowId.PageId), 10),
			strconv.FormatUint(uint64(row.RowId.SlotNumber), 10)}

		var loggedRecords []utils.LinkedLogRecord
		for linkedRow := row.PrevRow; linkedRow != nil; linkedRow = linkedRow.PrevRow {
			loggedRecords = append(loggedRecords, utils.LinkedLogRecord{Vals: table.GetVals(linkedRow, nil),
				LoggedOperation: linkedRow.LoggedOperation,
				LSN:             linkedRow.LSN})
		}
		for linkedRow := row.ForwardRow; linkedRow != nil; linkedRow = linkedRow.ForwardRow {
			loggedRecords = append(loggedRecords, utils.LinkedLogRecord{Vals: table.GetVals(linkedRow, nil),
				LoggedOperation: linkedRow.LoggedOperation,
				LSN:             linkedRow.LSN})
		}

		slices.SortFunc(loggedRecords, func(first, second utils.LinkedLogRecord) int {
			return cmp.Or(cmp.Compare(first.LSN.P1, second.LSN.P1),
				cmp.Compare(first.LSN.P2, second.LSN.P2),
				cmp.Compare(first.LSN.P3, second.LSN.P3))
		})

		record = utils.Record{Vals: vals, Carved: row.Carved, Logged: row.Logged,
			LoggedCellData: loggedCellData, LoggedOperation: row.LoggedOperation,
			PageInfo: pageInfo, LinkedLogRecords: loggedRecords}

		records <- record
	}
	close(records)
}

func (table Table) GetVals(row *tables.Row, colnames []string) []string {
	var vals []string
	for _, c := range table.Schema {

		if len(colnames) == 0 {
			colData := row.ColMap[c.Name]

			vals = append(vals, c.ToString(colData.Content))
		}

		for _, colname := range colnames {
			if colname != "" && colname != c.Name {
				continue
			}
			colData := row.ColMap[c.Name]
			if c.IsComputed && !c.IsPersisted {
				vals = append(vals, c.Computed.Definition)
				continue
			}
			vals = append(vals, c.ToString(colData.Content))
		}

	}
	return vals
}

func (table Table) GetLoggedCellData(row *tables.Row, colnames []string) []utils.LoggedCellData {
	var loggedCellData []utils.LoggedCellData
	appendColumnData := func(column tables.Column) {

		colData := row.ColMap[column.Name]

		if colData.LoggedColData == nil {
			loggedCellData = append(loggedCellData, utils.LoggedCellData{})
			return
		}

		if int(column.Size) != len(colData.LoggedColData.Content) {
			mslogger.Mslogger.Warning(fmt.Sprintf("Content size mismatch declared %d actual %d at column %s",
				column.Size, len(colData.LoggedColData.Content), column.Name))
			return
		}

		loggedCellData = append(loggedCellData, utils.LoggedCellData{
			Value:    column.ToString(colData.LoggedColData.Content),
			HasValue: true,
		})
	}

	for _, column := range table.Schema {
		if len(colnames) == 0 {
			appendColumnData(column)
		}
		for _, colname := range colnames {
			if colname != "" && colname != column.Name {
				continue
			}
			appendColumnData(column)
		}
	}
	return loggedCellData
}

func (table Table) GetBlobs(wg *sync.WaitGroup, selectedRows []int, blobs chan<- utils.Blob) {
	defer wg.Done()
	for rowid, row := range table.Rows {
		if len(selectedRows) != 0 {
			selected := slices.Contains(selectedRows, rowid+1)
			if !selected {
				continue
			}
		}

		for _, c := range table.Schema {
			if c.Type != "image" && c.Type != "varbinary" {
				continue
			}
			colData := row.ColMap[c.Name]

			blobs <- utils.Blob{Name: c.Name, Content: colData.Content, Id: rowid}
		}
	}
	close(blobs)

}

func (table *Table) SetIndexType() {
	table.IndexType = "Heap"
	for _, tindex := range table.Indexes {
		if tindex.IsClustered {
			table.IndexType = "Clustered"
			break
		}

	}

}

func (table Table) printHeader(showcolnames []string, showldf, showRowPageInfo, showRowLogInfo, showRowLinkedLogInfo bool) {
	for _, c := range table.Schema {
		if len(showcolnames) == 0 {
			fmt.Printf("%s ", c.Name)
			continue
		}
		for _, showcolname := range showcolnames {
			if showcolname != "" && showcolname != c.Name {
				continue
			}
			fmt.Printf("%s ", c.Name)
		}

	}
	if showldf || showRowLogInfo {
		fmt.Printf("log information ")
	}
	if showRowPageInfo {
		fmt.Printf("page Id : Slot Number ")
	}

	if showRowLinkedLogInfo {
		fmt.Print("Log-based linked row")
	}

	fmt.Printf("\n")
}

func (table Table) printIndexes() {
	fmt.Printf("Table Index names\n")
	for _, tindex := range table.Indexes {
		if tindex.IsClustered {
			fmt.Printf(" Clustered ")
		} else {
			fmt.Printf(" Statistics ")
		}
		fmt.Printf("%s \n cols:", tindex.Name)
		for _, c := range tindex.Columns {
			fmt.Printf("%s ", c.Name)
		}

		fmt.Printf("\n")

		for idx, row := range tindex.Rows {
			fmt.Printf("%d: ", idx+1)
			for _, c := range tindex.Columns {
				colData := row.ColMap[c.Name]
				c.Print(colData.Content)
			}
			fmt.Printf("\n")
		}
	}

}

func (table Table) cleverPrintData() {
	groupedRowsById := make(map[string]tables.Row)

	for _, row := range table.Rows {
		c := table.Schema[0]
		colData := row.ColMap[c.Name]

		groupedRowsById[c.ToString(colData.Content)] = *row

	}

	for _, row := range table.Rows {
		c := table.Schema[0]
		colData := row.ColMap[c.Name]

		groupedRowsById[c.ToString(colData.Content)] = *row
	}

	/*fmt.Printf("\nGrouped By First col all changes carved and logged oldest first\n")
	sort.Sort(ByActionDate(table.Rows))
	for _, loggedRow := range table.loggedrows {
		for cid, c := range table.Schema {
			loggedCol := loggedrow.ColMap[c.Name]
			if cid == 0 {

				org_row = groupedRowsById[c.toString(loggedCol.Content)] //to check arbitrary
			}
			if org_row.ColMap != nil {
				orgData := c.toString(org_row.ColMap[c.Name].Content)
				loggedData := c.toString(loggedCol.Content)

				if loggedData != orgData {
					fmt.Printf(" ** %s -> %s ", loggedData, orgData)

				} else if loggedCol.LoggedColData != nil {
					fmt.Printf(" **  %s --> %s ",
						c.toString(loggedCol.LoggedColData.Content), orgData)

				} else {
					fmt.Printf(" %s ", orgData)
				}

			}

		}

		fmt.Printf("%s \n", loggedRow.LoggedOperation)

	}*/
}

func (table Table) printData(showtorow int, skiprows int,
	showrows []int, showcarved bool, showldf bool, showcolnames []string, showrawdata,
	showRowPageInfo, showRowLogInfo, showRowLinkedLogInfo bool) {
	for idx, row := range table.Rows { // when no rder check?
		locatedRow := true

		if skiprows != -1 && idx+1 < skiprows {
			continue
		}
		if showtorow != -1 && idx+1 > showtorow {
			break
		}

		for _, rownum := range showrows {

			if idx+1 == rownum {
				locatedRow = true
				break
			} else {
				locatedRow = false
			}

		}

		if len(showrows) != 0 && !locatedRow {
			continue
		}

		if showcarved && row.Carved && !row.Logged {
			fmt.Printf("(c) %d: ", idx+1)
		} else if !showcarved && row.Carved {
			continue
		}

		if showcarved && row.Carved && showldf && row.Logged {
			fmt.Printf("(c)(l) %d: ", idx+1)
		} else if (showldf || showRowLogInfo) && row.Logged {
			fmt.Printf("(l) %d: ", idx+1)
		} else if !row.Carved {
			fmt.Printf("%d: ", idx+1)
		}

		for _, c := range table.Schema {

			for _, showcolname := range showcolnames {
				if showcolname != "" && showcolname != c.Name {
					continue
				}
				colData := row.ColMap[c.Name]
				if c.IsComputed && !c.IsPersisted {
					c.Computed.Print()
				} else {
					c.Print(colData.Content)
				}

				if showldf && colData.LoggedColData != nil {
					fmt.Printf(" -> ")
					c.Print(colData.LoggedColData.Content)
				}

				if showrawdata {
					fmt.Printf("%x\n", colData.Content)
				}

			}

		}

		if (showldf || showRowLogInfo) && row.Logged {
			fmt.Printf(" %s ", row.LoggedOperation)
		}
		if showRowPageInfo {
			fmt.Printf("%d:%d ", row.RowId.PageId, row.RowId.SlotNumber)
		}

		if showRowLinkedLogInfo {

			frow := row.ForwardRow
			for frow != nil {
				fmt.Printf("->L ")
				frow = frow.ForwardRow
			}
		}

		fmt.Printf("\n")

	}

}

func (table *Table) updateColOffsetsUsingOrder() {
	offset := int16(4)
	for cid := range table.Schema {
		if !table.Schema[cid].IsStatic() {
			continue
		}

		table.Schema[cid].OffsetMap[0] = offset
		offset += table.Schema[cid].Size
	}
}

func (table *Table) updateCol(columnId uint32, IndexId uint32, offset int16, partitionId uint64) error {
	if columnId < 1 {
		msg := fmt.Sprintf("Column Id is less than one %d,\n", columnId)
		mslogger.Mslogger.Warning(msg)
		return errors.New(msg)
	} else {
		for colid := range table.Schema {
			if uint32(table.Schema[colid].Id) == columnId {
				table.Schema[colid].OffsetMap[partitionId] = offset
				table.Schema[colid].IndexId = uint16(IndexId)
				msg := fmt.Sprintf("Updated offset %d of col %s of table %s", offset,
					table.Schema[colid].Name, table.Name)
				mslogger.Mslogger.Info(msg)
				return nil
			}
		}
		msg := fmt.Sprintf("did not locate colid %d ", columnId)
		mslogger.Mslogger.Warning(msg)
		return errors.New(msg)

	}

}

func (table *Table) setContent(dataPages page.PagesPerId[uint32],
	lobPages page.PagesPerId[uint32], textLobPages page.PagesPerId[uint32]) int {
	forwardPages := map[uint32][]uint32{} //list by when seen forward pointer with parent page

	rownum := 0
	if table.PageIDsPerType["IndexedDATA"] != nil {
		for _, pageId := range table.PageIDsPerType["IndexedDATA"] {
			pagesPerIDNode := dataPages.Lookup[pageId]
			if pagesPerIDNode == nil {
				logger.Mslogger.Warning(fmt.Sprintf("page Id not found in data pages %d", pageId))
				continue
			}
			page := pagesPerIDNode.Pages[0]

			rownum += table.setContentFromPage(page, lobPages, textLobPages, forwardPages)

		}
	} else {
		node := dataPages.GetHeadNode()
		for node != nil {
			page := node.Pages[0]
			rownum += table.setContentFromPage(page, lobPages, textLobPages, forwardPages)
			node = node.Next
		}

	}
	return rownum
}

func (table Table) IsClustered() bool {
	return table.IndexType == "Clustered"
}

func (table *Table) setContentFromPage(page page.Page,
	lobPages page.PagesPerId[uint32], textLobPages page.PagesPerId[uint32],
	forwardPages map[uint32][]uint32) int {
	pageId := page.Header.PageId

	var pageAllocationUnitId uint64

	if page.HasForwardingPointers() {
		forwardPages[page.Header.PageId] = page.FollowForwardingPointers()

	}

	pageAllocationUnitId = page.Header.GetMetadataAllocUnitId()

	//table is clustered but indexId =0 => m_Index should be 1 use alternative method
	if table.IsClustered() && page.Header.IndexId == 0 {
		pageAllocationUnitId = page.Header.GetAlternativeMetadataAllocUnitId()
	}

	partitionId := table.AllocationUnitIdTopartitionId[pageAllocationUnitId]

	if table.doesNotHaveVarLenCols() {
		table.sortByOffsetOrder(partitionId)
	} else {
		table.sortByColOrder()
	}

	nofCols := len(table.Schema)
	pageRows := 0
	for _, datarow := range page.DataRows {

		if datarow.Carved && datarow.NullBitmap == nil {
			msg := fmt.Sprintf("Null Bitmap in carved  in row %d,  page %d and schema cols %d table %s",
				pageRows, pageId, nofCols, table.Name)
			mslogger.Mslogger.Warning(msg)
			continue
		}

		if datarow.VarLenCols != nil && int(datarow.NumberOfVarLengthCols) != len(*datarow.VarLenCols) {
			msg := fmt.Sprintf("Mismatch in number of declared data var cols %d in row %d,  page %d and with actual cols %d table %s",
				int(datarow.NumberOfVarLengthCols), pageRows, pageId, len(*datarow.VarLenCols), table.Name)
			mslogger.Mslogger.Warning(msg)
			//continue
		}

		if datarow.HasVersionTag() {
			msg := fmt.Sprintf("Datarow %d at pageId %d has versioning enabled. Table %s",
				pageRows, pageId, table.Name)
			mslogger.Mslogger.Info(msg)

		}

		row := table.ProcessRow(datarow, lobPages, textLobPages, partitionId, page.Header.LSN)
		row.RowId = utils.RowId{PageId: pageId, SlotNumber: uint16(pageRows)}

		table.Rows = append(table.Rows, &row)
		pageRows++
	}
	return pageRows
}

func (table Table) ProcessRow(datarow data.DataRow,
	lobPages page.PagesPerId[uint32], textLobPages page.PagesPerId[uint32],
	partitionId uint64, lsn utils.LSN) tables.Row {

	colMap := make(tables.ColMap)
	nofCols := len(table.Schema)
	bitrepresentation := datarow.PrintNullBitmapToBit(nofCols)

	for _, col := range table.Schema {
		//schema is sorted by colorder use colnum instead of col.Order

		if int(col.Id) > len(bitrepresentation) {
			mslogger.Mslogger.Warning(fmt.Sprintf("Number of columns according to schema exceeds number of columns in datarow from col id %d", col.Id))
			break
		}
		if col.IsComputed {

			continue //computed cols are not stored
		}
		//check only when number of cols equal to nofCols
		if bitrepresentation != "" &&
			utils.HasFlagSet(bitrepresentation, int(col.Id)) { //col is NULL skip when ASCII 49  (1)

			msg := fmt.Sprintf("Col %s is null, table %s",
				col.Name, table.Name)
			mslogger.Mslogger.Info(msg)
			//continue

			continue
		}

		//mslogger.Mslogger.Info(col.Name + " " + fmt.Sprintf("%s %d %s %d", col.IsStatic(), col.Order, col.Type, col.Size))

		colval, e := col.AddContent(datarow, lobPages, textLobPages, partitionId)
		if e == nil {
			colMap[col.Name] = tables.ColData{Content: colval}
		}

	}
	return tables.Row{ColMap: colMap, Carved: datarow.Carved, Logged: false, LSN: lsn}
}
