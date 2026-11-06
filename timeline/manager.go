package timeline

import (
	"MSSQLParser/correlation"
	"MSSQLParser/db/tables"
	"MSSQLParser/page"
	"MSSQLParser/utils"
)

type Timeline struct {
	// Timeline data structure to manage events
	events []Event
}

type TableRowKey struct {
	ObjectID int32
	RowID    utils.RowId
}

type TableRows map[TableRowKey]*tables.Row

type Event struct {
	CorrelatedRecord *correlation.CorrelatedRecord
	Page             *page.Page
	Row              *tables.Row
	TableObjectID    *int32
	TablePageID      *uint32
	RowID            *utils.RowId
}

func (tm *Timeline) AddEvents(correlatedRecords []*correlation.CorrelatedRecord,
	pagesByID map[uint32]*page.Page, tablePages map[uint32]int32, rowsByID TableRows) {
	for _, correlatedRecord := range correlatedRecords {

		event := Event{
			CorrelatedRecord: correlatedRecord,
		}

		if correlatedRecord.RowId != nil {
			rowID := *correlatedRecord.RowId
			event.RowID = &rowID
			event.Page = pagesByID[rowID.PageId]
			if tableObjectID, isTablePage := tablePages[rowID.PageId]; isTablePage &&
				correlatedRecord.ObjectID == tableObjectID {
				event.TableObjectID = &tableObjectID
				tablePageID := rowID.PageId
				event.TablePageID = &tablePageID
				event.Row = rowsByID[TableRowKey{ObjectID: tableObjectID, RowID: rowID}]
			}
		}
		tm.events = append(tm.events, event)
	}
}
