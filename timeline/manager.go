package timeline

import (
	"MSSQLParser/correlation"
	"MSSQLParser/page"
)

type Timeline struct {
	// Timeline data structure to manage events
	events []Event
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

func (tm Timeline) Show() {
	for _, event := range tm.events {
		event.Show()
	}
}
