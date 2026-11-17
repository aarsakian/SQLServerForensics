package timeline

import (
	"MSSQLParser/correlation"
	"MSSQLParser/page"
	"fmt"
	"slices"
	"time"
)

type Timeline struct {
	// Timeline data structure to manage events
	events []Event
}

func (tm *Timeline) AddEvents(correlatedRecords []*correlation.CorrelatedRecord,
	pagesByID map[uint32]*page.Page, tablePages map[uint32]int32, rowsByID TableRows,
	tableCreationDates map[int32]string) {
	for _, correlatedRecord := range correlatedRecords {
		// If the correlated record has a timestamp, we can create an event
		if correlatedRecord.Timestamp.IsZero() {
			continue
		}

		event := Event{
			CorrelatedRecord: correlatedRecord,
			Timestamp:        correlatedRecord.Timestamp,
			Description:      correlatedRecord.Operation,
		}

		if correlatedRecord.RowId != nil {
			rowID := *correlatedRecord.RowId
			event.Page = pagesByID[rowID.PageId]
			if tableObjectID, isTablePage := tablePages[rowID.PageId]; isTablePage &&
				correlatedRecord.ObjectID == tableObjectID {
				event.TableObjectID = tableObjectID
				event.Row = rowsByID[TableRowKey{ObjectID: tableObjectID, RowID: rowID}]
			}
		}
		tm.events = append(tm.events, event)
	}

	for objectID, creationDate := range tableCreationDates {
		// Create an event for the table creation
		t, err := time.Parse("2006-01-02 15:04:05.999", creationDate)
		if err != nil {
			fmt.Printf("Error parsing creation date for object %d: %v\n", objectID, err)
			continue
		}
		event := Event{
			Timestamp:     t,
			TableObjectID: objectID,
			Description:   "Table creation",
		}
		tm.events = append(tm.events, event)
	}
	slices.SortFunc(tm.events, func(a, b Event) int {
		return b.Timestamp.Compare(a.Timestamp) // b compared to a reverses the sort
	})
}

func (tm Timeline) Show() {
	fmt.Printf("Timeline with %d events (most recent first):\n", len(tm.events))

	for _, event := range tm.events {
		fmt.Printf("EVENT %s %s\n", event.Timestamp.Format("2006-01-02 15:04:05"), event.Description)
		event.Show()
	}
}
