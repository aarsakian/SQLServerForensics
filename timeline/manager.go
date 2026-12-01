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

func (tm *Timeline) AddEvents(ce correlation.CorrelationEngine,
	pagesByID map[uint32]*page.Page, tablePages map[uint32]struct {
		ObjectId int32
		Name     string
	}, rowsByID TableRows,
	tableInfo map[int32]struct{ CreationDate, Name string }) {

	for _, correlatedRecord := range ce.ByLSN {
		if correlatedRecord.LogRecord == nil || correlatedRecord.LogRecord.Lop_Begin == nil {
			continue
		}

		tm.events = append(tm.events, tm.newCorrelatedEvent(
			correlatedRecord, pagesByID, tablePages, rowsByID,
		))
	}

	for eventIdx := range tm.events {
		root := &tm.events[eventIdx]
		if root.CorrelatedRecord == nil {
			continue
		}

		transactionRecords := append([]*correlation.CorrelatedRecord(nil),
			ce.ByTxID[root.CorrelatedRecord.TxID]...)
		slices.SortFunc(transactionRecords, func(a, b *correlation.CorrelatedRecord) int {
			if a.LSN.IsLess(b.LSN) {
				return -1
			}
			if b.LSN.IsLess(a.LSN) {
				return 1
			}
			return 0
		})

		tail := root
		for _, correlatedRecord := range transactionRecords {
			if correlatedRecord == root.CorrelatedRecord {
				continue
			}
			next := tm.newCorrelatedEvent(correlatedRecord, pagesByID, tablePages, rowsByID)
			tail.Next = &next
			tail = tail.Next
		}
	}

	for objectID, tableinfo := range tableInfo {
		// Create an event for the table creation
		t, err := time.Parse("2006-01-02 15:04:05.999", tableinfo.CreationDate)
		if err != nil {
			fmt.Printf("Error parsing creation date for object %d: %v\n", objectID, err)
			continue
		}
		event := Event{
			Timestamp:     t,
			TableObjectID: objectID,
			Description:   fmt.Sprintf("Table %s creation", tableinfo.Name),
		}
		tm.events = append(tm.events, event)
	}
	slices.SortFunc(tm.events, func(a, b Event) int {
		return b.Timestamp.Compare(a.Timestamp) // b compared to a reverses the sort
	})
}

func (tm *Timeline) newCorrelatedEvent(correlatedRecord *correlation.CorrelatedRecord,
	pagesByID map[uint32]*page.Page, tablePages map[uint32]struct {
		ObjectId int32
		Name     string
	}, rowsByID TableRows) Event {
	event := Event{
		CorrelatedRecord: correlatedRecord,
		Timestamp:        correlatedRecord.Timestamp,
		Description:      correlatedRecord.Operation,
	}

	if correlatedRecord.RowId != nil {
		rowID := *correlatedRecord.RowId
		event.Page = pagesByID[rowID.PageId]
		event.Description += fmt.Sprintf(" on page %d, row %d", rowID.PageId,
			rowID.SlotNumber)
		if tableObject, isTablePage := tablePages[rowID.PageId]; isTablePage &&
			correlatedRecord.ObjectID == tableObject.ObjectId {
			event.TableObjectID = tableObject.ObjectId
			event.Description += fmt.Sprintf(" (table %s)", tableObject.Name)
			event.Row = rowsByID[TableRowKey{ObjectID: tableObject.ObjectId, RowID: rowID}]
		}
	}

	return event
}

func (tm Timeline) Show() {
	fmt.Printf("Timeline: %d events (most recent first)\n", len(tm.events))
	fmt.Println("------------------------------------------------------------")

	for idx, event := range tm.events {
		timestamp := "unknown time"
		if !event.Timestamp.IsZero() {
			timestamp = event.Timestamp.Format("2006-01-02 15:04:05")
		}
		fmt.Printf("[%s] %s\n", timestamp, event.label())
		event.Show()
		if idx < len(tm.events)-1 {
			fmt.Println()
		}
	}
}
