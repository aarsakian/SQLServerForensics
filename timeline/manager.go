package timeline

import (
	"MSSQLParser/correlation"
	mslogger "MSSQLParser/logger"
	"MSSQLParser/page"
	"MSSQLParser/utils"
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

	addedRecords := make(map[*correlation.CorrelatedRecord]struct{}, len(ce.ByLSN))

	recordsByLSN := make(correlation.CorrelationRecords, 0, len(ce.ByLSN))
	for _, correlatedRecord := range ce.ByLSN {
		recordsByLSN = append(recordsByLSN, correlatedRecord)
	}

	recordsByLSN.SortByLSN()

	for _, correlatedRecord := range recordsByLSN {
		if correlatedRecord == nil {
			continue
		}
		if correlatedRecord.LogRecord == nil ||
			(correlatedRecord.LogRecord.Lop_Begin == nil &&
				correlatedRecord.LogRecord.Lop_Begin_CKPT == nil) {
			continue
		}

		tm.events = append(tm.events, tm.newCorrelatedEvent(
			correlatedRecord, pagesByID, tablePages, rowsByID,
		))
		addedRecords[correlatedRecord] = struct{}{}
	}

	for eventIdx := range tm.events {
		root := &tm.events[eventIdx]
		if root.CorrelatedRecord == nil {
			continue
		}

		transactionRecords := append(correlation.CorrelationRecords(nil),
			ce.ByTxID[root.CorrelatedRecord.TxID]...)
		transactionLSNs := make(map[utils.LSN]struct{}, len(transactionRecords))
		for _, correlatedRecord := range transactionRecords {
			if correlatedRecord != nil {
				transactionLSNs[correlatedRecord.LSN] = struct{}{}
			}
		}

		for _, correlatedRecord := range recordsByLSN {
			if correlatedRecord == nil || correlatedRecord.LogRecord == nil ||
				correlatedRecord.LogRecord.Generic_LOP == nil {
				continue
			}
			if _, alreadyIncluded := transactionLSNs[correlatedRecord.LSN]; alreadyIncluded {
				continue
			}

			predecessorRecords := []*correlation.CorrelatedRecord{correlatedRecord}
			currentLogRecord := correlatedRecord.LogRecord.PreviousRecord
			newerLSN := correlatedRecord.LSN
			for currentLogRecord != nil {
				previousLSN := currentLogRecord.CurrentLSN
				if !previousLSN.IsLess(newerLSN) {
					break
				}

				previousRecord := ce.ByLSN[previousLSN]
				if previousRecord != nil {
					predecessorRecords = append(predecessorRecords, previousRecord)
				}
				_, inTransaction := transactionLSNs[previousLSN]
				_, alreadyAdded := addedRecords[previousRecord]
				if previousRecord != nil && (inTransaction || alreadyAdded) {
					for _, predecessorRecord := range predecessorRecords {
						if _, alreadyIncluded := transactionLSNs[predecessorRecord.LSN]; alreadyIncluded {
							continue
						}
						transactionRecords = append(transactionRecords, predecessorRecord)
						transactionLSNs[predecessorRecord.LSN] = struct{}{}
					}
					break
				}

				newerLSN = previousLSN
				currentLogRecord = currentLogRecord.PreviousRecord
			}
		}

		transactionRecords.SortByLSN()

		tail := root
		for _, correlatedRecord := range transactionRecords {
			if correlatedRecord == nil || correlatedRecord == root.CorrelatedRecord {
				continue
			}
			next := tm.newCorrelatedEvent(correlatedRecord, pagesByID, tablePages, rowsByID)
			tail.Next = &next
			tail = tail.Next
			addedRecords[correlatedRecord] = struct{}{}
		}
	}

	for _, correlatedRecord := range recordsByLSN {
		if correlatedRecord == nil || correlatedRecord.LogRecord == nil ||
			correlatedRecord.LogRecord.Generic_LOP == nil {
			continue
		}
		if _, added := addedRecords[correlatedRecord]; added {
			continue
		}

		var closestEvent *Event
		var closestLSN utils.LSN
		for eventIdx := range tm.events {
			for event := &tm.events[eventIdx]; event != nil; event = event.Next {
				if event.CorrelatedRecord == nil ||
					!event.CorrelatedRecord.LSN.IsLess(correlatedRecord.LSN) {
					continue
				}
				if closestEvent == nil || closestLSN.IsLess(event.CorrelatedRecord.LSN) {
					closestEvent = event
					closestLSN = event.CorrelatedRecord.LSN
				}
			}
		}
		if closestEvent == nil {
			continue
		}

		genericEvent := tm.newCorrelatedEvent(correlatedRecord, pagesByID, tablePages, rowsByID)
		genericEvent.Next = closestEvent.Next
		closestEvent.Next = &genericEvent
		addedRecords[correlatedRecord] = struct{}{}
	}
	recordNotAddedToTimeline := 0

	for _, correlatedRecord := range recordsByLSN {
		if correlatedRecord == nil {
			mslogger.Mslogger.Warning("Warning: nil correlated record was not added to a timeline event")
			continue
		}
		if _, added := addedRecords[correlatedRecord]; !added {
			operationType := "unknown operation type"
			active := false
			if correlatedRecord.LogRecord != nil {
				operationType = correlatedRecord.LogRecord.GetOperationType()
				active = correlatedRecord.LogRecord.IsActive
			}
			mslogger.Mslogger.Warning(fmt.Sprintf("Warning: correlated record at LSN %s (%s) %s %t was not added to a timeline event\n",
				correlatedRecord.LSN.ToStr(), correlatedRecord.Operation,
				operationType, active))
			recordNotAddedToTimeline++
		}
	}

	fmt.Printf("%d correlated records were not added to a timeline event\n", recordNotAddedToTimeline)

	for objectID, tableinfo := range tableInfo {
		// Create an event for the table creation
		t, err := time.Parse("2006-01-02 15:04:05.999", tableinfo.CreationDate)
		if err != nil {
			mslogger.Mslogger.Error(fmt.Sprintf("Error parsing creation date for object %d: %v\n", objectID, err))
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
