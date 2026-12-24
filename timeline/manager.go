package timeline

import (
	"MSSQLParser/correlation"
	mslogger "MSSQLParser/logger"
	"MSSQLParser/page"
	"MSSQLParser/reporter/tabular"
	"MSSQLParser/utils"
	"fmt"
	"io"
	"os"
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

	// Keep track of which correlated records have been added to the timeline
	recordsByLSN := make(correlation.CorrelationRecords, 0, len(ce.ByLSN))
	for _, correlatedRecord := range ce.ByLSN {
		recordsByLSN = append(recordsByLSN, correlatedRecord)
	}
	addedRecords := make(map[utils.LSN]struct{}, len(recordsByLSN))

	recordsByLSN.SortByLSN()

	// Add events for all correlated records that are the beginning of a transaction
	rootEventIndices := make([]int, 0)
	for _, correlatedRecord := range recordsByLSN {
		if correlatedRecord == nil {
			continue
		}
		if correlatedRecord.LogRecord == nil ||
			(correlatedRecord.LogRecord.Lop_Begin == nil &&
				correlatedRecord.LogRecord.Lop_Begin_CKPT == nil) {
			continue
		}

		rootEventIndices = append(rootEventIndices, len(tm.events))
		tm.events = append(tm.events, tm.newCorrelatedEvent(
			correlatedRecord, pagesByID, tablePages, rowsByID,
		))
		addedRecords[correlatedRecord.LSN] = struct{}{}
	}

	// Add events for all correlated records that are part of a transaction, linking them together
	for eventIdx := range tm.events {
		root := &tm.events[eventIdx]
		if root.CorrelatedRecord == nil {
			continue
		}

		transactionRecords := append(correlation.CorrelationRecords(nil),
			ce.ByTxID[root.CorrelatedRecord.TxID]...)
		transactionLSNs := make(map[utils.LSN]struct{}, len(transactionRecords))
		linkMethodByRecord := make(map[*correlation.CorrelatedRecord]string, len(transactionRecords))
		uniqueTransactionRecords := make(correlation.CorrelationRecords, 0, len(transactionRecords))
		for _, correlatedRecord := range transactionRecords {
			if correlatedRecord != nil {
				if _, alreadyIncluded := transactionLSNs[correlatedRecord.LSN]; alreadyIncluded {
					continue
				}
				if canonicalRecord := ce.ByLSN[correlatedRecord.LSN]; canonicalRecord != nil &&
					canonicalRecord.TxID == root.CorrelatedRecord.TxID {
					correlatedRecord = canonicalRecord
				}
				transactionLSNs[correlatedRecord.LSN] = struct{}{}
				uniqueTransactionRecords = append(uniqueTransactionRecords, correlatedRecord)
				linkMethodByRecord[correlatedRecord] = "By Transaction ID"
			}
		}
		transactionRecords = uniqueTransactionRecords

		// Add any predecessor records that are part of the transaction but not yet included in the timeline
		//searches for transaction records that weren’t found by TxID:
		for _, correlatedRecord := range recordsByLSN {
			if correlatedRecord == nil || correlatedRecord.LogRecord == nil {
				continue
			}
			if _, alreadyIncluded := transactionLSNs[correlatedRecord.LSN]; alreadyIncluded {
				continue
			}

			// use previous log records to find any predecessor records that are part of the transaction
			predecessorRecords := []*correlation.CorrelatedRecord{correlatedRecord}
			currentLogRecord := correlatedRecord.LogRecord.PreviousRecord
			newerLSN := correlatedRecord.LSN

			// Traverse the log records backwards to find predecessor records that are part of the transaction
			for currentLogRecord != nil {
				previousLSN := currentLogRecord.CurrentLSN
				if !previousLSN.IsLess(newerLSN) {
					break
				}

				previousRecord := ce.ByLSN[previousLSN]
				isBeginRecord := previousRecord != nil &&
					previousRecord.LogRecord != nil &&
					(previousRecord.LogRecord.Lop_Begin != nil ||
						previousRecord.LogRecord.Lop_Begin_CKPT != nil)
				if previousRecord != nil && !isBeginRecord {
					predecessorRecords = append(predecessorRecords, previousRecord)
				}
				_, inTransaction := transactionLSNs[previousLSN]
				_, alreadyAdded := addedRecords[previousLSN]
				if isBeginRecord || (previousRecord != nil && (inTransaction || alreadyAdded)) {
					for _, predecessorRecord := range predecessorRecords {
						if _, alreadyIncluded := transactionLSNs[predecessorRecord.LSN]; alreadyIncluded {
							continue
						}
						transactionRecords = append(transactionRecords, predecessorRecord)
						transactionLSNs[predecessorRecord.LSN] = struct{}{}
						linkMethodByRecord[predecessorRecord] = "PreviousRecord LSN"
					}
					break
				}

				newerLSN = previousLSN
				currentLogRecord = currentLogRecord.PreviousRecord
			}
		}

		transactionRecords.SortByLSN()

		// Add the transaction records to the timeline in order, linking them together
		tail := root
		for _, correlatedRecord := range transactionRecords {
			if correlatedRecord == nil || correlatedRecord == root.CorrelatedRecord {
				continue
			}
			if _, alreadyAdded := addedRecords[correlatedRecord.LSN]; alreadyAdded {
				continue
			}
			next := tm.newCorrelatedEvent(correlatedRecord, pagesByID, tablePages, rowsByID)
			if linkMethod := linkMethodByRecord[correlatedRecord]; linkMethod != "" {
				next.LinkedBy = fmt.Sprintf(" (linked by %s)", linkMethod)
			}
			next.Previous = tail
			tail.Next = &next
			tail = tail.Next
			addedRecords[correlatedRecord.LSN] = struct{}{}
		}
	}

	// Match unlinked generic records to the closest earlier root event by LSN.
	genericRecordsByRoot := make(map[int]correlation.CorrelationRecords)
	rootCursor := 0
	for _, correlatedRecord := range recordsByLSN {
		if correlatedRecord == nil || correlatedRecord.LogRecord == nil ||
			correlatedRecord.LogRecord.Generic_LOP == nil {
			continue
		}
		if _, added := addedRecords[correlatedRecord.LSN]; added {
			continue
		}

		for rootCursor < len(rootEventIndices) {
			rootRecord := tm.events[rootEventIndices[rootCursor]].CorrelatedRecord
			if rootRecord == nil || correlatedRecord.LSN.IsLess(rootRecord.LSN) {
				break
			}
			rootCursor++
		}
		if rootCursor == 0 {
			continue
		}

		rootIndex := rootEventIndices[rootCursor-1]
		genericRecordsByRoot[rootIndex] = append(genericRecordsByRoot[rootIndex], correlatedRecord)
		addedRecords[correlatedRecord.LSN] = struct{}{}
	}

	// Add the generic records to the timeline events, linking them together and sorting by LSN.
	for rootIndex, genericRecords := range genericRecordsByRoot {
		root := &tm.events[rootIndex]
		linkedEvents := make([]Event, 0)
		for event := root.Next; event != nil; event = event.Next {
			linkedEvents = append(linkedEvents, *event)
		}
		for _, correlatedRecord := range genericRecords {
			next := tm.newCorrelatedEvent(correlatedRecord, pagesByID, tablePages, rowsByID)
			next.LinkedBy = " (linked by LSN)"
			linkedEvents = append(linkedEvents, next)
		}
		slices.SortFunc(linkedEvents, func(a, b Event) int {
			if a.CorrelatedRecord.LSN.IsLess(b.CorrelatedRecord.LSN) {
				return -1
			}
			if b.CorrelatedRecord.LSN.IsLess(a.CorrelatedRecord.LSN) {
				return 1
			}
			return 0
		})

		root.Next = nil
		tail := root
		for eventIdx := range linkedEvents {
			next := &linkedEvents[eventIdx]
			next.Next = nil
			next.Previous = tail
			tail.Next = next
			tail = next
		}
	}

	recordNotAddedToTimeline := 0

	// Check for any correlated records that were not added to a timeline event
	for _, correlatedRecord := range recordsByLSN {
		if correlatedRecord == nil {
			mslogger.Mslogger.Warning("Warning: nil correlated record was not added to a timeline event")
			continue
		}
		if _, added := addedRecords[correlatedRecord.LSN]; !added {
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
	for eventIdx := range tm.events {
		root := &tm.events[eventIdx]
		root.Previous = nil
		if root.Next != nil {
			root.Next.Previous = root
		}
	}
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

func (tm Timeline) Show() error {
	return tm.ShowTo(os.Stdout)
}

// ShowTo writes the timeline as an aligned table to out.
func (tm Timeline) ShowTo(out io.Writer) error {
	if _, err := fmt.Fprintf(out, "Timeline: %d events (most recent first)\n", len(tm.events)); err != nil {
		return fmt.Errorf("write timeline heading: %w", err)
	}

	writer := tabular.NewWriter(out)
	if err := writer.WriteRow("TIME", "EVENT"); err != nil {
		return fmt.Errorf("write timeline header: %w", err)
	}

	for _, event := range tm.events {
		timestamp := "unknown time"
		if !event.Timestamp.IsZero() {
			timestamp = "[" + event.Timestamp.Format("2006-01-02 15:04:05") + "]"
		}
		if err := writer.WriteRow(timestamp, event.label()); err != nil {
			return fmt.Errorf("write timeline event: %w", err)
		}

		for child := event.Next; child != nil; child = child.Next {
			connector := "|-->"
			if child.Next == nil {
				connector = "\\-->"
			}
			childTimestamp := ""
			if !child.Timestamp.IsZero() {
				childTimestamp = "[" + child.Timestamp.Format("2006-01-02 15:04:05") + "]"
			}
			if err := writer.WriteRow(childTimestamp, "  "+connector+" "+child.label()); err != nil {
				return fmt.Errorf("write linked timeline event: %w", err)
			}
		}
	}

	if err := writer.Flush(); err != nil {
		return fmt.Errorf("flush timeline output: %w", err)
	}
	return nil
}
