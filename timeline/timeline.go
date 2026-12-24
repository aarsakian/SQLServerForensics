package timeline

import (
	"MSSQLParser/correlation"
	"MSSQLParser/db/tables"
	"MSSQLParser/page"
	"MSSQLParser/utils"
	"fmt"
	"time"
)

type TableRowKey struct {
	ObjectID int32
	RowID    utils.RowId
}

type TableRows map[TableRowKey]*tables.Row

type Event struct {
	Timestamp        time.Time
	Description      string
	LinkedBy         string
	CorrelatedRecord *correlation.CorrelatedRecord
	Page             *page.Page
	Row              *tables.Row
	TableObjectID    int32
	Next             *Event
	Previous         *Event
}

func (e Event) Show() {
	//e.showDetails("  ")

	for next := e.Next; next != nil; next = next.Next {
		connector := "|-->"
		//detailIndent := "  |    "
		if next.Next == nil {
			connector = "\\-->"
			//	detailIndent = "       "
		}
		if !next.Timestamp.IsZero() {
			timestamp := next.Timestamp.Format("2006-01-02 15:04:05")
			fmt.Printf("[%s] %s %s\n", timestamp, connector, next.label())
		} else {
			fmt.Printf("  %s %s\n", connector, next.label())
		}

		//	next.showDetails(detailIndent)
	}
}

func (e Event) label() string {
	var label string
	if e.Description != "" {
		return e.Description
	}
	if e.CorrelatedRecord != nil && e.CorrelatedRecord.Operation != "" {
		return fmt.Sprintf("%s %s %s", label, e.CorrelatedRecord.LSN.ToStr(),
			e.CorrelatedRecord.TxID)
	}
	return "No Event description available"
}

func (e *Event) getTransactionInfo() []string {
	transactions := []string{e.label()}
	e = e.Next
	for e != nil {
		transactions = append(transactions, e.label())
		e = e.Next
	}
	return transactions
}

func (e Event) showDetails(indent string) {

	if e.TableObjectID != 0 {
		fmt.Printf("%sTable object ID: %d\n", indent, e.TableObjectID)
	}
	if e.Row != nil {
		fmt.Printf("%sRow %s: operation %q, LSN %s, logged %t, carved %t\n", indent,
			e.Row.RowId.ToStr(), e.Row.LoggedOperation, e.Row.LSN.ToStr(),
			e.Row.Logged, e.Row.Carved)
	}
}
