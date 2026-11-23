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
	CorrelatedRecord *correlation.CorrelatedRecord
	Page             *page.Page
	Row              *tables.Row
	TableObjectID    int32
}

func (e Event) Show() {
	if e.CorrelatedRecord != nil {
		e.CorrelatedRecord.Show()
	}
	if e.Page != nil {
		e.Page.PrintHeader(true)
	}
	if e.TableObjectID != 0 {
		fmt.Printf("Table object ID: %d\n", e.TableObjectID)
	}
	if e.Row != nil {
		fmt.Printf("Row %s: operation %q, LSN %s, logged %t, carved %t\n",
			e.Row.RowId.ToStr(), e.Row.LoggedOperation, e.Row.LogBasedLSN.ToStr(),
			e.Row.Logged, e.Row.Carved)
	}
}
