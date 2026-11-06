package timeline

import (
	"MSSQLParser/correlation"
	"MSSQLParser/db/tables"
	"MSSQLParser/page"
	"MSSQLParser/utils"
)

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

func (e Event) Show() {

	e.CorrelatedRecord.Show()

	if e.Page != nil {

	}

}
