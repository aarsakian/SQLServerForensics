package timeline

import (
	"MSSQLParser/correlation"
	"MSSQLParser/db/tables"
	"MSSQLParser/page"
	"MSSQLParser/utils"
	"testing"
)

func TestAddEventsIncludesTablePageAndAffectedRow(t *testing.T) {
	rowID := utils.RowId{PageId: 12, SlotNumber: 3}
	row := &tables.Row{RowId: rowID}
	record := &correlation.CorrelatedRecord{
		ObjectID: 42,
		RowId:    &rowID,
	}
	pageRecord := &page.Page{Header: page.Header{PageId: 12}}
	timeline := Timeline{}

	timeline.AddEvents([]*correlation.CorrelatedRecord{record}, map[uint32]*page.Page{
		12: pageRecord,
	}, map[uint32]int32{12: 42}, TableRows{
		TableRowKey{ObjectID: 42, RowID: rowID}: row,
	})

	if len(timeline.events) != 1 {
		t.Fatalf("got %d events, want 1", len(timeline.events))
	}
	event := timeline.events[0]
	if event.Page != pageRecord {
		t.Error("event does not reference its loaded page")
	}
	if event.TableObjectID == nil || *event.TableObjectID != 42 ||
		event.TablePageID == nil || *event.TablePageID != 12 {
		t.Errorf("event table = object %v, page %v; want object 42, page 12",
			event.TableObjectID, event.TablePageID)
	}
	if event.CorrelatedRecord.RowId == nil || *event.CorrelatedRecord.RowId != rowID {
		t.Errorf("correlated record row ID = %v, want %+v", event.CorrelatedRecord.RowId, rowID)
	}
	if event.Row != row {
		t.Error("event does not reference the matching table row")
	}
}

func TestAddEventsKeepsUnmappedRecordsWithNilTableDetails(t *testing.T) {
	record := &correlation.CorrelatedRecord{
		ObjectID: 99,
		RowId:    &utils.RowId{PageId: 20, SlotNumber: 4},
	}
	timeline := Timeline{}

	timeline.AddEvents([]*correlation.CorrelatedRecord{record}, map[uint32]*page.Page{},
		map[uint32]int32{}, TableRows{})

	if len(timeline.events) != 1 {
		t.Fatalf("got %d events, want 1", len(timeline.events))
	}
	event := timeline.events[0]
	if event.CorrelatedRecord != record || event.Page != nil {
		t.Fatal("unmapped event did not preserve its record and nil page")
	}
	if event.TableObjectID != nil || event.TablePageID != nil || event.Row != nil {
		t.Errorf("unmapped event table details should be nil: %+v", event)
	}
	if event.CorrelatedRecord.RowId == nil || *event.CorrelatedRecord.RowId != *record.RowId {
		t.Errorf("correlated record row ID = %v, want %+v", event.CorrelatedRecord.RowId, *record.RowId)
	}
}

func TestAddEventsIncludesRecordsWithoutRowID(t *testing.T) {
	record := &correlation.CorrelatedRecord{Operation: "LOP_BEGIN_XACT"}
	timeline := Timeline{}

	timeline.AddEvents([]*correlation.CorrelatedRecord{record}, map[uint32]*page.Page{},
		map[uint32]int32{}, TableRows{})

	if len(timeline.events) != 1 {
		t.Fatalf("got %d events, want 1", len(timeline.events))
	}
	event := timeline.events[0]
	if event.CorrelatedRecord != record {
		t.Fatal("event did not preserve transaction-level log record")
	}
	if event.Page != nil || event.Row != nil || event.TableObjectID != nil ||
		event.TablePageID != nil {
		t.Errorf("record without row ID should have nil page/table/row details: %+v", event)
	}
}
