package timeline

import (
	"MSSQLParser/correlation"
	"MSSQLParser/db/tables"
	LDF "MSSQLParser/ldf"
	"MSSQLParser/page"
	"MSSQLParser/utils"
	"io"
	"os"
	"strings"
	"testing"
	"time"
)

func TestAddEventsBuildsOrderedTransactionChain(t *testing.T) {
	rowID := utils.RowId{PageId: 12, SlotNumber: 3}
	row := &tables.Row{RowId: rowID}
	beginRecord := beginCorrelatedRecord("tx-1", utils.LSN{P1: 1})
	rowRecord := &correlation.CorrelatedRecord{
		LSN:       utils.LSN{P1: 3},
		TxID:      "tx-1",
		Operation: "LOP_MODIFY",
		ObjectID:  42,
		RowId:     &rowID,
	}
	commitRecord := &correlation.CorrelatedRecord{
		LSN:       utils.LSN{P1: 5},
		TxID:      "tx-1",
		Operation: "LOP_COMMIT_XACT",
	}
	timeline := Timeline{}

	timeline.AddEvents(correlation.CorrelationEngine{
		ByLSN: map[utils.LSN]*correlation.CorrelatedRecord{
			beginRecord.LSN: beginRecord,
		},
		ByTxID: map[string][]*correlation.CorrelatedRecord{
			"tx-1": {commitRecord, rowRecord, beginRecord},
		},
	}, map[uint32]*page.Page{
		12: {Header: page.Header{PageId: 12}},
	}, map[uint32]struct {
		ObjectId int32
		Name     string
	}{
		12: {ObjectId: 42, Name: "Example"},
	}, TableRows{
		{ObjectID: 42, RowID: rowID}: row,
	}, nil)

	if len(timeline.events) != 1 {
		t.Fatalf("got %d root events, want 1", len(timeline.events))
	}
	begin := timeline.events[0]
	if begin.CorrelatedRecord != beginRecord {
		t.Fatal("root event does not reference the begin record")
	}
	if begin.Next == nil || begin.Next.CorrelatedRecord != rowRecord {
		t.Fatal("first linked event should be the row modification")
	}
	if begin.Next.Page == nil || begin.Next.TableObjectID != 42 || begin.Next.Row != row {
		t.Errorf("row event details = %+v, want page, table 42, and matching row", begin.Next)
	}
	if begin.Next.Next == nil || begin.Next.Next.CorrelatedRecord != commitRecord {
		t.Fatal("last linked event should be the commit record")
	}
	if begin.Next.Next.Next != nil {
		t.Fatal("transaction chain should end at the commit record")
	}
}

func TestAddEventsKeepsUnmappedRowRecordInChain(t *testing.T) {
	beginRecord := beginCorrelatedRecord("tx-2", utils.LSN{P1: 1})
	rowRecord := &correlation.CorrelatedRecord{
		LSN:   utils.LSN{P1: 2},
		TxID:  "tx-2",
		RowId: &utils.RowId{PageId: 20, SlotNumber: 4},
	}
	timeline := Timeline{}

	timeline.AddEvents(correlation.CorrelationEngine{
		ByLSN: map[utils.LSN]*correlation.CorrelatedRecord{beginRecord.LSN: beginRecord},
		ByTxID: map[string][]*correlation.CorrelatedRecord{
			"tx-2": {beginRecord, rowRecord},
		},
	}, map[uint32]*page.Page{}, map[uint32]struct {
		ObjectId int32
		Name     string
	}{}, TableRows{}, nil)

	if len(timeline.events) != 1 || timeline.events[0].Next == nil {
		t.Fatal("expected begin event followed by its row record")
	}
	rowEvent := timeline.events[0].Next
	if rowEvent.CorrelatedRecord != rowRecord || rowEvent.Page != nil {
		t.Fatal("unmapped row event should preserve its record and have no page")
	}
	if rowEvent.TableObjectID != 0 || rowEvent.Row != nil {
		t.Errorf("unmapped row event should have no table or row details: %+v", rowEvent)
	}
}

func TestAddEventsKeepsBeginRecordWithoutRowID(t *testing.T) {
	beginRecord := beginCorrelatedRecord("tx-3", utils.LSN{P1: 1})
	timeline := Timeline{}

	timeline.AddEvents(correlation.CorrelationEngine{
		ByLSN: map[utils.LSN]*correlation.CorrelatedRecord{beginRecord.LSN: beginRecord},
		ByTxID: map[string][]*correlation.CorrelatedRecord{
			"tx-3": {beginRecord},
		},
	}, map[uint32]*page.Page{}, map[uint32]struct {
		ObjectId int32
		Name     string
	}{}, TableRows{}, nil)

	if len(timeline.events) != 1 {
		t.Fatalf("got %d root events, want 1", len(timeline.events))
	}
	if event := timeline.events[0]; event.CorrelatedRecord != beginRecord || event.Next != nil {
		t.Errorf("expected unlinked begin event, got %+v", event)
	}
}

func TestShowFormatsNextEventsAsLinkedChain(t *testing.T) {
	timeline := Timeline{events: []Event{{
		Timestamp:   time.Date(2026, time.December, 1, 12, 30, 0, 0, time.UTC),
		Description: "LOP_BEGIN_XACT",
		Next: &Event{
			Description: "LOP_MODIFY on page 12, row 3",
			Next:         &Event{Description: "LOP_COMMIT_XACT"},
		},
	}}}

	output := captureTimelineOutput(t, timeline.Show)
	for _, expected := range []string{
		"Timeline: 1 events (most recent first)",
		"[2026-12-01 12:30:00] LOP_BEGIN_XACT",
		"|--> LOP_MODIFY on page 12, row 3",
		"\\--> LOP_COMMIT_XACT",
	} {
		if !strings.Contains(output, expected) {
			t.Errorf("timeline output does not contain %q:\n%s", expected, output)
		}
	}
}

func beginCorrelatedRecord(txID string, lsn utils.LSN) *correlation.CorrelatedRecord {
	return &correlation.CorrelatedRecord{
		LSN:       lsn,
		TxID:      txID,
		Operation: "LOP_BEGIN_XACT",
		Timestamp: time.Date(2026, time.December, 1, 12, 30, 0, 0, time.UTC),
		LogRecord: &LDF.Record{Lop_Begin: &LDF.LOP_BEGIN_XACT{}},
	}
}

func captureTimelineOutput(t *testing.T, show func()) string {
	t.Helper()
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatalf("create output pipe: %v", err)
	}
	originalStdout := os.Stdout
	os.Stdout = writer
	show()
	if err := writer.Close(); err != nil {
		t.Fatalf("close output pipe: %v", err)
	}
	os.Stdout = originalStdout
	defer reader.Close()

	output, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("read captured output: %v", err)
	}
	return string(output)
}
