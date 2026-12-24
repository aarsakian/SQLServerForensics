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
	if !strings.Contains(begin.Next.Description, "(linked by TxID)") {
		t.Errorf("row event description should show TxID correlation, got %q", begin.Next.Description)
	}
	if begin.Next.Previous != &timeline.events[0] {
		t.Fatal("row modification should link back to the transaction root")
	}
	if begin.Next.Page == nil || begin.Next.TableObjectID != 42 || begin.Next.Row != row {
		t.Errorf("row event details = %+v, want page, table 42, and matching row", begin.Next)
	}
	if begin.Next.Next == nil || begin.Next.Next.CorrelatedRecord != commitRecord {
		t.Fatal("last linked event should be the commit record")
	}
	if !strings.Contains(begin.Next.Next.Description, "(linked by TxID)") {
		t.Errorf("commit event description should show TxID correlation, got %q", begin.Next.Next.Description)
	}
	if begin.Next.Next.Previous != begin.Next {
		t.Fatal("commit event should link back to the row modification")
	}
	if begin.Next.Next.Next != nil {
		t.Fatal("transaction chain should end at the commit record")
	}
}

func TestAddEventsUsesCheckpointAsTimestampedRoot(t *testing.T) {
	checkpointLogRecord := &LDF.Record{
		CurrentLSN:     utils.LSN{P1: 1},
		Lop_Begin_CKPT: &LDF.LOP_BEGIN_CKPT{},
	}
	checkpointRecord := &correlation.CorrelatedRecord{
		LSN:       checkpointLogRecord.CurrentLSN,
		TxID:      "0000:00000000",
		Operation: "LOP_BEGIN_CKPT",
		Timestamp: time.Date(2026, time.December, 1, 12, 30, 0, 0, time.UTC),
		LogRecord: checkpointLogRecord,
	}
	genericLogRecord := &LDF.Record{
		CurrentLSN:     utils.LSN{P1: 2},
		PreviousRecord: checkpointLogRecord,
		Generic_LOP:    &LDF.Generic_LOP{},
	}
	genericRecord := &correlation.CorrelatedRecord{
		LSN:       genericLogRecord.CurrentLSN,
		TxID:      "0000:00000000",
		Operation: "LOP_GENERIC",
		LogRecord: genericLogRecord,
	}
	timeline := Timeline{}

	timeline.AddEvents(correlation.CorrelationEngine{
		ByLSN: map[utils.LSN]*correlation.CorrelatedRecord{
			checkpointRecord.LSN: checkpointRecord,
			genericRecord.LSN:    genericRecord,
		},
	}, map[uint32]*page.Page{}, map[uint32]struct {
		ObjectId int32
		Name     string
	}{}, TableRows{}, nil)

	if len(timeline.events) != 1 {
		t.Fatalf("got %d root events, want 1", len(timeline.events))
	}
	root := timeline.events[0]
	if root.CorrelatedRecord != checkpointRecord || !root.Timestamp.Equal(checkpointRecord.Timestamp) {
		t.Fatalf("checkpoint root = %+v, want checkpoint record and its timestamp", root)
	}
	if root.Next == nil || root.Next.CorrelatedRecord != genericRecord {
		t.Fatalf("checkpoint root should link to its generic record, got %+v", root.Next)
	}
}

func TestAddEventsDoesNotCreateDistinctEventsForDuplicateLSNs(t *testing.T) {
	root := beginCorrelatedRecord("tx-duplicate-lsn", utils.LSN{P1: 1})
	firstDuplicate := &correlation.CorrelatedRecord{
		LSN:       utils.LSN{P1: 2},
		TxID:      root.TxID,
		Operation: "LOP_GENERIC_FIRST",
	}
	secondDuplicate := &correlation.CorrelatedRecord{
		LSN:       firstDuplicate.LSN,
		TxID:      root.TxID,
		Operation: "LOP_GENERIC_SECOND",
	}
	timeline := Timeline{}

	timeline.AddEvents(correlation.CorrelationEngine{
		ByLSN: map[utils.LSN]*correlation.CorrelatedRecord{
			root.LSN:            root,
			firstDuplicate.LSN: secondDuplicate,
		},
		ByTxID: map[string][]*correlation.CorrelatedRecord{
			root.TxID: {root, firstDuplicate, secondDuplicate},
		},
	}, map[uint32]*page.Page{}, map[uint32]struct {
		ObjectId int32
		Name     string
	}{}, TableRows{}, nil)

	if len(timeline.events) != 1 {
		t.Fatalf("got %d root events, want 1", len(timeline.events))
	}
	firstEvent := timeline.events[0].Next
	if firstEvent == nil || firstEvent.CorrelatedRecord != secondDuplicate {
		t.Fatalf("linked event = %+v, want the canonical record at the duplicate LSN", firstEvent)
	}
	if firstEvent.Next != nil {
		t.Fatalf("duplicate LSN created an extra linked event: %+v", firstEvent.Next)
	}
}

func TestAddEventsLinksGenericToClosestEarlierEvent(t *testing.T) {
	earlierRecord := beginCorrelatedRecord("tx-earlier", utils.LSN{P1: 1})
	closestRecord := beginCorrelatedRecord("tx-closest", utils.LSN{P1: 4})
	laterRecord := &correlation.CorrelatedRecord{
		LSN:       utils.LSN{P1: 7},
		TxID:      "tx-closest",
		Operation: "LOP_MODIFY",
	}
	genericLogRecord := &LDF.Record{
		CurrentLSN:  utils.LSN{P1: 5},
		Generic_LOP: &LDF.Generic_LOP{},
	}
	genericRecord := &correlation.CorrelatedRecord{
		LSN:       genericLogRecord.CurrentLSN,
		TxID:      "0000:00000000",
		Operation: "LOP_GENERIC",
		LogRecord: genericLogRecord,
	}
	timeline := Timeline{}

	timeline.AddEvents(correlation.CorrelationEngine{
		ByLSN: map[utils.LSN]*correlation.CorrelatedRecord{
			earlierRecord.LSN: earlierRecord,
			closestRecord.LSN: closestRecord,
			genericRecord.LSN: genericRecord,
			laterRecord.LSN:   laterRecord,
		},
		ByTxID: map[string][]*correlation.CorrelatedRecord{
			"tx-earlier": {earlierRecord},
			"tx-closest": {closestRecord, laterRecord},
		},
	}, map[uint32]*page.Page{}, map[uint32]struct {
		ObjectId int32
		Name     string
	}{}, TableRows{}, nil)

	var closestEvent *Event
	for eventIdx := range timeline.events {
		if timeline.events[eventIdx].CorrelatedRecord == closestRecord {
			closestEvent = &timeline.events[eventIdx]
			break
		}
	}
	if closestEvent == nil {
		t.Fatal("closest earlier event not found")
	}
	if closestEvent.Next == nil || closestEvent.Next.CorrelatedRecord != genericRecord {
		t.Fatal("generic event should follow the closest earlier event")
	}
	if !strings.Contains(closestEvent.Next.Description, "(linked by LSN)") {
		t.Errorf("generic event description should show LSN correlation, got %q", closestEvent.Next.Description)
	}
	if closestEvent.Next.Previous != closestEvent {
		t.Fatal("generic event should link back to the closest earlier event")
	}
	if closestEvent.Next.Next == nil || closestEvent.Next.Next.CorrelatedRecord != laterRecord {
		t.Fatal("generic event should be inserted before the next higher-LSN event")
	}
	if closestEvent.Next.Next.Previous != closestEvent.Next {
		t.Fatal("event after the inserted generic event should link back to it")
	}
}

func TestAddEventsAssignsEachUnlinkedGenericRecordToClosestRoot(t *testing.T) {
	firstRoot := beginCorrelatedRecord("tx-first", utils.LSN{P1: 1})
	secondRoot := beginCorrelatedRecord("tx-second", utils.LSN{P1: 4})
	firstGeneric := &correlation.CorrelatedRecord{
		LSN:       utils.LSN{P1: 2},
		Operation: "LOP_GENERIC",
		LogRecord: &LDF.Record{CurrentLSN: utils.LSN{P1: 2}, Generic_LOP: &LDF.Generic_LOP{}},
	}
	secondGeneric := &correlation.CorrelatedRecord{
		LSN:       utils.LSN{P1: 5},
		Operation: "LOP_GENERIC",
		LogRecord: &LDF.Record{CurrentLSN: utils.LSN{P1: 5}, Generic_LOP: &LDF.Generic_LOP{}},
	}
	timeline := Timeline{}

	timeline.AddEvents(correlation.CorrelationEngine{
		ByLSN: map[utils.LSN]*correlation.CorrelatedRecord{
			firstRoot.LSN:    firstRoot,
			secondRoot.LSN:   secondRoot,
			firstGeneric.LSN: firstGeneric,
			secondGeneric.LSN: secondGeneric,
		},
		ByTxID: map[string][]*correlation.CorrelatedRecord{
			"tx-first":  {firstRoot},
			"tx-second": {secondRoot},
		},
	}, map[uint32]*page.Page{}, map[uint32]struct {
		ObjectId int32
		Name     string
	}{}, TableRows{}, nil)

	roots := make(map[*correlation.CorrelatedRecord]*Event)
	for eventIdx := range timeline.events {
		root := &timeline.events[eventIdx]
		if root.CorrelatedRecord == firstRoot || root.CorrelatedRecord == secondRoot {
			roots[root.CorrelatedRecord] = root
		}
	}
	if roots[firstRoot] == nil || roots[secondRoot] == nil {
		t.Fatal("expected both timestamped roots in the timeline")
	}
	if roots[firstRoot].Next == nil || roots[firstRoot].Next.CorrelatedRecord != firstGeneric ||
		roots[firstRoot].Next.Next != nil {
		t.Fatal("generic record at LSN 2 should be linked only to the root at LSN 1")
	}
	if roots[secondRoot].Next == nil || roots[secondRoot].Next.CorrelatedRecord != secondGeneric ||
		roots[secondRoot].Next.Next != nil {
		t.Fatal("generic record at LSN 5 should be linked only to the root at LSN 4")
	}
}

func TestAddEventsLinksGenericRecordByPreviousRecordLSN(t *testing.T) {
	beginRecord := beginCorrelatedRecord("tx-generic", utils.LSN{P1: 1})
	beginRecord.LogRecord.CurrentLSN = beginRecord.LSN
	rowLogRecord := &LDF.Record{
		CurrentLSN:     utils.LSN{P1: 3},
		PreviousRecord: beginRecord.LogRecord,
	}
	rowRecord := &correlation.CorrelatedRecord{
		LSN:       rowLogRecord.CurrentLSN,
		TxID:      "tx-other",
		Operation: "LOP_MODIFY",
		LogRecord: rowLogRecord,
	}
	firstGenericLogRecord := &LDF.Record{
		CurrentLSN:     utils.LSN{P1: 4},
		PreviousRecord: rowLogRecord,
		Generic_LOP:    &LDF.Generic_LOP{},
	}
	firstGenericRecord := &correlation.CorrelatedRecord{
		LSN:       firstGenericLogRecord.CurrentLSN,
		TxID:      "0000:00000000",
		Operation: "LOP_GENERIC",
		LogRecord: firstGenericLogRecord,
	}
	secondGenericLogRecord := &LDF.Record{
		CurrentLSN:     utils.LSN{P1: 5},
		PreviousRecord: firstGenericLogRecord,
		Generic_LOP:    &LDF.Generic_LOP{},
	}
	secondGenericRecord := &correlation.CorrelatedRecord{
		LSN:       secondGenericLogRecord.CurrentLSN,
		TxID:      "0000:00000000",
		Operation: "LOP_GENERIC",
		LogRecord: secondGenericLogRecord,
	}
	commitRecord := &correlation.CorrelatedRecord{
		LSN:       utils.LSN{P1: 6},
		TxID:      "tx-generic",
		Operation: "LOP_COMMIT_XACT",
	}
	timeline := Timeline{}

	timeline.AddEvents(correlation.CorrelationEngine{
		ByLSN: map[utils.LSN]*correlation.CorrelatedRecord{
			beginRecord.LSN:   beginRecord,
			rowRecord.LSN:     rowRecord,
			firstGenericRecord.LSN:  firstGenericRecord,
			secondGenericRecord.LSN: secondGenericRecord,
			commitRecord.LSN:  commitRecord,
		},
		ByTxID: map[string][]*correlation.CorrelatedRecord{
			"tx-generic": {beginRecord, commitRecord},
		},
	}, map[uint32]*page.Page{}, map[uint32]struct {
		ObjectId int32
		Name     string
	}{}, TableRows{}, nil)

	event := timeline.events[0]
	for _, expected := range []struct {
		record     *correlation.CorrelatedRecord
		linkMethod string
	}{
		{rowRecord, "PreviousRecord LSN"},
		{firstGenericRecord, "PreviousRecord LSN"},
		{secondGenericRecord, "PreviousRecord LSN"},
		{commitRecord, "TxID"},
	} {
		if event.Next == nil || event.Next.CorrelatedRecord != expected.record {
			t.Fatalf("next event = %+v, want record at LSN %s", event.Next, expected.record.LSN.ToStr())
		}
		if !strings.Contains(event.Next.Description, "(linked by "+expected.linkMethod+")") {
			t.Errorf("event description = %q, want link method %q", event.Next.Description, expected.linkMethod)
		}
		event = *event.Next
	}
	if event.Next != nil {
		t.Fatal("transaction chain should end at the commit record")
	}
}

func TestAddEventsStopsPreviousRecordWalkAtBeginRecord(t *testing.T) {
	rootRecord := beginCorrelatedRecord("tx-root", utils.LSN{P1: 1})
	otherBeginRecord := beginCorrelatedRecord("tx-other", utils.LSN{P1: 2})
	otherBeginRecord.LogRecord.CurrentLSN = otherBeginRecord.LSN
	genericLogRecord := &LDF.Record{
		CurrentLSN:     utils.LSN{P1: 3},
		PreviousRecord: otherBeginRecord.LogRecord,
		Generic_LOP:    &LDF.Generic_LOP{},
	}
	genericRecord := &correlation.CorrelatedRecord{
		LSN:       genericLogRecord.CurrentLSN,
		TxID:      "tx-root",
		Operation: "LOP_GENERIC",
		LogRecord: genericLogRecord,
	}
	timeline := Timeline{}

	timeline.AddEvents(correlation.CorrelationEngine{
		ByLSN: map[utils.LSN]*correlation.CorrelatedRecord{
			rootRecord.LSN:       rootRecord,
			otherBeginRecord.LSN: otherBeginRecord,
			genericRecord.LSN:    genericRecord,
		},
		ByTxID: map[string][]*correlation.CorrelatedRecord{
			"tx-root":  {rootRecord},
			"tx-other": {otherBeginRecord},
		},
	}, map[uint32]*page.Page{}, map[uint32]struct {
		ObjectId int32
		Name     string
	}{}, TableRows{}, nil)

	var root *Event
	for eventIdx := range timeline.events {
		if timeline.events[eventIdx].CorrelatedRecord == rootRecord {
			root = &timeline.events[eventIdx]
			break
		}
	}
	if root == nil {
		t.Fatal("transaction root not found")
	}
	if root.Next == nil || root.Next.CorrelatedRecord != genericRecord {
		t.Fatalf("root should link directly to the generic record, got %+v", root.Next)
	}
	if root.Next.Next != nil {
		t.Fatalf("begin record from the previous-record chain should not be linked: %+v", root.Next.Next)
	}
}

func TestAddEventsFallsBackAfterGenericBacktrackingLSNJump(t *testing.T) {
	beginRecord := beginCorrelatedRecord("tx-generic-jump", utils.LSN{P1: 1})
	jumpLogRecord := &LDF.Record{
		CurrentLSN:     utils.LSN{P1: 8},
		PreviousRecord: beginRecord.LogRecord,
	}
	genericLogRecord := &LDF.Record{
		CurrentLSN:     utils.LSN{P1: 4},
		PreviousRecord: jumpLogRecord,
		Generic_LOP:    &LDF.Generic_LOP{},
	}
	genericRecord := &correlation.CorrelatedRecord{
		LSN:       genericLogRecord.CurrentLSN,
		TxID:      "0000:00000000",
		Operation: "LOP_GENERIC",
		LogRecord: genericLogRecord,
	}
	timeline := Timeline{}

	timeline.AddEvents(correlation.CorrelationEngine{
		ByLSN: map[utils.LSN]*correlation.CorrelatedRecord{
			beginRecord.LSN:   beginRecord,
			genericRecord.LSN: genericRecord,
		},
		ByTxID: map[string][]*correlation.CorrelatedRecord{
			"tx-generic-jump": {beginRecord},
		},
	}, map[uint32]*page.Page{}, map[uint32]struct {
		ObjectId int32
		Name     string
	}{}, TableRows{}, nil)

	if timeline.events[0].Next == nil ||
		timeline.events[0].Next.CorrelatedRecord != genericRecord {
		t.Fatal("generic record should fall back to the closest earlier event after an LSN jump")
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

func TestAddEventsReportsRecordsNotRepresentedInTimeline(t *testing.T) {
	beginRecord := beginCorrelatedRecord("tx-4", utils.LSN{P1: 1})
	missingRecord := &correlation.CorrelatedRecord{
		LSN:       utils.LSN{P1: 2},
		TxID:      "tx-without-begin",
		Operation: "LOP_MODIFY",
	}
	timeline := Timeline{}

	output := captureTimelineOutput(t, func() {
		timeline.AddEvents(correlation.CorrelationEngine{
			ByLSN: map[utils.LSN]*correlation.CorrelatedRecord{
				beginRecord.LSN:   beginRecord,
				missingRecord.LSN: missingRecord,
			},
			ByTxID: map[string][]*correlation.CorrelatedRecord{
				"tx-4": {beginRecord},
			},
		}, map[uint32]*page.Page{}, map[uint32]struct {
			ObjectId int32
			Name     string
		}{}, TableRows{}, nil)
	})

	if !strings.Contains(output, missingRecord.LSN.ToStr()) ||
		!strings.Contains(output, "LOP_MODIFY") {
		t.Errorf("missing-record warning not reported:\n%s", output)
	}
	if len(timeline.events) != 1 || timeline.events[0].Next != nil {
		t.Errorf("unlinked record should be reported, not added as an event: %+v", timeline.events)
	}
}

func TestShowFormatsNextEventsAsLinkedChain(t *testing.T) {
	timeline := Timeline{events: []Event{{
		Timestamp:   time.Date(2026, time.December, 1, 12, 30, 0, 0, time.UTC),
		Description: "LOP_BEGIN_XACT",
		CorrelatedRecord: &correlation.CorrelatedRecord{
			LSN:       utils.LSN{P1: 1},
			TxID:      "tx-overlap",
			Operation: "LOP_BEGIN_XACT",
			Context:   "BEGIN",
		},
		Next: &Event{
			Description: "LOP_MODIFY on page 12, row 3",
			Next:         &Event{Description: "LOP_COMMIT_XACT"},
		},
	}}}

	var rendered strings.Builder
	if err := timeline.ShowTo(&rendered); err != nil {
		t.Fatalf("show timeline: %v", err)
	}
	output := rendered.String()
	for _, expected := range []string{
		"Timeline: 1 events (most recent first)",
		"TIME",
		"EVENT",
		"[2026-12-01 12:30:00]",
		"LOP_BEGIN_XACT",
		"|--> LOP_MODIFY on page 12, row 3",
		"\\--> LOP_COMMIT_XACT",
	} {
		if !strings.Contains(output, expected) {
			t.Errorf("timeline output does not contain %q:\n%s", expected, output)
		}
	}
	if strings.Contains(output, "LSN ") || strings.Contains(output, "transaction tx-overlap") {
		t.Errorf("timeline output should not include correlated-record details:\n%s", output)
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
