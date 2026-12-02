package correlation

import (
	LDF "MSSQLParser/ldf"
	"MSSQLParser/utils"
	"fmt"
	"slices"
	"time"
)

type CorrelationRecords []*CorrelatedRecord

type CorrelatedRecord struct {
	LSN       utils.LSN
	TxID      string
	XactID    uint32
	Operation string
	Context   string

	PartitionId uint64
	ObjectID    int32
	Timestamp   time.Time
	RowId       *utils.RowId
	LogRecord   *LDF.Record
}

type CorrelationEngine struct {
	ByLSN      map[utils.LSN]*CorrelatedRecord
	ByTxID     map[string][]*CorrelatedRecord
	ByXactID   map[uint32][]*CorrelatedRecord
	ByPage     map[uint32][]*CorrelatedRecord
	ByObjectID map[int32][]*CorrelatedRecord
}

func (records CorrelationRecords) SortByLSN() {
	slices.SortFunc(records, func(a, b *CorrelatedRecord) int {
		if a == nil {
			if b == nil {
				return 0
			}
			return 1
		}
		if b == nil {
			return -1
		}
		if a.LSN.IsLess(b.LSN) {
			return -1
		}
		if b.LSN.IsLess(a.LSN) {
			return 1
		}
		return 0
	})
}

func (ce *CorrelationEngine) CorrelateRecords(records LDF.Records, partitionIdToObjectId map[uint64]int32) {
	if ce.ByLSN == nil {
		ce.ByLSN = make(map[utils.LSN]*CorrelatedRecord)
	}
	if ce.ByTxID == nil {
		ce.ByTxID = make(map[string][]*CorrelatedRecord)
	}
	if ce.ByXactID == nil {
		ce.ByXactID = make(map[uint32][]*CorrelatedRecord)
	}
	if ce.ByPage == nil {
		ce.ByPage = make(map[uint32][]*CorrelatedRecord)
	}
	if ce.ByObjectID == nil {
		ce.ByObjectID = make(map[int32][]*CorrelatedRecord)
	}

	for _, record := range records {
		cr := &CorrelatedRecord{
			LSN:       record.CurrentLSN,
			TxID:      record.TransactionID.ToStr(),
			LogRecord: record,
			Context:   record.GetContextTypeDescription(),
			Operation: record.GetOperationTypeDescription(),
		}
		if record.Lop_Insert_Delete != nil {
			cr.RowId = new(utils.RowId)
			//use zero based numbering log file
			cr.RowId.FileId = record.Lop_Insert_Delete.RowId.FileId - 1
			cr.RowId.PageId = record.Lop_Insert_Delete.RowId.PageId
			cr.RowId.SlotNumber = record.Lop_Insert_Delete.RowId.SlotNumber

			cr.PartitionId = record.Lop_Insert_Delete.PartitionID
			cr.ObjectID = partitionIdToObjectId[cr.PartitionId]
		} else if record.Generic_LOP != nil {
			cr.RowId = new(utils.RowId)
			cr.RowId.FileId = record.Generic_LOP.RowId.FileId - 1
			cr.RowId.PageId = record.Generic_LOP.RowId.PageId
			cr.RowId.SlotNumber = record.Generic_LOP.RowId.SlotNumber

			cr.PartitionId = record.Generic_LOP.PartitionID
			cr.ObjectID = partitionIdToObjectId[cr.PartitionId]
		} else if record.Lop_Modify != nil {
			cr.RowId = new(utils.RowId)
			cr.RowId.FileId = record.Lop_Modify.RowId.FileId - 1
			cr.RowId.PageId = record.Lop_Modify.RowId.PageId
			cr.RowId.SlotNumber = record.Lop_Modify.RowId.SlotNumber

			cr.PartitionId = record.Lop_Modify.PartitionID
			cr.ObjectID = partitionIdToObjectId[cr.PartitionId]
		} else if record.Lop_Begin != nil {
			cr.Timestamp = utils.DateTimeToTime(record.Lop_Begin.BeginTime[:])
			cr.XactID = record.Lop_Begin.XactID
		} else if record.Lop_Begin_CKPT != nil {
			cr.Timestamp = utils.DateTimeToTime(record.Lop_Begin_CKPT.BeginTime[:])
		} else if record.Lop_End_CKPT != nil {
			cr.Timestamp = utils.DateTimeToTime(record.Lop_End_CKPT.EndTime[:])
		} else if record.Lop_Commit != nil {
			cr.Timestamp = utils.DateTimeToTime(record.Lop_Commit.EndTime[:])
			cr.XactID = record.Lop_Commit.XactID
		} else if record.Lop_Prep != nil {
			cr.Timestamp = utils.DateTimeToTime(record.Lop_Prep.PrepareTime[:])
		}

		ce.ByLSN[record.CurrentLSN] = cr
		if cr.TxID != "0000:00000000" {
			ce.ByTxID[cr.TxID] = append(ce.ByTxID[cr.TxID], cr)
		}
		if cr.XactID != 0 {
			ce.ByXactID[cr.XactID] = append(ce.ByXactID[cr.XactID], cr)
		}
		if cr.RowId != nil && cr.RowId.PageId != 0 {
			ce.ByPage[cr.RowId.PageId] =
				append(ce.ByPage[cr.RowId.PageId], cr)
		}
		if cr.ObjectID != 0 {
			ce.ByObjectID[cr.ObjectID] = append(ce.ByObjectID[cr.ObjectID], cr)
		}
	}
}

func (cr CorrelatedRecord) Show() {
	fmt.Printf("LSN %s transaction %s %s %s",
		cr.LSN.ToStr(), cr.TxID, cr.Operation, cr.Context)

	if cr.ObjectID != 0 {
		fmt.Printf("object %d ", cr.ObjectID)
	}

	if cr.PartitionId != 0 {
		fmt.Printf("partitionId %d", cr.PartitionId)
	}

	if cr.XactID != 0 {
		fmt.Printf(" xact %d", cr.XactID)
	}
	if !cr.Timestamp.IsZero() {
		fmt.Printf(" timestamp %s", cr.Timestamp.Format(time.RFC3339))
	}
	if cr.RowId != nil {
		fmt.Printf(" row %s", cr.RowId.ToStr())
	}
	fmt.Println()

	if cr.LogRecord != nil {
		cr.LogRecord.ShowLOPInfo("any")
	}
}
