package LDF

import (
	datac "MSSQLParser/data"
	mslogger "MSSQLParser/logger"
	"MSSQLParser/utils"
	"errors"
	"fmt"
)

// Marks a point inside an open transaction
// that you can later roll back to without rolling back the whole transaction.
type LOP_MARK_SAVEPOINT struct {
	UknownLSN  utils.LSN
	SomeValue  uint16
	NameLen    uint32
	Name       []byte
	Uknown2    [4]byte
	SomeValue2 uint16
}

type LOP_PREP_XACT struct {
	MasterXDESID   utils.TransactionID
	Uknown         [14]byte
	PreLogBeginLSN utils.LSN
	Uknown2        [2]byte
	PrepareTime    [8]byte
}

type LOP_BEGIN_XACT struct {
	SPID                      uint16              //0-2
	Unknown                   [2]byte             //2-4
	BeginlogStatus            uint32              //4-8
	XactType                  uint32              //8-12
	Unknown2                  [4]byte             //12-16
	BeginTime                 [8]byte             //DateTime
	XactID                    uint32              //24-28
	Unknown3                  [10]byte            //28-38
	OldestActiveTransactionID utils.TransactionID //38-44
	Unknown4                  [10]byte            //44-54
	TransactionNameLen        uint16              //54-56
	TransactionSIDLen         uint16              //56-58
	Uknown5                   [2]byte
	TransactionName           string
	TransactionSID            []byte
}

type LOP_COMMIT_XACT struct {
	EndTime          [8]byte //DateTime
	TransactionBegin utils.LSN
	Unknown          [22]byte
	XactID           uint32
}

type LOP_BEGIN_CKPT struct {
	BeginTime      [8]byte
	Unknown        [10]byte
	BeginDBVersion uint16
	MaxDESID       utils.TransactionID
}

type LOP_END_CKPT struct {
	EndTime   [8]byte
	MinLSN    utils.LSN
	EndDBVers uint16
}

type LOP_COUNT_DELTA struct {
	RowId           utils.RowId //0-8 locate the page
	Uknown          uint32      //8-12  ?
	PreviousPageLSN utils.LSN   //12-22
	Unknown2        [2]byte     //22-24
	PartitionID     uint64      //24-32 locate the table

}

type LOP_INSERT_DELETE struct {
	RowId                utils.RowId //0-8 locate the page
	AllocUnitID          uint32      //8-12
	PreviousPageLSN      utils.LSN   //12-22
	Unknown2             [2]byte     //22-24
	PartitionID          uint64      //24-32 locate the table
	OffsetInRow          uint16      //starting position of the modified data within the data row
	ModifySize           uint16      //34-36
	RowFlags             [2]byte     //36-38
	NumElements          uint16      //38-40 num of varlen cols
	RowLogContentOffsets []uint16
	DataRow              *datac.DataRow
	RowLogContents       [][]byte // other rowlog contents except DataRow
}

type LOP_MODIFY struct {
	RowId                utils.RowId //0-8 locate the page
	AllocUnitID          uint32      //8-12  ?
	PreviousPageLSN      utils.LSN   //12-22
	Unknown2             [2]byte     //22-24
	PartitionID          uint64      //24-32 locate the table
	OffsetInRow          uint16      //starting position of the modified data within the data row
	ModifySize           uint16      //34-36
	RowFlags             [2]byte     //36-38
	NumElements          uint16      //38-40 num of varlen cols
	RowLogContentOffsets []uint16
	DataRow              *datac.DataRow
	RowLogContents       [][]byte // other rowlog contents except DataRow

}

/*other lop types that have RowID info*/
//62 bytes
type Generic_LOP struct {
	RowId           utils.RowId //0-8 locate the page
	Unknown         [4]byte     //8-12
	PreviousPageLSN utils.LSN   //12-22
	Unknown2        [2]byte     //22-24
	PartitionID     uint64      //24-32 locate the table
}

func (lop_count_delta *LOP_COUNT_DELTA) Process(bs []byte) {
	utils.Unmarshal(bs, lop_count_delta)
}

func (generic_lop *Generic_LOP) Process(bs []byte) {
	utils.Unmarshal(bs, generic_lop)
}

func (lop_begin_ckpt *LOP_BEGIN_CKPT) Process(bs []byte) {
	utils.Unmarshal(bs, lop_begin_ckpt)
}

func (lop_end_ckpt *LOP_END_CKPT) Process(bs []byte) {
	utils.Unmarshal(bs, lop_end_ckpt)
}

func (lop_prep_xact *LOP_PREP_XACT) Process(bs []byte) {
	utils.Unmarshal(bs, lop_prep_xact)
}

func (lop_prep_xact LOP_PREP_XACT) ShowInfo() {
	fmt.Printf("Prep XACT timestamp %s", utils.DateTimeTostr(lop_prep_xact.PrepareTime[:]))
}

func (lop_insert_del_mod LOP_INSERT_DELETE) ShowInfo() {
	fmt.Printf("FileID:PageID:SlotID %s Prev Page LSN %s Partition ID %d\n",
		lop_insert_del_mod.RowId.ToStr(), lop_insert_del_mod.PreviousPageLSN.ToStr(),
		lop_insert_del_mod.PartitionID)
}

func (Lop_Insert_Delete *LOP_INSERT_DELETE) Process(bs []byte) {
	if 40 > len(bs) {
		return
	}
	offset, err := utils.Unmarshal(bs, Lop_Insert_Delete)
	if err != nil {
		return
	}

	mslogger.Mslogger.Info(fmt.Sprintf("processing lop insert/del rec row %d page %d",
		Lop_Insert_Delete.RowId.SlotNumber, Lop_Insert_Delete.RowId.PageId))

	Lop_Insert_Delete.ProcessRowContents(bs[offset:])

}

func (Lop_Insert_Delete *LOP_INSERT_DELETE) ProcessRowContents(bs []byte) {

	bsoffset := uint16(0)
	if Lop_Insert_Delete.NumElements*2%4 != 0 {
		bsoffset += (4 - Lop_Insert_Delete.NumElements*2%4)
	}

	for _, rowlogcontentoffset := range Lop_Insert_Delete.RowLogContentOffsets {

		if rowlogcontentoffset == 0 { //exp to check
			bsoffset += 1 //move to next row log content
			continue
		}
		if int(bsoffset+rowlogcontentoffset) >= len(bs) ||
			int(rowlogcontentoffset) >= len(bs) {
			mslogger.Mslogger.Info(fmt.Sprintf("exceeded log block size by %d block size %d",
				bsoffset+rowlogcontentoffset, len(bs)))
			break
		}
		//statusA || corruption statusB || row-compression
		if bs[bsoffset] == 0x30 || bs[bsoffset] == 0x10 || bs[bsoffset] == 0x70 {
			if int(bsoffset) > len(bs) || int(bsoffset)+int(rowlogcontentoffset) > len(bs) {
				mslogger.Mslogger.Info(fmt.Sprintf("exiting exceeded log block size by %d block size %d pageID",
					bsoffset, len(bs)))
				return
			}
			datarow := new(datac.DataRow)
			datarow.Parse(bs[bsoffset:int(bsoffset)+int(rowlogcontentoffset)], int(bsoffset)+int(rowlogcontentoffset), 0)

			Lop_Insert_Delete.DataRow = datarow
		} else {
			mslogger.Mslogger.Info("lop insert/delete but datarow not found")
		}

	}
}

func (lop_modify *LOP_MODIFY) Process(bs []byte) error {
	if 40 > len(bs) {
		return errors.New("not enough data to parse")
	}
	offset, err := utils.Unmarshal(bs, lop_modify)
	if err != nil {
		return err
	}

	mslogger.Mslogger.Info(fmt.Sprintf("processing lop insert/modify del rec row %d page %d",
		lop_modify.RowId.SlotNumber, lop_modify.RowId.PageId))
	lop_modify.RowLogContents = make([][]byte, lop_modify.NumElements)

	startOffet := offset + 4
	for idx, endOffset := range lop_modify.RowLogContentOffsets {
		if startOffet+int(endOffset) > len(bs) {
			msg := fmt.Sprintf("exceeding available length in modify lop %d with modify size %d\n",
				startOffet+4+int(endOffset)-len(bs), lop_modify.ModifySize)
			mslogger.Mslogger.Info(msg)
			return errors.New(msg)
		}

		lop_modify.RowLogContents[idx] = make([]byte, endOffset)
		copy(lop_modify.RowLogContents[idx], bs[startOffet:startOffet+int(endOffset)])

		startOffet += int(endOffset)
	}

	return nil
}

func (lop_begin *LOP_BEGIN_XACT) Process(bs []byte) {

	readBytes, err := utils.Unmarshal(bs, lop_begin)
	if err != nil {
		mslogger.Mslogger.Error(err)
		return
	}

	if readBytes+int(lop_begin.TransactionNameLen) > len(bs) {
		return
	}

	lop_begin.TransactionName = utils.DecodeUTF16(bs[readBytes : uint16(readBytes)+lop_begin.TransactionNameLen])

	if readBytes+int(lop_begin.TransactionSIDLen)+int(lop_begin.TransactionNameLen) > len(bs) {
		return
	}

	copy(lop_begin.TransactionSID, bs[uint16(readBytes)+lop_begin.TransactionNameLen:uint16(readBytes)+lop_begin.TransactionNameLen+lop_begin.TransactionSIDLen])
}

func (lop_begin LOP_BEGIN_XACT) ShowInfo() {
	fmt.Printf("BegTime %s Xact ID %d Trans Name %s Trans SID %x\n",
		utils.DateTimeTostr(lop_begin.BeginTime[:]),
		lop_begin.XactID, lop_begin.TransactionName, lop_begin.TransactionSID)
}

func (lop_end_cpkt LOP_END_CKPT) ShowInfo() {
	fmt.Printf("EndTime %s database end version %d\n",
		utils.DateTimeTostr(lop_end_cpkt.EndTime[:]), lop_end_cpkt.EndDBVers)
}

func (lop_begin_ckpt LOP_BEGIN_CKPT) ShowInfo() {
	fmt.Printf("BegTime %s database begin version %d\n",
		utils.DateTimeTostr(lop_begin_ckpt.BeginTime[:]), lop_begin_ckpt.BeginDBVersion)
}

func (lop_commit *LOP_COMMIT_XACT) Process(bs []byte) {
	utils.Unmarshal(bs, lop_commit)

}

func (lop_commit LOP_COMMIT_XACT) ShowInfo() {
	fmt.Printf("EndTime %s Trans Begin %s XactID %d\n", utils.DateTimeTostr(lop_commit.EndTime[:]),
		lop_commit.TransactionBegin.ToStr(), lop_commit.XactID)
}
