package LDF

import (
	"encoding/hex"
	"encoding/json"
	mslogger "MSSQLParser/logger"
	"MSSQLParser/utils"
	"errors"
	"fmt"
	"math"
	"os"
	"reflect"
	"slices"
	"strings"
)

/*if a page is modified in the buffer cache, it isn't immediately written back to disk;
 instead, the page is marked as dirty
checkpoint writes the current in-memory modified pages (known as dirty pages)
 and transaction log information from memory to disk
Every data page keeps the LSN of the last log record that modified it.
every database caches log records in memory before flushing them to disk in batches of up to 60 KB.
hardened (been saved to the log file) log records
A write-ahead logging mechanism guarantees that dirty data pages are never saved into
the data files until the corresponding log records are hardened in the transaction log

Current LSN in a VLF marks the end of transaction logfile
MinLSN is the log sequence number of the oldest log record that is required for a successful database-wide rollback.
MinLSN is determined by looking at the oldest uncommitted transaction or the oldest dirty page across the entire database
 that hasn't been written to disk by a checkpoint.

SIMPLE recovery model, the active part of transaction log starts with VLF, which contains
 MinLSN = the earliest LSN required for recovery, which may be:

    the checkpoint begin LSN

    OR the oldest active transaction LSN

    OR replication/truncation markers

MinLSN=min⁡(OldestActiveTransactionLSN, CheckpointBeginLSN, UnreplicatedLSN)


unreplicatedLSN (or the oldest unreplicated transaction LSN) is the starting
Log Sequence Number of the oldest committed transaction that has not yet been processed by SQL
 Server replication tools
 (Transactional Replication, Change Data Capture (CDC), or Change Tracking).

Checkpoint completed
dbi_checkptLSN > MinLSN (open transactions that started after the checkpoint began)
The oldest active transaction began before the checkpoint.
MinLSN = OldestActiveXactLSN
→ this is earlier than Dbi_checkptLSN.

***No active transactions OR no replication OR no backup ***
minLSN = first log record of the first active VLF

All dirty pages flushed
the oldest LSN of the oldest active transaction or the last CHECKPOINT
*/

/* LSN structure
4:The VLF number where the log record is located,
4: The starting block number of the log segment where the log record is located (i.e., the block
number of the above 512-byte size), with a length of 4 bytes, and the block numbers in each log
segment are numbered sequentially starting from 0. e.g. 0x001b2=434 => 8192+434*512
(starting physical offset)
2: The slot number where the log record is located, in the log offset array
in the SIMPLE recovery model, the active part of transaction log starts with VLF, which contains
the oldest LSN of the oldest active transaction
the last CHECKPOINT
the FULL or BULK LOGGED recovery models, the active part of transaction log starts with
VLF, which contains the oldest of the following:
LSN of the last log backup
LSN of the oldest active transaction
LSN of the process that reads transaction log records
*/

const (
	FlagFirstInSector uint8 = 0x01
	FlagLastInSector  uint8 = 0x02
	FlagFirstInBlock  uint8 = 0x04
	FlagLastInBlock   uint8 = 0x08
	FlagCommit        uint8 = 0x10
	FlagCLR           uint8 = 0x20
	FlagBeginXact     uint8 = 0x40
	FlagReserved      uint8 = 0x80
)

const ValidFlags uint8 = FlagFirstInSector | FlagLastInSector | FlagFirstInBlock | FlagLastInBlock |
	FlagCommit |
	FlagCLR | FlagBeginXact | FlagReserved

var LOGBLOCKMINSIZE int = 512

const DefaultVLFLogBlockOffset int64 = 8192

type VLFs []VLF

type VLF struct {
	Header *VLFHeader
	Blocks []LogBlock
}

type LogBlock struct {
	Header        *LogBlockHeader
	Records       Records
	RecordOffsets RecordOffsets
}

type logRecordColumn struct {
	name       string
	fieldIndex int
	subIndex   int
	derived    string
}

var logRecordColumnDefinitions = logRecordColumns(reflect.TypeOf(Record{}))

func (records Records) GetLogRecordHeaders() []string {
	headers := make([]string, len(logRecordColumnDefinitions))
	for index, column := range logRecordColumnDefinitions {
		headers[index] = column.name
	}
	return headers
}

func (record *Record) GetLogRecordValues() ([]string, error) {
	if record == nil {
		return nil, fmt.Errorf("cannot export a nil LDF record")
	}

	recordValue := reflect.ValueOf(record).Elem()
	values := make([]string, 0, len(logRecordColumnDefinitions))
	for _, column := range logRecordColumnDefinitions {
		switch column.derived {
		case "operation-type":
			values = append(values, record.GetOperationType())
			continue
		case "operation-description":
			values = append(values, record.GetOperationTypeDescription())
			continue
		case "context-type":
			values = append(values, record.GetContextType())
			continue
		case "context-description":
			values = append(values, record.GetContextTypeDescription())
			continue
		}

		value := recordValue.Field(column.fieldIndex)
		if column.subIndex >= 0 {
			if value.IsNil() {
				values = append(values, "")
				continue
			}
			value = value.Elem().Field(column.subIndex)
		}

		formatted, err := formatLogRecordField(column.name, value)
		if err != nil {
			return nil, fmt.Errorf("formatting %s: %w", column.name, err)
		}
		values = append(values, formatted)
	}
	return values, nil
}

func logRecordColumns(recordType reflect.Type) []logRecordColumn {
	recordFieldColumn := func(name string) logRecordColumn {
		field, ok := recordType.FieldByName(name)
		if !ok {
			panic("LDF.Record is missing field " + name)
		}
		return logRecordColumn{name: name, fieldIndex: field.Index[0], subIndex: -1}
	}

	columns := []logRecordColumn{
		recordFieldColumn("CurrentLSN"),
		{name: "Operation Type", fieldIndex: -1, derived: "operation-type"},
		{name: "Operation Description", fieldIndex: -1, derived: "operation-description"},
		{name: "Context Type", fieldIndex: -1, derived: "context-type"},
		{name: "Context Description", fieldIndex: -1, derived: "context-description"},
		recordFieldColumn("PreviousLSN"),
		recordFieldColumn("TransactionID"),
	}

	for fieldIndex := 0; fieldIndex < recordType.NumField(); fieldIndex++ {
		field := recordType.Field(fieldIndex)
		if !strings.HasPrefix(field.Name, "Lop_") && field.Name != "Generic_LOP" {
			continue
		}

		if field.Type.Kind() == reflect.Pointer && field.Type.Elem().Kind() == reflect.Struct {
			subType := field.Type.Elem()
			for subIndex := 0; subIndex < subType.NumField(); subIndex++ {
				subField := subType.Field(subIndex)
				if isUnknownLogRecordField(subField.Name) {
					continue
				}
				columns = append(columns, logRecordColumn{
					name:       field.Name + "." + subField.Name,
					fieldIndex: fieldIndex,
					subIndex:   subIndex,
				})
			}
			continue
		}

		columns = append(columns, logRecordColumn{name: field.Name, fieldIndex: fieldIndex, subIndex: -1})
	}

	return columns
}

func isUnknownLogRecordField(name string) bool {
	name = strings.ToLower(name)
	return strings.Contains(name, "unknown") || strings.Contains(name, "uknown")
}

func formatLogRecordField(name string, value reflect.Value) (string, error) {
	isDateTime := strings.HasSuffix(name, ".BeginTime") ||
		strings.HasSuffix(name, ".EndTime") ||
		strings.HasSuffix(name, ".PrepareTime")
	if isDateTime && (value.Kind() == reflect.Array || value.Kind() == reflect.Slice) &&
		value.Type().Elem().Kind() == reflect.Uint8 && value.Len() == 8 {
		bytes := make([]byte, value.Len())
		for index := range bytes {
			bytes[index] = byte(value.Index(index).Uint())
		}
		return utils.DateTimeTostr(bytes), nil
	}
	return formatLogRecordValue(value)
}

func formatLogRecordValue(value reflect.Value) (string, error) {
	if !value.IsValid() {
		return "", nil
	}
	for value.Kind() == reflect.Interface || value.Kind() == reflect.Pointer {
		if value.IsNil() {
			return "", nil
		}
		value = value.Elem()
	}

	if value.CanInterface() {
		if stringer, ok := value.Interface().(interface{ ToStr() string }); ok {
			return stringer.ToStr(), nil
		}
	}

	switch value.Kind() {
	case reflect.Array, reflect.Slice:
		if value.Type().Elem().Kind() == reflect.Uint8 {
			bytes := make([]byte, value.Len())
			for index := range bytes {
				bytes[index] = byte(value.Index(index).Uint())
			}
			return hex.EncodeToString(bytes), nil
		}

		parts := make([]string, value.Len())
		for index := range parts {
			part, err := formatLogRecordValue(value.Index(index))
			if err != nil {
				return "", err
			}
			parts[index] = part
		}
		return strings.Join(parts, "|"), nil
	case reflect.Struct:
		if !value.CanInterface() {
			return "", fmt.Errorf("cannot access value of type %s", value.Type())
		}
		encoded, err := json.Marshal(value.Interface())
		if err != nil {
			return "", err
		}
		return string(encoded), nil
	default:
		if !value.CanInterface() {
			return "", fmt.Errorf("cannot access value of type %s", value.Type())
		}
		return fmt.Sprint(value.Interface()), nil
	}
}

type RecordOffsets []uint16

/*VLF starts with a parity byte*/
/*72 bytes*/
type VLFHeader struct {
	Unknown1    [1]byte
	Parity      uint8 //2
	DatabaseID  uint16
	FSeqNo      uint32 //4- keeps track of the vlf order
	Unknown2    [8]byte
	FileSize    uint64    //16-24
	StartOffset uint64    //24- points to logblock header?
	CreateLSN   utils.LSN //32- value at the time the VLF was added to the transaction log.
	Status      uint8     //?

	FileId       uint8
	RecordUnitId uint8
}

// log block is integer multiple of 512 <60KB
// The first block always has a block offset that points past the first 8 KB in the VLF
type LogBlockHeader struct {
	FlagBit           uint8
	Unknown1          uint8
	NofSlots          uint16    //2-4number of live log records
	Size              uint16    //4-6 in-use area within from the beginnign of the log blocks to the end of array of record offsets
	BlockSectorCount  uint16    //6-8 number of 512-byte sectors in the log block
	Checksum          uint32    //8-12
	FirstLSN          utils.LSN // 12-22
	Padding           [6]byte
	BlockSeqNum       uint32              //28	-32
	SlotCapacity      uint32              //32-36
	FirstRecordOffset uint32              //36-40
	PrevBlockOffset   uint32              //40-44
	VLFSequenceNum    uint32              //44-48
	GenerationTag     uint32              //48-52
	TransactionId     utils.TransactionID //52-58
	HeaderSize        uint32              //52-56
}

// The fifth bit indicates whether the block is the first block
func (logblockheader LogBlockHeader) IsFirst() bool {
	return logblockheader.FlagBit&0x4 == 0x04
}

// the fourth bit indicates whether it is the last block.
func (logblockheader LogBlockHeader) IsLast() bool {
	return logblockheader.FlagBit&0x08 == 0x08
}

func (logblockheader LogBlockHeader) IsUnwritten() bool {
	return logblockheader.FlagBit&0xc0 == 0xc0
}

// exclude non valid flags
func (logblockheadr LogBlockHeader) IsFlagValid() bool {
	return (logblockheadr.FlagBit & ^ValidFlags) == 0 && logblockheadr.FlagBit&0xc0 != 0xc0
}

func (logBlock LogBlock) GetSize() int64 {
	nofBlocks := int64(math.Ceil(float64(logBlock.Header.Size) / float64(LOGBLOCKMINSIZE)))
	return nofBlocks * int64(LOGBLOCKMINSIZE)
}

func (vlfs *VLFs) Process(file os.File, carve bool) int {
	recordsProcessed := 0

	offset := int64(8192)

	fi, err := file.Stat()
	if err != nil {
		fmt.Printf("Could not obtain stat, handle error")

	}

	for offset < fi.Size() {
		vlf := new(VLF)

		bs := make([]byte, 72)
		_, err := file.ReadAt(bs, offset)

		if err != nil {
			fmt.Printf("error reading at %d \n", offset)
			return recordsProcessed
		}
		vlfheader := new(VLFHeader)
		vlfheader.Process(bs)

		if int64(vlfheader.FileSize) == 0 {
			msg := fmt.Sprintf("VLF header size is zero exiting processing vlfs at offset %d", offset)
			mslogger.Mslogger.Warning(msg)
			break
		}

		if vlfheader.FSeqNo > 0 {
			vlf.Header = vlfheader

			mslogger.Mslogger.Info(fmt.Sprintf("Located VLF at %d length %0.2f MB First LSN %s",
				offset,
				float64(vlfheader.FileSize)/1024/1024, vlfheader.CreateLSN.ToStr()))

			recordsProcessed += vlf.Process(file, vlfheader.FirstLogBlockOffset(), carve)

			*vlfs = append(*vlfs, *vlf)
		} else {
			msg := fmt.Sprintf("invalid VLF header at offset %d continuing search", offset)
			mslogger.Mslogger.Warning(msg)
		}

		offset += int64(vlfheader.FileSize) //needs check
	}
	return recordsProcessed

}

func (vlf *VLF) Process(file os.File, offset int64, carve bool) int {
	recordsProcessed := 0
	logBlockoffset := int64(0)
	maxOffset := offset + int64(vlf.Header.FileSize)
	if maxOffset <= offset {
		maxOffset = offset + DefaultVLFLogBlockOffset
	}
	for currentOffset := offset; currentOffset < maxOffset; {
		//log block always align to 512 bytes
		if currentOffset%512 != 0 {
			msg := fmt.Sprintf("log block offset %d not aligned to 512 bytes, skipping to next 512 byte boundary", currentOffset)
			mslogger.Mslogger.Warning(msg)
			currentOffset += 512 - (currentOffset % 512)
		}

		//log block header
		bs := make([]byte, 72)

		_, err := file.ReadAt(bs, currentOffset)
		if err != nil {
			msg := fmt.Sprintf("error reading log while parsing logblock at %d\n", currentOffset)
			mslogger.Mslogger.Error(msg)
			return recordsProcessed
		}

		logBlock := new(LogBlock)
		logBlock.ProcessHeader(bs)

		if logBlock.Header.FirstLSN.IsZeroed() {
			msg := fmt.Sprintf("LogBlock header first LSN is zero at offset %d continuing", currentOffset)
			mslogger.Mslogger.Warning(msg)
			currentOffset += int64(LOGBLOCKMINSIZE)
			continue
		} else if logBlock.Header.FirstLSN.P1 != vlf.Header.FSeqNo {
			msg := fmt.Sprintf("LogBlock header first LSN P1 %d does not match VLF FSeqNo %d at offset %d continuing",
				logBlock.Header.FirstLSN.P1, vlf.Header.FSeqNo, currentOffset)
			mslogger.Mslogger.Warning(msg)
			currentOffset += int64(LOGBLOCKMINSIZE)
			continue
		} else if logBlock.Header.Size == 0 {
			msg := fmt.Sprintf("LogBlock header size is zero at offset %d continuing", currentOffset)
			mslogger.Mslogger.Warning(msg)
			currentOffset += int64(LOGBLOCKMINSIZE)
			continue
		} else if !logBlock.Header.IsFlagValid() {
			msg := fmt.Sprintf("LogBlock header invalid at offset %d continuing", currentOffset)
			mslogger.Mslogger.Warning(msg)
			currentOffset += int64(LOGBLOCKMINSIZE)
			continue
		} else if logBlock.Header.NofSlots == 0 || logBlock.Header.NofSlots > 500 {
			msg := fmt.Sprintf("LogBlock header NofSlots is invalid at offset %d continuing", currentOffset)
			mslogger.Mslogger.Warning(msg)
			currentOffset += int64(LOGBLOCKMINSIZE)
			continue
		}
		mslogger.Mslogger.Info(fmt.Sprintf("Located log block at %d Nof Slots %d",
			currentOffset, logBlock.Header.NofSlots))
		//logBlock size

		bs = make([]byte, logBlock.Header.Size)

		_, err = file.ReadAt(bs, currentOffset)
		if err != nil {
			msg := fmt.Sprintf("error reading log while parsing logblock at %d\n", currentOffset)
			mslogger.Mslogger.Error(msg)
			return recordsProcessed
		}

		recordsProcessedAtThisRound, err := logBlock.ProcessRecords(bs, currentOffset, carve)
		if err != nil {
			currentOffset += int64(LOGBLOCKMINSIZE)
			continue
		}

		recordsProcessed += recordsProcessedAtThisRound

		vlf.Blocks = append(vlf.Blocks, *logBlock)

		currentOffset += int64(logBlock.GetSize())
		logBlockoffset = currentOffset - offset
		if logBlockoffset >= int64(vlf.Header.FileSize) {
			break
		}
	}
	return recordsProcessed

}

//LOP_INSERT_ROWS, LOP_DELETE_ROWS, and LOP_MODIFY_RO
// LOP_BEGIN_XACT operations. This log record marks the beginning of a transaction
// the only log record that contains the date and time when the transaction started,
//user SID

func (logBlock *LogBlock) ProcessRecords(bs []byte, baseOffset int64, carve bool) (int, error) {
	recordOffsets := make(RecordOffsets, logBlock.Header.NofSlots)
	var endRecordOffset int

	LSN_to_Record := make(map[utils.LSN]*Record)
	allRecordOffsetsAreZero := true

	for recordId := range recordOffsets {
		if len(bs) < 2*(recordId+1) {
			msg := fmt.Sprintf("log record id exceeds buffer at %d", baseOffset+int64(recordId))
			mslogger.Mslogger.Warning(msg)
			break
		}
		recordOffset := utils.ToUint16(bs[len(bs)-2*(recordId+1) : len(bs)-2*recordId])
		if recordOffset != 0 {
			recordOffsets[recordId] = recordOffset
			allRecordOffsetsAreZero = false
		}

	}

	if allRecordOffsetsAreZero {
		msg := fmt.Sprintf("all log record offsets are zero at offset %d", baseOffset)
		mslogger.Mslogger.Warning(msg)
		return 0, errors.New(msg)
	}

	currentLSN := logBlock.Header.FirstLSN
	if currentLSN.IsZeroed() {
		msg := fmt.Sprintf("log block first LSN is zero at offset %d", baseOffset)
		mslogger.Mslogger.Warning(msg)
		return 0, errors.New(msg)
	} else if currentLSN.P1 == 0xc0c0c0c0 && currentLSN.P2 == 0xc0c0c0c0 && currentLSN.P3 == 0xc0c0 {
		msg := fmt.Sprintf("log block first LSN is not in use at offset %d", baseOffset)
		mslogger.Mslogger.Warning(msg)
		return 0, errors.New(msg)
	}

	//noticed out of order offsets
	slices.Sort(recordOffsets)

	for idx, recordOffset := range recordOffsets {
		if recordOffset == 0 {
			msg := fmt.Sprintf("log record offset is zero at offset %d", baseOffset)
			mslogger.Mslogger.Warning(msg)
			continue
		}
		if len(bs) <= int(recordOffset)+4 {
			msg := fmt.Sprintf("log record offset exceeds buffer at %d",
				baseOffset+int64(recordOffset))
			mslogger.Mslogger.Warning(msg)
			break
		}
		record := new(Record)
		prefix := new(RecordPrefix)
		utils.Unmarshal(bs[recordOffset:], prefix)

		record.Prefix = prefix
		//account for record prefix
		utils.Unmarshal(bs[recordOffset+4:], record)
		LSN_to_Record[currentLSN] = record

		record.CurrentLSN = currentLSN

		prevRecord := LSN_to_Record[record.PreviousLSN]

		//within the same vlf P1 of LSN must be the same
		if prevRecord != nil && prevRecord.CurrentLSN.P1 != record.CurrentLSN.P1 {
			msg := fmt.Sprintf("log record previous LSN %s does not match current LSN %s at offset %d",
				prevRecord.CurrentLSN.ToStr(), record.CurrentLSN.ToStr(),
				baseOffset+int64(recordOffset))
			mslogger.Mslogger.Warning(msg)
			return 0, errors.New(msg)
		}

		//currentLSN must differ
		if prevRecord != nil && prevRecord.CurrentLSN != record.CurrentLSN {
			prevRecord.NextRecord = record
			record.PreviousRecord = prevRecord

		}

		currentLSN.Increment()

		//omit carved records
		if !carve && record.Carved {
			continue
		}
		//recordHeader Size
		recordOffset += 20 + 4

		if idx < len(recordOffsets)-1 {
			endRecordOffset = int(recordOffsets[idx+1])
		} else {
			endRecordOffset = len(bs) - 1
		}

		if recordOffset > uint16(endRecordOffset) {
			mslogger.Mslogger.Warning(fmt.Sprintf("lop body record offset exceeds end record offset %d %d", recordOffset, endRecordOffset))
			continue
		}

		if endRecordOffset > len(bs) {
			mslogger.Mslogger.Warning(fmt.Sprintf("lop body end record offset exceeds buffer length %d %d", endRecordOffset, len(bs)))
			break
		}

		switch OperationsType[record.Operation] {
		case "LOP_COUNT_DELTA":
			lop_count_delta := new(LOP_COUNT_DELTA)
			lop_count_delta.Process(bs[recordOffset:endRecordOffset])

		case "LOP_INSERT_ROW", "LOP_DELETE_ROW", "LOP_INSERT_SPLIT",
			"LOP_DELETE_SPLIT":

			lop_insert_delete := new(LOP_INSERT_DELETE)

			// here we have datarows
			if record.GetContextType() == "LCX_HEAP" || record.GetContextType() == "LCX_CLUSTERED" {
				lop_insert_delete.Process(bs[recordOffset:endRecordOffset])
				record.Lop_Insert_Delete = lop_insert_delete
			}

		case "LOP_MODIFY_ROW", "LOP_MODIFY_SPLIT", "LOP_MODIFY_COLUMN", "LOP_MODIFY_HEADER":

			if record.GetContextType() == "LCX_HEAP" ||
				record.GetContextType() == "LCX_CLUSTERED" ||
				record.GetContextType() == "LCX_INDEX_LEAF" ||
				record.GetContextType() == "LCX_INDEX_INTERMEDIATE" ||
				record.GetContextType() == "LCX_LOB_DATA" ||
				record.GetContextType() == "LCX_METADATA" {
				lop_modify := new(LOP_MODIFY)
				lop_modify.Process(bs[recordOffset:endRecordOffset])
				record.Lop_Modify = lop_modify

			}

		case "LOP_BEGIN_XACT":
			lop_begin_xact := new(LOP_BEGIN_XACT)
			lop_begin_xact.Process(bs[recordOffset:endRecordOffset])
			record.Lop_Begin = lop_begin_xact
		case "LOP_COMMIT_XACT", "LOP_ABORT_XACT":
			lop_commit := new(LOP_COMMIT_XACT)
			lop_commit.Process(bs[recordOffset:endRecordOffset])
			record.Lop_Commit = lop_commit
		case "LOP_BEGIN_CKPT":
			lop_begin_ckpt := new(LOP_BEGIN_CKPT)
			lop_begin_ckpt.Process(bs[recordOffset:endRecordOffset])
			record.Lop_Begin_CKPT = lop_begin_ckpt
		case "LOP_END_CKPT":
			lop_end_ckpt := new(LOP_END_CKPT)
			lop_end_ckpt.Process(bs[recordOffset:endRecordOffset])
			record.Lop_End_CKPT = lop_end_ckpt
		case "LOP_EXPUNGE_ROWS", "LOP_SET_FREE_SPACE", "LOP_SET_BITS":
			lop_exp_row := new(Generic_LOP)
			lop_exp_row.Process(bs[recordOffset:endRecordOffset])
			record.Generic_LOP = lop_exp_row
		case "LOP_PREP_XACT":
			lop_prep_xact := new(LOP_PREP_XACT)
			lop_prep_xact.Process(bs[recordOffset:endRecordOffset])
			record.Lop_Prep = lop_prep_xact
		default:

			mslogger.Mslogger.Info(fmt.Sprintf("record LSN %s Unsupported lop operation %s data %x", record.CurrentLSN.ToStr(),
				OperationsType[record.Operation], bs[recordOffset:endRecordOffset]))
		}

		logBlock.Records = append(logBlock.Records, record)

		mslogger.Mslogger.Info(fmt.Sprintf("Record LSN %s type %s at %d",
			record.CurrentLSN.ToStr(), record.GetOperationType(),
			int64(recordOffset)+baseOffset-24))

	}
	return len(logBlock.Records), nil
}

func (logBlock *LogBlock) ProcessHeader(bs []byte) {
	logBlockHeader := new(LogBlockHeader)
	logBlockHeader.Process(bs)
	logBlock.Header = logBlockHeader
}

func (logBlockHeader *LogBlockHeader) Process(bs []byte) {
	utils.Unmarshal(bs, logBlockHeader)
}

func (vlfheader VLFHeader) FirstLogBlockOffset() int64 {
	if vlfheader.StartOffset > 0 {
		return int64(vlfheader.StartOffset) + int64(LOGBLOCKMINSIZE)
	}
	return DefaultVLFLogBlockOffset
}

func (logBlock LogBlock) ShowInfo(filterloptype string) {

	fmt.Printf("Log Block Header Slots %d size %d FirstLSN %s\n",
		logBlock.Header.NofSlots, logBlock.Header.Size, logBlock.Header.FirstLSN.ToStr())

	for _, record := range logBlock.Records {
		record.ShowLOPInfo(filterloptype)
	}
}

func (vlfheader *VLFHeader) Process(bs []byte) {
	utils.Unmarshal(bs, vlfheader)
}

func (vlfheader VLFHeader) CreateToStr() string {
	return vlfheader.CreateLSN.ToStr()
}

func (vlf VLF) ShowInfo(filterloptype string) {
	fmt.Printf("VLF Header\n")
	fmt.Printf("database_id %d begin_offset %d size %d sequence number %d parity %d create_lsn %s\n",
		vlf.Header.DatabaseID, vlf.Header.StartOffset,
		vlf.Header.FileSize, vlf.Header.FSeqNo, vlf.Header.Parity, vlf.Header.CreateToStr())
	for _, logblock := range vlf.Blocks {
		logblock.ShowInfo(filterloptype)
	}
}

func (vlf VLF) WalkLSN(direction string, filterloptype string) {
	for _, logblock := range vlf.Blocks {
		for _, record := range logblock.Records {
			record.WalkInfo(direction, filterloptype)
		}
	}
}
