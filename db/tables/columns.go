package tables

import (
	"MSSQLParser/data"
	"MSSQLParser/logger"

	LDF "MSSQLParser/ldf"
	mslogger "MSSQLParser/logger"
	"MSSQLParser/page"
	"MSSQLParser/utils"
	"bytes"
	"fmt"
	"time"

	"golang.org/x/text/encoding/charmap"
)

type ColData struct {
	Content       []byte
	LoggedColData *ColData
}

type Computed struct {
	Definition string
}

type ColMap map[string]ColData //name->coldata

type Row struct {
	ColMap            ColMap
	LoggedOperation   string
	Carved            bool
	Logged            bool
	LogDate           time.Time
	RowId             utils.RowId
	PageBasedLSN      utils.LSN
	LogBasedLSN       utils.LSN
	LogBasedLinkedRow *Row
}

type Column struct {
	Name         string
	Type         string
	Size         int16
	Id           uint16
	IndexId      uint16
	VarLenOrder  uint16
	CollationId  uint32
	Precision    uint8
	Scale        uint8
	Charmap      *charmap.Charmap
	CodePage     string
	OffsetMap    map[uint64]int16 //partitionId -> offset
	IsNullable   bool
	IsAnsiPadded bool
	IsIdentity   bool
	IsRowGUIDCol bool
	IsComputed   bool
	IsPersisted  bool
	IsColumnSet  bool
	IsFilestream bool
	Computed     *Computed
}

func (row *Row) UpdateWithLogRecord(record *LDF.Record, pageFlushed bool, tableSchma []Column) {

	row.LoggedOperation = record.GetOperationType()
	switch row.LoggedOperation {
	case "LOP_INSERT_ROW":
		if pageFlushed {
			row.MarkInserted(record)

		}

	case "LOP_MODIFY_ROW":

		row.MarkModified(record, tableSchma, pageFlushed, false)

	case "LOP_MODIFY_COLUMN":
		row.MarkPartialModified(record, tableSchma, pageFlushed, false)

	case "LOP_DELETE_ROW":
		if !pageFlushed {
			row.MarkDeleted(record)
		}
	}

}

func (row *Row) MarkPartialModified(record *LDF.Record, tableSchema []Column,
	pageFlushed bool, carved bool) {
	row.Logged = true
	row.LogDate = record.GetBeginCommitDateObj()
	row.LogBasedLSN = record.CurrentLSN
	if !pageFlushed {
		row.LoggedOperation += " Pending flushing, Modified at " +
			record.GetBeginCommitDate() + fmt.Sprintf(" commited at %s", record.GetEndCommitDate())
	} else {
		row.LoggedOperation += " Flushed, Modified at " +
			record.GetBeginCommitDate() + fmt.Sprintf(" commited at %s", record.GetEndCommitDate())
	}
}

func (row *Row) MarkDeleted(record *LDF.Record) {
	row.LoggedOperation = "Deleted at  " + record.GetBeginCommitDate() +
		fmt.Sprintf(" commited at %s", record.GetEndCommitDate())
	row.Logged = true
	row.LogDate = record.GetBeginCommitDateObj()
	row.LogBasedLSN = record.CurrentLSN
}

func (row *Row) MarkInserted(record *LDF.Record) {
	row.Logged = true

	row.LogDate = record.GetBeginCommitDateObj()
	row.LogBasedLSN = record.CurrentLSN
	row.LoggedOperation = "Inserted at  " + record.GetBeginCommitDate() +
		fmt.Sprintf(" commited at %s", record.GetEndCommitDate())
}

func (row *Row) MarkModified(record *LDF.Record, tableSchema []Column, pageFlushed bool,
	carved bool) {
	row.Logged = true
	row.LogDate = record.GetBeginCommitDateObj()
	row.LogBasedLSN = record.CurrentLSN

	if !pageFlushed {
		row.LoggedOperation += " Pending flushing, Modified at " +
			record.GetBeginCommitDate() + fmt.Sprintf(" commited at %s", record.GetEndCommitDate())
	} else {
		row.LoggedOperation += " Flushed, Modified at " +
			record.GetBeginCommitDate() + fmt.Sprintf(" commited at %s", record.GetEndCommitDate())
	}

	logBasedLinkedRow := new(Row)
	logBasedLinkedRow.ColMap = make(ColMap)

	logBasedLinkedRow.LogDate = record.GetBeginCommitDateObj()
	logBasedLinkedRow.Logged = true

	for _, c := range tableSchema {
		if record.Lop_Modify != nil && c.OffsetMap[record.Lop_Modify.PartitionID] >= int16(record.Lop_Modify.OffsetInRow) {
			var modifiedContent bytes.Buffer
			modifiedContent.Grow(int(c.Size))

			originalColData := row.ColMap[c.Name]

			//new data from startoffset -> startoffset + modifysize
			startOffset := int16(record.Lop_Modify.OffsetInRow) - c.OffsetMap[record.Lop_Modify.PartitionID]
			//empty

			if startOffset >= 0 {
				modifiedContent.Write(originalColData.Content[:startOffset]) //unchanged content
				if !pageFlushed {
					modifiedContent.Write(record.Lop_Modify.RowLogContents[1]) //new content since it is not flushed yet
				} else {
					modifiedContent.Write(record.Lop_Modify.RowLogContents[0]) //old content since it is flushed already
				}

				if startOffset+int16(record.Lop_Modify.ModifySize) < int16(len(originalColData.Content)) {
					modifiedContent.Write(originalColData.Content[startOffset+int16(record.Lop_Modify.ModifySize):]) //remaining unchaged content
				}
				newColData := ColData{Content: modifiedContent.Bytes()}
				logBasedLinkedRow.ColMap[c.Name] = newColData
				logBasedLinkedRow.RowId = record.Lop_Modify.RowId

				//link to the old value
				originalColData.LoggedColData = &newColData
				row.ColMap[c.Name] = originalColData

			}

			break
		}
	}

	row.LogBasedLinkedRow = logBasedLinkedRow

}

func (c Column) Print(data []byte) {

	fmt.Printf("%s ", c.ToString(data))

}

func (computed Computed) Print() {
	fmt.Printf("%s", computed.Definition)
}

func (c Column) parseDecimal(data []byte) string {
	return utils.DecimalToStr(data, c.Precision, c.Scale)

}

func (c Column) parseReal(data []byte) string {
	return utils.RealToStr(data, c.Precision, c.Scale)

}

func (c Column) IsStatic() bool {

	if c.Type == "varchar" || c.Type == "nvarchar" ||
		c.Type == "varbinary" || c.Type == "xml" || c.Type == "text" ||
		c.Type == "ntext" || c.Type == "image" || c.Type == "hierarchyid" ||
		c.Type == "sql_variant" || c.Type == "sysname" {
		return false
	} else {
		return true
	}

}

func (c Column) ToString(data []byte) string {
	if len(data) == 0 {
		//mslogger.Mslogger.Warning(fmt.Sprintf("Empty data col %s", c.Name))
		return "NULL"
	}
	//always defines number of bytes n never defines number of characters stored
	//<2019 sql server versions save in cp codepages
	switch c.Type {
	case "varchar", "text", "char":
		return utils.Decode(data, c.Charmap, c.CodePage)

	case "nvarchar", "ntext", "nchar": //n = number of byte pairs (10=10x2 20bytes in Latin1_Gen.... SC_UTF8)
		return utils.DecodeUTF16(data)
	case "xml":
		return utils.DecodeUTF16(data)
	case "datetime2":
		return utils.DateTime2Tostr(data)
	case "datetime":
		return utils.DateTimeTostr(data)
	case "int":
		return fmt.Sprintf("%d", utils.ToInt32(data))
	case "smallint":
		return fmt.Sprintf("%d", utils.ToInt16(data))
	case "tinyint":
		return fmt.Sprintf("%d", utils.ToInt8(data))
	case "bigint":
		return fmt.Sprintf("%d", utils.ToInt64(data))
	case "varbinary":
		return fmt.Sprintf("0x%x", data)
	case "decimal", "numeric": //synonyms
		return c.parseDecimal(data)
	case "sql_variant":
		sqlvariant := new(utils.SqlVariant)
		sqlvariant.Parse(data)
		if len(sqlvariant.Value) == 0 {
			return ""
		}
		return sqlvariant.GetData()
	case "image":
		return fmt.Sprintf("0x%x", data) //b64.StdEncoding.EncodeToString(data)
	case "bit":
		return utils.BitToString(data, 1) // less than 8 cols one byte required > 2 two bytes
	case "uniqueidentifier":
		return fmt.Sprintf("%x-%x-%x-%x-%x", utils.Reverse(data[0:4]), utils.Reverse(data[4:6]),
			utils.Reverse(data[6:8]), data[8:10], data[10:16])
	case "money":
		return utils.MoneyToStr(data)
	case "date":
		return utils.CheckLenBefore(data, utils.DateToStr)
	case "float":
		return utils.CheckLenBefore(data, utils.FloatToStr)
	case "real":
		return c.parseReal(data)
	case "smalldatetime":
		return utils.ParseSmallDateTime(data)
	case "hierarchyid":
		return fmt.Sprintf("%x", data)
	case "time":
		return c.ParseTime(data)

	default:
		mslogger.Mslogger.Warning(fmt.Sprintf("col %s type %s not yet implemented", c.Name, c.Type))
		return fmt.Sprintf("unhandled type %s", c.Type)
	}
}

func (c Column) Parse(data []byte) interface{} {
	switch c.Type {
	case "int":
		return utils.ToInt32(data)
	case "smallint":
		return utils.ToInt16(data)
	case "tinyint":
		return utils.ToInt8(data)
	default:
		return nil
	}
}

func (c Column) ParseTime(data []byte) string {
	return utils.ParseTime(data, int(c.Precision))
}

func (c *Column) AddContent(datarow data.DataRow,
	lobPages page.PagesPerId[uint32], textLOBPages page.PagesPerId[uint32],
	partitionId uint64) ([]byte, error) {

	if datarow.SystemTable != nil {
		return utils.FindValueInStruct(c.Name, datarow.SystemTable), nil
	} else {

		if !c.IsStatic() && datarow.HasBlobInfo(c.VarLenOrder) ||
			!c.IsStatic() && datarow.HasTextBlobInfo(c.VarLenOrder) {
			rowIds, textTimestamp := datarow.GetBloBInfo(c.VarLenOrder)
			if !lobPages.IsEmpty() && len(rowIds) != 0 { //only when there are lobpages proceed
				var content []byte
				for _, rowId := range rowIds {
					lobPage, err := lobPages.GetFirstPage(rowId.PageId)
					if err != nil {
						logger.Mslogger.Error(err.Error())
						continue
					}

					content = append(content,
						lobPage.GetLobData(lobPages, textLOBPages,
							uint(rowId.SlotNumber), uint(textTimestamp))...)
				}
				return content, nil
			} else {
				return nil, fmt.Errorf("lob data not found for col %s", c.Name)
			}
		} else {
			offset := c.OffsetMap[partitionId]
			//static col alternative offset calculation
			if offset == 0 && c.IsStatic() {
				offset = c.OffsetMap[0]
			}
			return datarow.ProcessData(c.Id, c.Size, offset, c.IsStatic(),
				c.VarLenOrder)

		}
	}

}
