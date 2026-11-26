package tables

import (
	"MSSQLParser/logger"
	"MSSQLParser/page"
	"MSSQLParser/utils"
	"fmt"
	"sync"
)

type Index struct {
	Id          uint32
	Name        string
	RootPageId  uint32
	FirstPageId uint32
	KeySize     uint32
	IsClustered bool
	Columns     []*Column
	Rows        []Row
}

func (index *Index) AddAllocatedPages(sysallocunit SysAllocUnits) {
	rootPageId := sysallocunit.GetRootPageId()
	if rootPageId == 0 || sysallocunit.GetDescription() != "IN_ROW_DATA" {
		return
	}

	index.FirstPageId = sysallocunit.GetFirstPageId()
	index.RootPageId = rootPageId

}

func (index Index) GetRecords(wg *sync.WaitGroup, selectedRows []int,
	colnames []string, records chan<- utils.Record) {
	defer wg.Done()

	for rowidx, row := range index.Rows {
		var record utils.Record
		var vals []string

		for _, rownum := range selectedRows {
			if rowidx+1 == rownum {
				goto processRow
			}
		}
		if len(selectedRows) != 0 {
			continue
		}

	processRow:
		for _, c := range index.Columns {
			colData := row.ColMap[c.Name]
			vals = append(vals, c.ToString(colData.Content))
		}
		record = utils.Record{Vals: vals, Carved: row.Carved, Logged: row.Logged,
			LoggedOperation: row.LoggedOperation}
		records <- record
	}
	close(records)
}

func (index *Index) Populate(indexPages page.PagesPerId[uint32]) []uint32 {
	var rows []Row
	var pagesQueue []uint32

	var pages *page.PagesPerIdNode
	pagesQueue = append(pagesQueue, index.RootPageId)

	var indexedDataPages []uint32
	for len(pagesQueue) != 0 && pagesQueue[0] != 0 {

		pageId := pagesQueue[0]

		pagesQueue = pagesQueue[1:] //pop
		pages = indexPages.Lookup[pageId]
		if pages == nil {
			break
		}

		for idx := range pages.Pages[0].IndexRows {

			cmap := ColMap{}

			startOffset := 0

			VarLenIndexColOrder := 0

			for _, c := range index.Columns {

				/*if startOffset > len(keyValue) || startOffset+int(c.Size) > len(keyValue) {
					msg := fmt.Sprintf("data length of non-leaf index is exhausted by %d at page Id %d",
						startOffset+int(c.Size)-len(keyValue), page.Header.PageId)
					mslogger.Mslogger.Warning(msg)
					break
				}*/
				if c.IsStatic() {
					if pages.Pages[0].IndexRows[idx].FixedLenCols != nil {
						cmap[c.Name] = ColData{Content: pages.Pages[0].IndexRows[idx].FixedLenCols[startOffset : startOffset+int(c.Size)]}
						startOffset += int(c.Size)
					}

				} else {
					if pages.Pages[0].IndexRows[idx].VarLenCols != nil {
						//not all var len cols are part of the index key, only those defined as index key columns are, so we need to check the
						// var len order of the column to know which varying length column in the index row corresponds
						// to the column in the table schema
						if VarLenIndexColOrder >= len(*pages.Pages[0].IndexRows[idx].VarLenCols) {
							logger.Mslogger.Warning(fmt.Sprintf("var len index column order %d exceeds the number of var len columns in the index row",
								VarLenIndexColOrder))
							break
						}
						cmap[c.Name] = ColData{Content: (*pages.Pages[0].IndexRows[idx].VarLenCols)[VarLenIndexColOrder].Content}
						VarLenIndexColOrder++
					}

				}

			}
			//remaining is indexnonleaf data
			if int(index.KeySize) < len(pages.Pages[0].IndexRows[idx].FixedLenCols) {
				indexNonLeaf := new(page.IndexNoNLeaf)
				rawdata := pages.Pages[0].IndexRows[idx].FixedLenCols[:]
				//unmarshal the index non leaf data from the remaining bytes of the fixed length columns
				utils.Unmarshal(rawdata[len(rawdata)-6:],
					indexNonLeaf)
				indexNonLeaf.KeyValue = make([]byte, index.KeySize)
				//omit the first byte of the fixed length columns as it is the status bits and not part of the index key value
				copy(indexNonLeaf.KeyValue, pages.Pages[0].IndexRows[idx].FixedLenCols[1:1+int(index.KeySize)])

				childPageId := indexNonLeaf.ChildPageID
				_, ischildPageIndexPage := indexPages.Lookup[childPageId]

				//top level index pages point to other index pages until the leaf level is reached, at which point the index rows point to data pages
				//large tables hold more than two levels top->intermediate->intermediata
				if pages.Pages[0].Header.Level > 1 || ischildPageIndexPage {
					pagesQueue = append(pagesQueue, childPageId)
				} else {
					indexedDataPages = append(indexedDataPages, childPageId)
				}
				pages.Pages[0].IndexRows[idx].NoNLeaf = indexNonLeaf
			}

			rows = append(rows, Row{ColMap: cmap, LSN: pages.Pages[0].Header.LSN})
		}

	}
	index.Rows = rows

	return indexedDataPages
	/*sort indexes
	slices.SortFunc(rows, func(first, second Row) int {
		var res int
		for cname, fcol := range first.ColMap {
			res = slices.CompareFunc(fcol.Content, second.ColMap[cname].Content,
				func(fbyte byte, sbyte byte) int {
					return cmp.Compare(fbyte, sbyte)
				})
			if res == 0 {
				continue
			}
			return res
		}
		return res

	})
	*/

}
