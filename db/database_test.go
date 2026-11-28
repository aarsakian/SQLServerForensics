package db

import (
	"MSSQLParser/db/tables"
	"MSSQLParser/utils"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestProcessPagesIgnoresIncompleteLastPage(t *testing.T) {
	mdf, err := os.ReadFile(filepath.Join("..", "Dummy.mdf"))
	if err != nil {
		t.Fatal(err)
	}

	// five complete pages (before the boot page) followed by part of the sixth
	database := Database{Fname: filepath.Join(t.TempDir(), "truncated.mdf")}
	if err := os.WriteFile(database.Fname, mdf[:5*PAGELEN+100], 0600); err != nil {
		t.Fatal(err)
	}
	processedPages, err := database.ProcessMDF(nil, 0, math.MaxInt, false)
	if err != nil {
		t.Fatalf("truncated file: %v", err)
	}
	if processedPages == 0 || processedPages > 5 {
		t.Errorf("truncated file: %d pages processed, want 1 to 5", processedPages)
	}
}

func TestProcessTableIncludesSysschobjsTimestamps(t *testing.T) {
	created := [8]byte{0x00, 0x00, 0x00, 0x00, 0x24, 0x45, 0x00, 0x00}
	modified := [8]byte{0x00, 0x00, 0x00, 0x00, 0x25, 0x45, 0x00, 0x00}
	database := Database{
		tablesInfo: tables.TablesInfo{
			42: {Created: created, Modified: modified},
		},
	}

	table := database.ProcessTable(42, "example", "User Table", nil)
	if want := utils.DateTimeTostr(created[:]); table.CreationDate != want {
		t.Errorf("CreationDate = %q, want %q", table.CreationDate, want)
	}
	if want := utils.DateTimeTostr(modified[:]); table.ModifiedDate != want {
		t.Errorf("ModifiedDate = %q, want %q", table.ModifiedDate, want)
	}
}

func TestGetRecordsIncludesLoggedCellDataForSelectedColumns(t *testing.T) {
	table := Table{
		Schema: []tables.Column{
			{Name: "id", Type: "varbinary", Id: 1},
			{Name: "value", Type: "varbinary", Id: 2},
		},
		Rows: []*tables.Row{{
			ColMap: tables.ColMap{
				"id":    {Content: []byte{1}},
				"value": {Content: []byte{2}, LoggedColData: &tables.ColData{Content: []byte{3}}},
			},
		}},
	}
	records := make(chan utils.Record, 1)
	var wg sync.WaitGroup
	wg.Add(1)
	table.GetRecords(&wg, nil, []string{"value"}, records)
	wg.Wait()

	record := <-records
	if len(record.Vals) != 1 || record.Vals[0] != "0x02" {
		t.Fatalf("selected row values = %v, want [0x02]", record.Vals)
	}
	if len(record.LoggedCellData) != 1 ||
		!record.LoggedCellData[0].HasValue ||
		record.LoggedCellData[0].Value != "0x03" {
		t.Fatalf("selected cell log data = %+v, want one linked value 0x03", record.LoggedCellData)
	}
}
