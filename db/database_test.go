package db

import (
	"MSSQLParser/db/tables"
	"MSSQLParser/utils"
	"math"
	"os"
	"path/filepath"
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
