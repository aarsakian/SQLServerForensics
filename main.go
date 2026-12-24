//page size 8KB
//extend = 8 contiguous pages (64KB)
//data row offsets at the end of the page sequentially in reverse byte
//offset from the beginning of the page

/*GAM and SGAM pages. The first GAM page is always the third page in
the data file (page number 2). The first SGAM page is always the fourth page in the data file (page number 3).
The next GAM and SGAM pages appear every 511,230 pages in the data files, which allows SQL Server to navigate
through them quickly when needed.
GAM SGAM
1    0 Free
0    0 No Free extend
0    1 Mixed with free pages
*/
/*Every PFS page tracks 8,088 pages, or about 64 MB of data space. It is always the second page (page 1) in
the file and every 8,088 pages thereafter. Every pffstatus byte tracks info about a page
Index allocation map (IAM) pages keep track of the extents used by a heap or index.

*/

package main

import (
	_ "net/http/pprof"

	pb "MSSQLParser/comms"
	"MSSQLParser/correlation"
	msegrpc "MSSQLParser/grpc-server"
	mslogger "MSSQLParser/logger"
	"MSSQLParser/manager"
	"MSSQLParser/servicer"
	"MSSQLParser/utils"
	"io/fs"
	"log"
	"net"
	"net/http"
	"os"
	"strconv"

	"flag"
	"fmt"
	"math"
	"path"
	"path/filepath"
	"strings"
	"time"

	"github.com/aarsakian/FileSystemForensics/disk"
	FSExporter "github.com/aarsakian/FileSystemForensics/exporter"
	"github.com/aarsakian/FileSystemForensics/filtermanager"
	"github.com/aarsakian/FileSystemForensics/filters"
	"github.com/aarsakian/FileSystemForensics/signatures"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"

	mssqlparser_comms "MSSQLParser/comms"

	FSLogger "github.com/aarsakian/FileSystemForensics/logger"
	mtfLogger "github.com/aarsakian/MTF_Reader/logger"
	mtf "github.com/aarsakian/MTF_Reader/mtf"
	VHDXLogger "github.com/aarsakian/VHD_Reader/logger"
	VMDKLogger "github.com/aarsakian/VMDK_Reader/logger"
)

func validateLDFFlags(dbfile string, ldbfile string, evidencefile string, physicalDrive int, sourcedir string,
	showLDF bool, showTableLDF bool, showPageLDF bool, filterlop string, walkLSN string, walkpageLSN string, sortByLSN string) error {
	ldfFlagsSet := showLDF || showTableLDF || showPageLDF || filterlop != "" || walkLSN != "" || walkpageLSN != "" || sortByLSN != ""
	if !ldfFlagsSet {
		return nil
	}

	ldfSourceAvailable := evidencefile != "" || physicalDrive != -1 || sourcedir != "" ||
		(dbfile != "" && ldbfile != "")
	if !ldfSourceAvailable {
		return fmt.Errorf("LDF-related flags require -db and -ldb, or an evidence, physical drive, or source directory input")
	}

	return nil
}

func validateRowPageInfo(rowPageInfo bool, showTableContent bool, exportPath string) error {
	if rowPageInfo && exportPath == "" && !showTableContent {
		return fmt.Errorf("rowpageinfo requires -showcontent or an export path")
	}
	return nil
}

func validateRowLogInfo(rowLogInfo bool, showTableContent bool, exportPath string) error {
	if rowLogInfo && exportPath == "" && !showTableContent {
		return fmt.Errorf("rowloginfo requires -showcontent or an export path")
	}
	return nil
}

func validateRowLinkedLogInfo(rowLinkedLogInfo bool, showTableContent bool, exportPath string) error {
	if rowLinkedLogInfo && exportPath == "" && !showTableContent {
		return fmt.Errorf("rowlinkedoginfo requires -showcontent or an export path")
	}
	return nil
}

func validateLogRecordExport(exportLogRecords bool, exportPath string, ldbfile string,
	evidencefile string, physicalDrive int, sourcedir string) error {
	if !exportLogRecords {
		return nil
	}
	if exportPath == "" {
		return fmt.Errorf("exportlogrecords requires -export")
	}
	if ldbfile == "" && evidencefile == "" && physicalDrive == -1 && sourcedir == "" {
		return fmt.Errorf("exportlogrecords requires -ldb, an evidence, physical drive, or source directory input")
	}
	return nil
}

func validateTimelineExport(exportTimeline bool, exportPath string) error {
	if !exportTimeline {
		return nil
	}
	if exportPath == "" {
		return fmt.Errorf("exporttimeline requires -export")
	}
	return nil
}

func validateTableProcessingFlags(processTables bool, requiredFlags ...string) error {
	if processTables || len(requiredFlags) == 0 {
		return nil
	}
	return fmt.Errorf("%s requires -processtables", requiredFlags[0])
}

func normalizeLogFlagArgs(args []string) []string {
	normalized := make([]string, 0, len(args))
	for index, arg := range args {
		if arg == "-log" && (index+1 == len(args) || strings.HasPrefix(args[index+1], "-")) {
			normalized = append(normalized, "-log", "info")
			continue
		}
		normalized = append(normalized, arg)
	}
	return normalized
}

func main() {

	dbfile := flag.String("db", "", "absolute path to the MDF file")
	baseMDF := flag.String("base", "", "absolute path to the base MDF file for comparison")
	compare := flag.Bool("compare", false, "compare processed MDF files with the base MDF")
	ldbfile := flag.String("ldb", "", "absolute path to the LDF file")
	mtffile := flag.String("mtf", "", "path to bak file (TAPE format)")

	sourcedir := flag.String("srcdir", "", "process all mdf and ldf files found in source directory")
	physicalDrive := flag.Int("physicaldrive", -1,
		"select the physical disk number to look for MDF file (requires admin rights!)")
	evidencefile := flag.String("evidence", "", "path to image file (EWF/VHDX/Raw formats are supported)")
	partitionNum := flag.Int("partition", -1,
		"select the partition number to look for MDF files  (requires admin rights!)")
	location := flag.String("location", "MDF", "the path to export MDF/LDF files")
	carve := flag.Bool("carve", false, "Carve data recordsf")

	selectedPages := flag.String("pages", "", "select pages to parse (comma-separated page IDs and inclusive ranges, e.g. 1,3-5; other pages will be ignored)")
	fromPage := flag.Int("from", 0, "select page id to start parsing")
	toPage := flag.Int("to", -1, "select page id to end parsing")
	pageType := flag.String("pagetype", "", "filter by page type IAM, GAM, SGAM, PFS, DATA")

	systemPages := flag.String("systempages", "", "filter pages used by system tables  (sysschobjs, sysrowsets, syscolpars)")

	showHeader := flag.Bool("showheader", false, "show page header")
	showPages := flag.String("showpages", "", "select pages to show info (comma-separated page IDs and inclusive ranges, e.g. 1,3-5)")
	showPageLDF := flag.Bool("showpageldf", false, "show LDF records for selected pages")
	showPageStats := flag.Bool("showpagestats", false,
		"show page statistics sgam, gam, pfs iam for pages")

	filenames := flag.String("filenames", "", "select mdf files to filter use comma for each file (to be used with evidence)")

	tablenames := flag.String("tables", "", "select the tables to process (use comma for each table name)")
	tablepages := flag.String("tablepages", "", "filter rows by pages (use comma)")
	processTables := flag.Bool("processtables", false, "process tables")

	showDBInfo := flag.Bool("showdbinfo", false, "show database information parsed from fileheader (0 page)")
	showTableContent := flag.Bool("showcontent", false, "show table contents")
	showTableIndex := flag.Bool("showtableindex", false, "show table index contents")
	showTableSchema := flag.Bool("showschema", false, "show table schema")
	showGamExtents := flag.Bool("showgam", false, "show GAM extents for each page")
	showSGamExtents := flag.Bool("showsgam", false, "show SGAM extents for each page")
	showDiffMapExtents := flag.Bool("showdiffmap", false, "show differential map for each page")
	showComparisons := flag.Bool("showcomparisons", false, "show page differences against the base MDF")
	showIAMExtents := flag.Bool("showiam", false, "show IAM extents for each page")
	showDataCols := flag.Bool("showdatacols", false, "show data cols for each data row")
	showSlots := flag.Bool("showslots", false, "show page slots")
	showPFS := flag.Bool("showpfs", false, "show pfs page allocation")
	showIndex := flag.Bool("showindex", false, "show index contents")
	showLDF := flag.Bool("showldf", false, "show vlf, log blocks and records of ldf files")
	showBCM := flag.Bool("showbcm", false, "show bulk difference map")
	showTimeline := flag.Bool("showtimeline", false, "show timeline of events")
	showTableLDF := flag.Bool("showtableldf", false, "show table log record info (must be used with table)")
	showTableAllocation := flag.String("showtableallocation", "",
		"show pages that the table has been allocated write 'simple', 'sorted' or 'links' to see the linked page structure")

	toTableRows := flag.Int("torow", -1, "show/export rows through this row number (default is all)")
	skippedTableRows := flag.Int("fromrow", 0, "show/export rows starting at this row number (default is all)")
	selectedTableRows := flag.String("rows", "", "use comma to select rows")

	userTableSystemInfo := flag.Bool("systeminfo", false, "get table info from system tables")

	exportPath := flag.String("export", "", "export tables to selected path")
	exportFormat := flag.String("format", "", "select format to export (csv|html|xlsx)")
	exportTimeline := flag.Bool("exporttimeline", false, "export timeline events as HTML")

	exportIndex := flag.Bool("exportindex", false, "export table indexes")
	exportSchema := flag.Bool("exportschema", false, "export table schema")
	exportLogRecords := flag.Bool("exportlogrecords", false, "export all LDF records as a standalone table")
	rowPageInfo := flag.Bool("rowpageinfo", false, "show page and slot information with -showcontent and include it in exports")
	rowLogInfo := flag.Bool("rowloginfo", false, "show log-correlation information with -showcontent and include it in exports")
	rowLinkedLogInfo := flag.Bool("rowlinkedloginfo", false, "show linked log-correlation information with -showcontent and include it in exports")
	exportBlob := flag.Bool("exportblob", false,
		"export blobs (will be exported to a folder blobs under the database name, file extension is blob)")

	loglevel := flag.String("log", "", "log activity at this minimum level (info|warning|error)")
	bakactive := flag.Bool("bak", false, "parse bak files found in images")
	tabletype := flag.String("tabletype", "", "filter tables by type e.g. 'User Table' for user tables 'View' for views")

	stopService := flag.Bool("stopservice", false, "stop MSSQL service (requires admin rights!)")
	//	low := flag.Bool("low", false, "copy MDF file using low level access. Use location flag to set destination.")
	filterlop := flag.String("filterlop", "", "filter log records per lop type values are insert|begin|commit|begin_ckpt|end_ckpt|any")
	colnames := flag.String("colnames", "", "the columns to display use comma for each column name")
	raw := flag.Bool("showraw", false, "show row data for each column in a table")
	rpc := flag.Uint("rpc", 0, "use grpc to communicate select port from 1024 and upwards")
	walkLSN := flag.String("walklsn", "", `follow log records lsn (allowed values
			 are any|backward|forward)`)
	walkpageLSN := flag.String("walkpagelsn", "", `follow log records associated with page
					(allowed values are any|backward|forward`)
	sortByLSN := flag.String("sortbylsn", "", "sort pages  all|allocunit (sort all pages or sort per allocation unit basis)")

	profile := flag.Bool("profile", false, "profile memory usage")

	verifySignatures := flag.Bool("verifysignatures", false, "verify bak (TAPE) file signatures")
	password := flag.String("password", "", "password for Bitlocker volumes")
	recoverykey := flag.String("recoverykey", "", "recovery key for Bitlocker volumes")

	os.Args = normalizeLogFlagArgs(os.Args)
	flag.Parse()

	timelineOnlyExport := *exportTimeline && *exportFormat == "" &&
		!*exportIndex && !*exportSchema && !*exportBlob && !*exportLogRecords &&
		!*rowPageInfo && !*rowLogInfo

	var tableProcessingFlags []string
	if *tablenames != "" {
		tableProcessingFlags = append(tableProcessingFlags, "-tables")
	}
	if *tablepages != "" {
		tableProcessingFlags = append(tableProcessingFlags, "-tablepages")
	}
	if *showTableContent {
		tableProcessingFlags = append(tableProcessingFlags, "-showcontent")
	}
	if *showTableIndex {
		tableProcessingFlags = append(tableProcessingFlags, "-showtableindex")
	}
	if *showTableSchema {
		tableProcessingFlags = append(tableProcessingFlags, "-showschema")
	}
	if *showTableLDF {
		tableProcessingFlags = append(tableProcessingFlags, "-showtableldf")
	}
	if *showTableAllocation != "" {
		tableProcessingFlags = append(tableProcessingFlags, "-showtableallocation")
	}
	if *selectedTableRows != "" {
		tableProcessingFlags = append(tableProcessingFlags, "-rows")
	}
	if *toTableRows != -1 {
		tableProcessingFlags = append(tableProcessingFlags, "-torow")
	}
	if *skippedTableRows != 0 {
		tableProcessingFlags = append(tableProcessingFlags, "-fromrow")
	}
	if *tabletype != "" {
		tableProcessingFlags = append(tableProcessingFlags, "-tabletype")
	}
	if *exportPath != "" && !*exportLogRecords && !timelineOnlyExport {
		tableProcessingFlags = append(tableProcessingFlags, "-export")
	}
	if *exportIndex {
		tableProcessingFlags = append(tableProcessingFlags, "-exportindex")
	}
	if *exportSchema {
		tableProcessingFlags = append(tableProcessingFlags, "-exportschema")
	}
	if *exportBlob {
		tableProcessingFlags = append(tableProcessingFlags, "-exportblob")
	}
	if *exportTimeline {
		tableProcessingFlags = append(tableProcessingFlags, "-exporttimeline")
	}
	if *rowPageInfo {
		tableProcessingFlags = append(tableProcessingFlags, "-rowpageinfo")
	}
	if *rowLogInfo {
		tableProcessingFlags = append(tableProcessingFlags, "-rowloginfo")
	}

	if *rowLinkedLogInfo {
		tableProcessingFlags = append(tableProcessingFlags, "-rowlinkedloginfo")
	}
	if *raw {
		tableProcessingFlags = append(tableProcessingFlags, "-showraw")
	}
	if *colnames != "" {
		tableProcessingFlags = append(tableProcessingFlags, "-colnames")
	}

	if *showTimeline {
		tableProcessingFlags = append(tableProcessingFlags, "-showtimeline")
	}

	if err := validateTableProcessingFlags(*processTables, tableProcessingFlags...); err != nil {
		log.Fatal(err)
	}

	selectedPageIDs, err := utils.ParseIntRanges(*selectedPages)
	if err != nil {
		log.Fatalf("invalid -pages value: %v", err)
	}
	showPageIDs, err := utils.ParseUint32Ranges(*showPages)
	if err != nil {
		log.Fatalf("invalid -showpages value: %v", err)
	}

	if *loglevel != "" && !mslogger.ValidLevel(*loglevel) {
		log.Fatalf("invalid log level %s allowed values are info|warning|error", *loglevel)
	}

	if *filterlop != "" && *filterlop != "any" && *filterlop != "insert" && *filterlop != "begin" && *filterlop != "commit" && *filterlop != "begin_ckpt" && *filterlop != "end_ckpt" {
		log.Fatalf("invalid lop type filter %s allowed values are insert|begin|commit|begin_ckpt|end_ckpt|any", *filterlop)
	}

	if *walkLSN != "" && *walkLSN != "any" && *walkLSN != "backward" && *walkLSN != "forward" {
		log.Fatalf("invalid walk lsn value %s allowed values are any|backward|forward", *walkLSN)
	}

	if *walkpageLSN != "" && *walkpageLSN != "any" && *walkpageLSN != "backward" && *walkpageLSN != "forward" {
		log.Fatalf("invalid walk page lsn value %s allowed values are any|backward|forward", *walkpageLSN)
	}

	if *sortByLSN != "" && *sortByLSN != "all" && *sortByLSN != "allocunit" {
		log.Fatalf("invalid sort by lsn value %s allowed values are all|allocunit", *sortByLSN)
	}

	if *exportPath != "" && !timelineOnlyExport && *exportFormat != "csv" &&
		*exportFormat != "html" && *exportFormat != "xlsx" && !*exportBlob {
		log.Fatalf("invalid export format %s currently only csv, html, and xlsx are supported", *exportFormat)
	}

	if *exportPath != "" && !timelineOnlyExport && *exportFormat != "csv" && *exportFormat != "html" && *exportFormat != "xlsx" && !*exportBlob {
		log.Fatalf("export path is set but invalid export format %s currently only csv, html, and xlsx are supported", *exportFormat)
	}

	if *exportIndex && *exportPath == "" {
		log.Fatalf("exportindex flag requires export path to be set")
	}

	if *exportSchema && *exportPath == "" {
		log.Fatalf("exportschema flag requires export path to be set")
	}

	if err := validateRowPageInfo(*rowPageInfo, *showTableContent, *exportPath); err != nil {
		log.Fatal(err)
	}

	if err := validateRowLogInfo(*rowLogInfo, *showTableContent, *exportPath); err != nil {
		log.Fatal(err)
	}

	if err := validateRowLinkedLogInfo(*rowLinkedLogInfo, *showTableContent, *exportPath); err != nil {
		log.Fatal(err)
	}

	if err := validateLogRecordExport(*exportLogRecords, *exportPath, *ldbfile,
		*evidencefile, *physicalDrive, *sourcedir); err != nil {
		log.Fatal(err)
	}

	if err := validateTimelineExport(*exportTimeline, *exportPath); err != nil {
		log.Fatal(err)
	}

	if *showPageLDF && *showPages == "" {
		log.Fatalf("showpageldf flag requires showpages to be set")
	}

	if *walkLSN != "" && *filterlop == "" {
		log.Fatalf("walk lsn flag requires filterlop to be set")
	}

	if *walkpageLSN != "" && *filterlop == "" {
		log.Fatalf("walk page lsn flag requires filterlop to be set")
	}

	if *showTableAllocation != "" && *tablenames == "" {
		log.Fatalf("showtableallocation flag requires tables to be set")
	} else if *showTableAllocation != "" && *showTableAllocation != "simple" && *showTableAllocation != "sorted" && *showTableAllocation != "links" {
		log.Fatalf("invalid show table allocation value %s allowed values are simple|sorted|links", *showTableAllocation)
	}

	if err := validateLDFFlags(*dbfile, *ldbfile, *evidencefile, *physicalDrive, *sourcedir,
		*showLDF, *showTableLDF, *showPageLDF, *filterlop, *walkLSN, *walkpageLSN, *sortByLSN); err != nil {
		log.Fatal(err)
	}

	if *exportBlob && *exportPath == "" {
		log.Fatalf("exportblob flag requires export path to be set")
	}

	// Additional flag combination validations

	// Only one data source method should be used
	dataSourceCount := 0
	if *dbfile != "" {
		dataSourceCount++
	}
	if *evidencefile != "" {
		dataSourceCount++
	}
	if *physicalDrive != -1 {
		dataSourceCount++
	}

	if *sourcedir != "" {
		dataSourceCount++
	}
	if dataSourceCount > 1 {
		log.Fatalf("only one data source can be specified: use either -db, -evidence, -physicaldrive, or -sourcedir")
	}
	if *compare && *baseMDF == "" {
		log.Fatalf("compare flag requires a base MDF file specified with -base")
	}
	if *baseMDF != "" && !*compare {
		log.Fatalf("base MDF requires comparison to be enabled with -compare")
	}
	if *showComparisons && !*compare {
		log.Fatalf("showcomparisons flag requires comparison to be enabled with -compare")
	}

	// Export path requires format to be specified
	if *exportPath != "" && *exportFormat == "" && !timelineOnlyExport {
		log.Fatalf("export path is set but -format flag is not specified (valid formats: csv|html|xlsx)")
	}

	// filterlop only makes sense with LDF processing
	if *filterlop != "" && !*showLDF && !*showPageLDF && *walkLSN == "" && *walkpageLSN == "" {
		log.Fatalf("filterlop flag is set but none of -showldf, -showpageldf, -walklsn, or -walkpagelsn are enabled")
	}

	// User table info requires DB input
	if *userTableSystemInfo && *dbfile == "" && *evidencefile == "" && *physicalDrive == -1 {
		log.Fatalf("usertable flag requires a database file to be specified (-db, -evidence, -physicaldrive)")
	}

	now := time.Now()

	logfilename := "logs" + now.Format("2006-01-02T15_04_05") + ".txt"
	mslogger.InitializeLogger(*loglevel, logfilename)
	dependencyLogging := *loglevel != ""
	FSLogger.InitializeLogger(dependencyLogging, logfilename)
	VMDKLogger.InitializeLogger(dependencyLogging, logfilename)
	mtfLogger.InitializeLogger(dependencyLogging, logfilename)
	VHDXLogger.InitializeLogger(dependencyLogging, logfilename)

	var extensions []string
	var sgm signatures.SignatureManager

	var mdffiles, ldffiles, bakfiles, bakPayloads []string

	var mdffile, basepath string

	if *stopService {
		servicer.StopService()
		defer servicer.StartService()
	}

	if *profile {

		go func() {
			log.Println("pprof listening on :6060")
			log.Println(http.ListenAndServe("localhost:6060", nil))
		}()
	}

	if *rpc > 1024 && *rpc < 65535 {
		lis, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", *rpc))
		if err != nil {
			log.Fatalf("failed to listen %v", err)
		}

		s := grpc.NewServer()
		pb.RegisterFileProcessorServiceServer(s, &msegrpc.Server{
			ActiveStreams: make(map[string]grpc.BidiStreamingServer[mssqlparser_comms.Message,
				mssqlparser_comms.Message])})

		reflection.Register(s)
		msg := fmt.Sprintf("Listening server at %v", lis.Addr())
		fmt.Printf("%s\n", msg)
		mslogger.Mslogger.Info(msg)

		if err := s.Serve(lis); err != nil {
			log.Fatalf("failed to server: %v", err)
		}

	}

	exp := FSExporter.Exporter{Location: *location, Hash: "SHA1", Strategy: "Id",
		RecreatePath: true}

	flm := filtermanager.FilterManager{}

	/*if len(fileNamesToExport) != 0 {
		flm.Register(filters.FoldersFilter{Include: false})
		flm.Register(filters.NameFilter{Filenames: fileNamesToExport})
	}*/

	if *filenames == "" {
		if *ldbfile != "" || *evidencefile != "" || *physicalDrive != -1 {

			extensions = []string{"MDF", "LDF"}

		} else {
			extensions = []string{"MDF"}
		}

		if *bakactive {
			extensions = append(extensions, "BAK")
		}
		flm.Register(filters.ExtensionsFilter{Extensions: extensions})

	}

	if mdffile != "" && *ldbfile != "" {
		flm.Register(filters.PrefixesSuffixesFilter{Prefixes: []string{strings.Split(mdffile, ".")[0], strings.Split(mdffile, ".")[0]},
			Suffixes: []string{"ldf", "mdf"}})

	}

	if *filenames != "" {
		flm.Register(filters.NameFilter{Filenames: strings.Split(*filenames, ",")})
	}

	if *dbfile != "" {
		basepath, mdffile = utils.SplitPath(*dbfile)

		if mdffile != "" && *ldbfile != "" {

			flm.Register(filters.NameFilter{Filenames: []string{mdffile}})
		}

		if len(basepath) > 0 {
			flm.Register(filters.PathFilter{NamePath: basepath})
		}

	}

	if *verifySignatures {
		sigs := signatures.ReadSignatures([]string{"BAK"})
		sgm = signatures.SignatureManager{}
		sgm.BuildSignatureTree(sigs)

	}

	if *evidencefile != "" || *physicalDrive != -1 {
		physicalDisk := new(disk.Disk)
		physicalDisk.Initialize(*evidencefile, *physicalDrive)

		recordsPerPartition, err := physicalDisk.Process(*partitionNum, []int{}, 0,
			math.MaxUint32, *password, *recoverykey)

		defer physicalDisk.Close()

		if err != nil && err.Error() != "NTFS volume discovered instead of MBR" {
			log.Fatal(err)
		}
		for partitionId, records := range recordsPerPartition {
			if len(records) == 0 {
				continue
			}
			if *verifySignatures {
				flm.Register(filters.SignatureFilter{Sgm: sgm, Disk: *physicalDisk,
					PartitionId: partitionId, Level: "strict"})
			}
			records = flm.ApplyFilters(records)

			//	records = records.FilterOutDeleted()

			exp.ExportRecords(records, *physicalDisk, partitionId)

			for _, record := range records {

				fullpath := filepath.Join(exp.Location, record.GetPath(partitionId),
					fmt.Sprintf("[%d]%s",
						record.GetID(), record.GetFname()))
				extension := path.Ext(fullpath)
				switch strings.ToLower(extension) {
				case ".mdf":
					mdffiles = append(mdffiles, fullpath)
				case ".ldf":
					ldffiles = append(ldffiles, fullpath)
				case ".bak":
					bakfiles = append(bakfiles, fullpath)
				}

			}

		}

	} else if *dbfile != "" {
		mdffiles = append(mdffiles, *dbfile)
		if *ldbfile != "" {
			ldffiles = append(ldffiles, *ldbfile)
		}
	} else if *ldbfile != "" {
		ldffiles = append(ldffiles, *ldbfile)
	}

	if *mtffile != "" {
		bakfiles = append(bakfiles, *mtffile)
	}
	if *bakactive || *mtffile != "" {

		for _, bakfile := range bakfiles {
			mtf_s := mtf.MTF{Fname: bakfile}
			mtf_s.Process()
			mtf_s.Export(*location)
			bakPayloads = append(bakPayloads, filepath.Join(*location, mtf_s.GetExportFileName()))
		}

	}

	if *sourcedir != "" {
		err := filepath.WalkDir(*sourcedir, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}

			if !d.IsDir() {
				if strings.ToLower(filepath.Ext(path)) == ".mdf" {
					mdffiles = append(mdffiles, path)
				} else if strings.ToLower(filepath.Ext(path)) == ".ldf" {
					ldffiles = append(ldffiles, path)
				}

			}

			return nil
		})
		if err != nil {
			panic(err)
		}
	}

	if *exportLogRecords && len(ldffiles) == 0 {
		log.Fatal("exportlogrecords was requested but no LDF files were found")
	}

	if *baseMDF != "" {
		basePath, err := filepath.Abs(*baseMDF)
		if err != nil {
			log.Fatalf("cannot resolve base MDF path %s: %v", *baseMDF, err)
		}
		*baseMDF = basePath
		filteredMDFs := mdffiles[:0]
		for _, filename := range mdffiles {
			resolvedFilename, err := filepath.Abs(filename)
			if err != nil || !strings.EqualFold(resolvedFilename, basePath) {
				filteredMDFs = append(filteredMDFs, filename)
			}
		}
		mdffiles = filteredMDFs
	}

	var selectedTableRowsInt []int
	for _, val := range strings.Split(*selectedTableRows, ",") {
		val, e := strconv.ParseInt(val, 10, 0)
		if e != nil {
			continue
		}

		selectedTableRowsInt = append(selectedTableRowsInt, int(val))
	}

	pm := manager.ProcessManager{CorrelationEngine: make(map[string]correlation.CorrelationEngine)}

	//essential if we want reporting & exporting functionality
	pm.Initialize(*showDBInfo, *showGamExtents, *showSGamExtents, *showIAMExtents,
		*showDataCols, *showPFS, *showBCM, *showDiffMapExtents, *showComparisons, *showHeader, *showSlots, *showTableSchema,
		*showTableContent, *showTableAllocation,
		*showTableIndex, *showPageStats, *showIndex, *toTableRows,
		*showTimeline,
		*skippedTableRows, selectedTableRowsInt,
		*carve, *showTableLDF,
		*showLDF, *tabletype, *raw, strings.Split(*colnames, ","),
		*exportFormat, *exportBlob, *exportPath, *exportIndex,
		*exportSchema, *rowPageInfo, *rowLogInfo,
		*sortByLSN, *walkpageLSN, *walkLSN, *rowLinkedLogInfo, *showPageLDF)
	pm.Exporter.IncludeLogRecords = *exportLogRecords

	pm.TableConfiguration = manager.TableProcessorConfiguration{
		SelectedTables:  strings.Split(*tablenames, ","),
		SelectedType:    *tabletype,
		SelectedPages:   utils.StringsToIntArray(*tablepages),
		SelectedColumns: strings.Split(*colnames, ","),
	}

	processedPages := 0
	if *baseMDF != "" {
		basePages, err := pm.ProcessBaseMDF(*baseMDF,
			selectedPageIDs, *fromPage, *toPage, *carve)
		if err != nil {
			log.Fatalf("failed to process base MDF %s: %v", *baseMDF, err)
		}
		fmt.Printf("Processed %d base MDF pages from %s\n", basePages, *baseMDF)
	}
	if len(bakPayloads) > 0 {
		processedPages = pm.ProcessBAKFiles(bakPayloads)
	} else {
		processedPages = pm.ProcessDBFiles(mdffiles, ldffiles,
			selectedPageIDs,
			*fromPage, *toPage, *carve)
	}

	if *compare {
		for databaseName := range pm.Databases {
			pm.CompareWithBase(databaseName)
		}

	}

	fmt.Printf("Processed %d pages %d MB in %0.2f secs \n",
		processedPages, processedPages*8192/1000/1024, time.Since(now).Seconds())

	pm.FilterDatabases(*pageType, *systemPages)

	if *processTables {

		totalTables, totalRows := pm.ProcessTables()

		fmt.Printf("Processed %d databases with %d tables and %d rows in %0.2f secs \n",
			len(pm.Databases), totalTables, totalRows, time.Since(now).Seconds())
		pm.Correlate()
		pm.BuildTimelines()

	}

	if *userTableSystemInfo {
		pm.ProcessTablesSystemInfo()
	}

	if !timelineOnlyExport {
		pm.ExportTables(selectedTableRowsInt)
	}
	if *exportTimeline {
		if err := pm.ExportTimelines(); err != nil {
			log.Fatal(err)
		}
	}
	if err := pm.ExportLogRecords(); err != nil {
		log.Fatal(err)
	}

	if err := pm.Show(showPageIDs, *filterlop); err != nil {
		log.Fatal(err)
	}

	fmt.Printf("Finished in %0.2f secs\n", time.Since(now).Seconds())
}
