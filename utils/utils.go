package utils

import (
	"MSSQLParser/logger"
	mslogger "MSSQLParser/logger"
	"log"
	"math/big"
	"os"
	"path/filepath"
	"regexp"
	"time"

	"bytes"
	"embed"
	"encoding/binary"
	"encoding/csv"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"
	"unicode/utf16"

	"golang.org/x/text/encoding/charmap"
)

//go:embed collations.csv
var collationsFS embed.FS

var LeapYear = []int{0, 31, 60, 91, 121, 152, 182, 213, 244, 274, 305, 335, 366}

var Year = []int{0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334, 365}

type Record struct {
	Vals             []string
	LoggedCellData   []LoggedCellData
	Carved           bool
	Logged           bool
	LoggedOperation  string
	PageInfo         []string
	LinkedLogRecords []LinkedLogRecord
}

type LoggedCellData struct {
	Value    string
	HasValue bool
}

type LinkedLogRecord struct {
	Vals            []string
	LoggedOperation string
	LSN             LSN
}
type Records [][]string

type RowId struct {
	PageId     uint32
	FileId     uint16
	SlotNumber uint16
}

func (rowid RowId) IsEqual(other RowId) bool {
	return rowid.PageId == other.PageId && rowid.FileId == other.FileId &&
		rowid.SlotNumber == other.SlotNumber
}

type TransactionID struct {
	P1 uint16
	P2 uint32
}

type Auid struct {
	UniqueId uint16
	ObjectId uint32
	Zeros    uint32
}

type Blob struct {
	Name    string
	Content []byte
	Id      int
}

type PageSlot struct {
	PageId uint32
	FileId uint16
}

func LengthOf[T ~[]E, E any](value *T) int {
	if value == nil {
		return 0
	}
	return len(*value)
}

type Blobs []Blob

func (blob Blob) GetFilename() string {
	return fmt.Sprintf("%s_%d.blob", blob.Name, blob.Id)
}

func RemoveID(file1, file2 string) int {
	re := regexp.MustCompile(`\[\d+\]`)
	file1_NOID := re.ReplaceAllString(file1, "")
	file2_NOID := re.ReplaceAllString(file2, "")
	if file1_NOID < file2_NOID {
		return -1
	} else if file1_NOID == file2_NOID {
		return 0
	} else {
		return 1
	}

}

func (rowid RowId) ToStr() string {
	fileID := fillPrefixWithZeros(strconv.FormatUint(uint64(rowid.FileId), 10), 4)
	pageID := fillPrefixWithZeros(strconv.FormatUint(uint64(rowid.PageId), 10), 8)
	slotID := fillPrefixWithZeros(strconv.FormatUint(uint64(rowid.SlotNumber), 10), 4)
	return fmt.Sprintf("%v:%v:%v", fileID, pageID, slotID)
}

func (transactionID TransactionID) ToStr() string {
	p1 := fillPrefixWithZeros(strconv.FormatUint(uint64(transactionID.P1), 16), 4)
	p2 := fillPrefixWithZeros(strconv.FormatUint(uint64(transactionID.P2), 16), 8)
	return fmt.Sprintf("%v:%v", p1, p2)
}

// Datetime2: 8 bytes rtl reading first 5 time unit intervals since midnight,last 3 (left) how many days have passed since 0001/01/01
// 0x07 prefix time unit 100ns, 0x06 1 micro second intervals
func DateTime2Tostr(data []byte) string {

	return fmt.Sprintf("%s %s", DateToStr(data[len(data)-3:]), timeToStr(data[:len(data)-3]))

}

func timeToStr(data []byte) string {
	time64 := make([]byte, 8)
	copy(time64, data)
	timePart := ToUint64(time64)
	hours := int(float64((timePart / (100000000 * 60 * 60)) % 24))
	minutes := int(float64((timePart / (100000000 * 60)) % 60))
	seconds := int(float64((timePart / 100000000) % 60))
	_, nsecs := math.Modf(float64(timePart) / 100000000)
	return fmt.Sprintf("%d:%02d:%02d.%03d", hours, minutes, seconds, int(nsecs))

}

// 1 byte for precision 1 byte for scale
func NumericToStr(data []byte) string {
	return ""
}

func StringsToIntArray(stringwithcomma string) []int {

	strs := strings.Split(stringwithcomma, ",")
	var ints []int

	for idx := range strs {
		if strs[idx] == "" {
			continue
		}
		val, e := strconv.ParseInt(strs[idx], 10, 32)
		if e != nil {
			fmt.Println("ERROR", e)
		}
		ints = append(ints, int(val))
	}
	return ints
}

func StringsToUint32Array(stringwithcomma string) []uint32 {

	strs := strings.Split(stringwithcomma, ",")
	var ints []uint32
	for idx := range strs {
		if strs[idx] == "" {
			continue
		}
		val, e := strconv.ParseInt(strs[idx], 10, 32)
		if e != nil {
			fmt.Println("ERROR", e)
		}
		ints = append(ints, uint32(val))
	}
	return ints
}

func ParseIntRanges(value string) ([]int, error) {
	ranges, err := splitPageRanges(value)
	if err != nil {
		return nil, err
	}

	var pages []int
	for _, pageRange := range ranges {
		start, err := strconv.ParseInt(pageRange[0], 10, 32)
		if err != nil {
			return nil, fmt.Errorf("invalid page ID %q: %w", pageRange[0], err)
		}
		end, err := strconv.ParseInt(pageRange[1], 10, 32)
		if err != nil {
			return nil, fmt.Errorf("invalid page ID %q: %w", pageRange[1], err)
		}
		if start < 0 || end < start {
			return nil, fmt.Errorf("invalid page range %q-%q", pageRange[0], pageRange[1])
		}
		for page := start; ; page++ {
			pages = append(pages, int(page))
			if page == end {
				break
			}
		}
	}
	return pages, nil
}

func ParseUint32Ranges(value string) ([]uint32, error) {
	ranges, err := splitPageRanges(value)
	if err != nil {
		return nil, err
	}

	var pages []uint32
	for _, pageRange := range ranges {
		start, err := strconv.ParseUint(pageRange[0], 10, 32)
		if err != nil {
			return nil, fmt.Errorf("invalid page ID %q: %w", pageRange[0], err)
		}
		end, err := strconv.ParseUint(pageRange[1], 10, 32)
		if err != nil {
			return nil, fmt.Errorf("invalid page ID %q: %w", pageRange[1], err)
		}
		if end < start {
			return nil, fmt.Errorf("invalid page range %q-%q", pageRange[0], pageRange[1])
		}
		for page := start; ; page++ {
			pages = append(pages, uint32(page))
			if page == end {
				break
			}
		}
	}
	return pages, nil
}

func splitPageRanges(value string) ([][2]string, error) {
	var ranges [][2]string
	for _, page := range strings.Split(value, ",") {
		if page == "" {
			continue
		}
		start, end, hasRange := strings.Cut(page, "-")
		if !hasRange {
			end = start
		} else if strings.Contains(end, "-") || start == "" || end == "" {
			return nil, fmt.Errorf("invalid page range %q", page)
		}
		ranges = append(ranges, [2]string{start, end})
	}
	return ranges, nil
}

func LocateLDFfile(mdffile string) (string, error) {
	dir, fname := filepath.Split(mdffile)
	fname = strings.Split(fname, ".")[0]

	entries, e := os.ReadDir(dir)
	if e != nil {
		fmt.Printf("Error listing ldf folder%s", e)
	}
	re := regexp.MustCompile("\\[[0-9]+\\]")
	nameOnly := string(re.ReplaceAll([]byte(fname), []byte("")))

	for _, entry := range entries {
		if filepath.Ext(entry.Name()) != ".ldf" {
			continue
		}
		if strings.Contains(entry.Name(), nameOnly) {

			return filepath.Join(dir, entry.Name()), nil
		}

	}
	return "", errors.New("LDF file not found")
}

func isLeapYear(year uint) bool {
	if year%4 == 0 && year%100 != 0 || year%400 == 0 {
		return true
	}
	return false

}

func CheckLenBefore(data []byte, functocall func([]byte) string) string {
	if len(data) < 8 {
		dst := make([]byte, 8)
		copy(dst, data)
		data = dst

	}
	return functocall(data)
}

func RealToStr(data []byte, precision uint8, scale uint8) string {
	var bitrepresentation strings.Builder
	for _, byteval := range Bytereverse(data[2:4]) {

		bitrepresentation.WriteString(fillPrefixWithZeros(
			strconv.FormatUint(uint64(byteval), 2), 8))
	}

	intval, _ := strconv.ParseUint(bitrepresentation.String()[1:9], 2, 8)
	exponent := math.Pow(2, float64(intval-127))
	if math.IsInf(exponent, 1) {
		exponent = 0.0
	}
	mantissaSum := 0.0

	var mantissa strings.Builder
	mantissa.WriteString(fillPrefixWithZeros(strconv.FormatUint(uint64(data[2]), 2), 8)[1:8])
	for _, byteval := range Bytereverse(data[0:2]) {

		mantissa.WriteString(fillPrefixWithZeros(strconv.FormatUint(uint64(byteval), 2), 8))
	}

	for pos, bitval := range mantissa.String() {
		mantissaSum += float64(bitval-48) * math.Pow(2, float64(-1*(pos+1)))

	}

	mantissaSum += 1
	if data[3]&0x80 == 0x80 { //sing check
		return strconv.FormatFloat(-1*exponent*mantissaSum, 'E', -1, 32)
	} else {
		return strconv.FormatFloat(exponent*mantissaSum, 'E', -1, 32)
	}

}

// 1: the signed bit
// 2 to 12: the exponent, which is offset against a bias 2^1023
// 13 to 64: the significand (also known as the mantissa)
// 52 bits for the fraction use negative power to 2
// finaly multiply with exponent
func FloatToStr(data []byte) string {
	var bitrepresentation strings.Builder
	var exponent float64
	for _, byteval := range Bytereverse(data) {

		bitrepresentation.WriteString(fillPrefixWithZeros(
			strconv.FormatUint(uint64(byteval), 2), 8))
	}

	intval, _ := strconv.ParseUint(bitrepresentation.String()[1:12], 2, 16)
	if intval == 0 {
		exponent = 0.0
	} else {
		exponent = math.Pow(2, float64(intval-1023))
	}

	mantissaSum := 1.0

	for pos, bitval := range bitrepresentation.String()[12:] {
		if bitval == 48 { //zero dont count
			continue
		}
		mantissaSum += math.Pow(2, float64(-1*(pos+1)))

	}

	if data[7]&0x80 == 1 { //sing check
		return strconv.FormatFloat(-1*exponent*mantissaSum, 'E', -1, 64)
	} else {
		return strconv.FormatFloat(exponent*mantissaSum, 'E', -1, 64)
	}

}

func fillPrefixWithZeros(bitval string, targetLen int) string {
	// add missing zeros

	for len(bitval) < targetLen {
		bitval = "0" + bitval
	}
	return bitval
}

func Bytereverse(barray []byte) []byte { //work with indexes
	//  fmt.Println("before",barray)
	reversedArray := make([]byte, len(barray))
	for i := range barray {

		reversedArray[i] = barray[len(barray)-i-1]

	}
	return reversedArray

}

// needs check
func DateToStr(data []byte) string {
	/*DATE is the byte-reversed number of days since the year 0001-01-01, stored as three bytes. */
	var day int
	var month int
	var b bytes.Buffer
	b.Grow(4)

	b.Write(data)
	b.Write([]byte{0x00})
	daysSince0001 := int(ToInt32(b.Bytes()))
	years := int(math.Floor(float64(daysSince0001) / float64(365.24)))

	years = years + 1

	if isLeapYear(uint(years)) {
		nofLeapYears := years/4 - years/100 + years/400 - 1 // -1 current leap year
		daysInTheYear := int(daysSince0001-(years-nofLeapYears)*365-nofLeapYears*366) + 365
		for month_idx, totaldays := range LeapYear {
			if daysInTheYear >= totaldays {
				continue
			}
			month = month_idx
			break

		}
		if month >= 1 {
			day = daysInTheYear - LeapYear[month-1] + 1 //?
		} else {
			day = daysInTheYear
		}
	} else {
		nofLeapYears := years/4 - years/100 + years/400
		daysInTheYear := int(daysSince0001-(years-nofLeapYears)*365-nofLeapYears*366) + 365
		for month_idx, totaldays := range Year {
			if daysInTheYear >= totaldays {
				continue
			}
			month = month_idx
			break

		}
		if month >= 1 {
			day = daysInTheYear - Year[month-1] + 1
		} else {
			day = daysInTheYear
		}
	}
	return fmt.Sprintf("%d-%d-%d", years, month, day)

}

/*
Datetime is stored as two 4-byte values: the first (for
the date) being the number of days before or after the base date of January 1, 1900, and the second
(for the time) being the number of clock ticks after midnight, with each tick representing 3.33 milliseconds, or 1/300 of a second.
*/
func DateTimeTostr(data []byte) string {
	day, month, years, hours, minutes, seconds, msecs := parseDateTime(data)
	return fmt.Sprintf("%04d-%02d-%02d %02d:%02d:%02d.%03d", years, month, day, hours, minutes, seconds, msecs)
}

func DateTimeToTime(data []byte) time.Time {
	day, month, years, hours, minutes, seconds, msecs := parseDateTime(data)
	return time.Date(years, time.Month(month), day, hours, minutes, seconds, msecs*1000000, time.UTC)
}

func DateTimeToObj(data []byte) time.Time {
	day, month, years, hours, minutes, seconds, msecs := parseDateTime(data)
	return time.Date(years, time.Month(month), day, hours, minutes, seconds, msecs, time.UTC)
}

// TIME(7) => 864,000,000,000 values prec 100ns 24hrs
func ParseTime(data []byte, precision int) string {
	if len(data) < 8 {
		dst := make([]byte, 8)
		copy(dst, data)
		data = dst

	}

	elapsedTime := ToUint64(data)
	hrs := elapsedTime / uint64(36000000000) % 24
	mn := elapsedTime / uint64(600000000) % 60
	secs := elapsedTime / uint64(10000000) % 60

	return fmt.Sprintf("%02d:%02d:%02d", hrs, mn, secs)
}

// 4 bytes
func ParseSmallDateTime(data []byte) string {
	var day int
	var month int

	daysSince1900 := int(ToUint16(data[2:4]))
	years := int(math.Floor(float64(daysSince1900) / float64(365.24)))

	if isLeapYear(uint(years + 1900)) {
		nofLeapYears := (years+1900)/4 - (years+1900)/100 + (years+1900)/400 - (1900/4 - 1900/100 + 1900/400) - 1 // -1 current leap year
		daysInTheYear := int(daysSince1900 - (years-nofLeapYears)*365 - nofLeapYears*366)
		for month_idx, totaldays := range LeapYear {
			if daysInTheYear >= totaldays {
				continue
			}
			month = month_idx
			break

		}
		if month >= 1 {
			day = daysInTheYear - LeapYear[month-1] + 1 //?
		} else {
			day = daysInTheYear
		}
	} else {
		nofLeapYears := (years+1900)/4 - (years+1900)/100 + (years+1900)/400 - (1900/4 - 1900/100 + 1900/400)
		daysInTheYear := int(daysSince1900 - (years-nofLeapYears)*365 - nofLeapYears*366)
		for month_idx, totaldays := range Year {
			if daysInTheYear >= totaldays {
				continue
			}
			month = month_idx
			break

		}
		if month >= 1 {
			day = daysInTheYear - Year[month-1] + 1
		} else {
			day = daysInTheYear
		}
	}

	timePart := ToUint32(data[0:2])
	hours := int(float64((timePart / (300 * 60 * 60)) % 24))
	minutes := int(float64((timePart / (300 * 60)) % 60))
	seconds := 0
	return fmt.Sprintf("%d/%d/%d %d:%02d:%02d", years+1900, month, day, hours, minutes, seconds)

}

func parseDateTime(data []byte) (int, int, int, int, int, int, int) {

	var day int
	var month int

	if len(data) < 8 {
		dst := make([]byte, 8)
		copy(dst, data)
		data = dst

	}
	daysSince1900 := int(ToInt32(data[4:8]))
	years := int(math.Floor(float64(daysSince1900) / float64(365.24)))
	// leap year occurs every 4 years expect years divisble by 100 and not 400

	if isLeapYear(uint(years + 1900)) {
		nofLeapYears := (years+1900)/4 - (years+1900)/100 + (years+1900)/400 - (1900/4 - 1900/100 + 1900/400) - 1 // -1 current leap year
		daysInTheYear := int(daysSince1900 - (years-nofLeapYears)*365 - nofLeapYears*366)
		for month_idx, totaldays := range LeapYear {
			if daysInTheYear >= totaldays {
				continue
			}
			month = month_idx
			break

		}
		if month >= 1 {
			day = daysInTheYear - LeapYear[month-1] + 1 //?
		} else {
			day = daysInTheYear
		}
	} else {
		nofLeapYears := (years+1900)/4 - (years+1900)/100 + (years+1900)/400 - (1900/4 - 1900/100 + 1900/400)
		daysInTheYear := int(daysSince1900 - (years-nofLeapYears)*365 - nofLeapYears*366)
		for month_idx, totaldays := range Year {
			if daysInTheYear >= totaldays {
				continue
			}
			month = month_idx
			break

		}
		if month >= 1 {
			day = daysInTheYear - Year[month-1] + 1
		} else {
			day = daysInTheYear
		}
	}

	timePart := ToUint32(data[0:4])
	hours := int(float64((timePart / (300 * 60 * 60)) % 24))
	minutes := int(float64((timePart / (300 * 60)) % 60))
	seconds := int(float64((timePart / 300) % 60))
	_, msecs := math.Modf(float64(timePart) / 300)
	return day, month, years + 1900, hours, minutes, seconds, int(1000 * msecs)
}

func MoneyToStr(data []byte) string {
	//MONEY both store a value up to 15 digits
	val := strconv.FormatInt(ToInt64(data), 10)

	if len(val) > 4 { //always if data >0
		return fmt.Sprintf("%s.%s", val[:len(val)-4], val[len(val)-4:])
	} else {
		return "0.0000"
	}

}

//SMALLMONEY can only store a maximum of six digits before the decimal point.

func DecimalToStr(data []byte, precision uint8, scale uint8) string {
	//reverse bytes
	//Decimal 10.3 allocate bytes to accomodate for precision e.g. 1.7 = 1700 = a406  (Little Endian) 4 bytes mini length
	if len(data) < 5 {
		logger.Mslogger.Warning("bytes less than four for decimal conversion")
		return ""
	}
	sign := ""
	if uint(data[0]) == 0 { // 1 = positive
		sign = "-"
	}

	dataPayalod := Bytereverse(data[1:])
	scaledInt := new(big.Int).SetBytes(dataPayalod)

	val := scaledInt.String()

	//apply padding if necessary
	if len(val) < int(scale) {
		padding := int(scale) - len(val) + 1
		val = strings.Repeat("0", padding) + val
	}

	dotPos := len(val) - int(scale)
	if dotPos < 0 {
		mslogger.Mslogger.Warning(fmt.Sprintf("Decimal scale %d less than value length %d", scale, len(val)))
		return fmt.Sprintf("%s%s", sign, val)
	} else {
		return fmt.Sprintf("%s%s.%s", sign, val[:dotPos], val[dotPos:])
	}

}

func ToStructAuid(data []byte) Auid {

	var auid Auid
	Unmarshal(data, &auid)
	return auid

}

func RemoveSignBit(val int16) int16 {
	return int16(uint16(val<<1) >> 1)
}

func ToInt64(data []byte) int64 {
	return int64(binary.LittleEndian.Uint64(data[:]))

}

func ToInt32(data []byte) int32 {
	return int32(binary.LittleEndian.Uint32(data[:]))
}

func ToInt16(data []byte) int16 {
	return int16(binary.LittleEndian.Uint16(data[:]))
}

func BitToString(bitmap []byte, bitCount int) string {
	var bitrepresentation string
	for valpos, val := range bitmap {
		bitval := AddMissingBits(strconv.FormatUint(uint64(val), 2), len(bitmap)*8, valpos)
		bitrepresentation = strings.Join([]string{bitval, bitrepresentation}, "")
	}

	return string(bitrepresentation[len(bitrepresentation)-bitCount])
}

func ToInt8(data []byte) int {
	var temp int8
	binary.Read(bytes.NewBuffer(data), binary.LittleEndian, &temp)
	return int(temp)
}

func ToUint16(data []byte) uint16 {
	var temp uint16
	binary.Read(bytes.NewBuffer(data), binary.LittleEndian, &temp)
	return uint16(temp)
}

func ToUint32(data []byte) uint32 {
	var temp uint32
	binary.Read(bytes.NewBuffer(data), binary.LittleEndian, &temp)
	return uint32(temp)
}

func ToBInt32(data []byte) int32 {
	var temp int32
	binary.Read(bytes.NewBuffer(data), binary.BigEndian, &temp)
	return int32(temp)
}

func ToBUint32(data []byte) uint32 {
	var temp uint32
	binary.Read(bytes.NewBuffer(data), binary.BigEndian, &temp)
	return uint32(temp)
}

func ToUint64(data []byte) uint64 {
	var temp uint64
	binary.Read(bytes.NewBuffer(data), binary.LittleEndian, &temp)
	return uint64(temp)
}

func AddMissingBits(bitval string, targetLen int, pos int) string {
	// add missing zeros
	var maxnofZeros int
	if targetLen < 8*(pos+1) {
		maxnofZeros = targetLen % 8
	} else {
		maxnofZeros = 8
	}
	for len(bitval) < maxnofZeros {
		bitval = "0" + bitval
	}
	return bitval
}

func HasFlagSet(bitrepresentation string, flagPos int) bool {
	//index starts from left to right 0-7, 8-16
	//bitmap right to left

	return bitrepresentation[len(bitrepresentation)-flagPos] == 49 // ascii 49 = 1

}

func CleanUTF16LE(s string) string {
	return strings.TrimRightFunc(s, func(r rune) bool {

		return r == '\uFFFD' || r == ' ' || r == '\u0000' || r == '\u2020'
	})
}

func DecodeUTF16(b []byte) string {
	utf := make([]uint16, len(b)/2) // utf-16 2 bytes for each char
	for i := range utf {
		utf[i] = uint16(b[2*i]) | uint16(b[2*i+1])<<8

	}

	return string(utf16.Decode(utf))

}

func Hexify(bslice []byte) string {

	return hex.EncodeToString(bslice)

}

func CopyMapToSortedMap[L any, T ~[]L, K uint64](d map[K]T, s map[K]T) {

	keys := Keys(s)
	n := len(keys)
	for {
		swapped := false
		for i := 1; i < n; i++ {

			if keys[i] < keys[i-1] {
				keys[i-1], keys[i] = keys[i], keys[i-1]
				swapped = true
			}

		}
		if !swapped {
			break
		}

	}
	for _, k := range keys {
		d[k] = s[k]
	}

}

func Reverse(bslice []byte) []byte {
	reversedslice := make([]byte, len(bslice))
	for i := 0; i < len(bslice); i++ {
		reversedslice[i] = bslice[len(bslice)-i-1]
	}
	return reversedslice
}

func FilterMap[L any, T ~[]L, K comparable](s map[K]T, f func(L) bool) map[K]T {
	r := map[K]T{}
	for k, Vs := range s {
		for _, v := range Vs {
			if f(v) {
				r[k] = append(r[k], v)
			}
		}
	}
	return r
}

func FilterMapToList[L any, T []*L, K comparable](s map[K]*L, f func(*L) bool) []*L {
	var r []*L
	for _, Vs := range s {

		if f(Vs) {
			r = append(r, Vs)

		}
	}
	return r
}

func FilterToMap[T any, K comparable](s []T, f func(T) (bool, K)) map[K]T {
	r := map[K]T{}
	for _, v := range s {
		status, id := f(v)
		if status {
			r[id] = v
		}
	}
	return r
}

func Filter[T any](s []T, f func(T) bool) []T {
	var r []T
	for _, v := range s {
		if f(v) {
			r = append(r, v)
		}
	}
	return r
}

func Values[M ~map[K]V, K comparable, V any](m M) []V {
	r := make([]V, 0, len(m)) // allocate memory
	for _, v := range m {
		r = append(r, v)
	}
	return r
}

func Keys[M ~map[K]V, K comparable, V any](m M) []K {
	keys := make([]K, 0, len(m)) // allocate memory
	for k := range m {
		keys = append(keys, k)
	}
	return keys
}

func SplitPath(inputfile string) (string, string) {
	basepath, filename := filepath.Split(inputfile)
	if filepath.IsAbs(basepath) {
		//remove C:\\ and last \\
		basepath = basepath[3 : len(basepath)-1]
	}
	return basepath, filename
}

func HasVarLengthCols(flag uint8) bool {
	return flag&32 == 32
}

func HasNullBitmap(flag uint8) bool {
	return flag&16 == 16
}

func FindValueInStruct(colName string, v interface{}) []byte {
	structValPtr := reflect.ValueOf(v)
	//structType := reflect.TypeOf(v)
	colName = strings.ToUpper(string(colName[0])) + colName[1:]
	res := structValPtr.Elem().FieldByName(colName)
	buf := new(bytes.Buffer)
	switch res.Kind() {
	case reflect.Uint8:

		binary.Write(buf, binary.LittleEndian, uint8(res.Uint()))

	case reflect.Uint16:
		binary.Write(buf, binary.LittleEndian, uint16(res.Uint()))

	case reflect.Uint32:
		binary.Write(buf, binary.LittleEndian, uint32(res.Uint()))
	case reflect.Uint64:
		binary.Write(buf, binary.LittleEndian, res.Uint())

	case reflect.Int8:
		binary.Write(buf, binary.LittleEndian, int8(res.Int()))
	case reflect.Int16:
		binary.Write(buf, binary.LittleEndian, int16(res.Int()))
	case reflect.Int32:
		binary.Write(buf, binary.LittleEndian, int32(res.Int()))
	case reflect.Int64:
		binary.Write(buf, binary.LittleEndian, res.Int())
	}
	return buf.Bytes()
}

func checkBounds(name string, diffSize int) error {
	if diffSize > 0 {
		msg := fmt.Sprintf("datarow available size exceed at %s by %d", name, diffSize)
		mslogger.Mslogger.Error(msg)
		return errors.New(msg)
	} else {
		return nil
	}
}

func Unmarshal(data []byte, v any) (int, error) {
	idx := 0

	lenData := len(data)
	structValPtr := reflect.ValueOf(v)
	structType := reflect.TypeOf(v)
	interfaceName := structType.Elem().Name()
	if structType.Elem().Kind() != reflect.Struct {
		return -1, errors.New("must be a struct")
	}
	for i := 0; i < structValPtr.Elem().NumField(); i++ {

		field := structValPtr.Elem().Field(i) //StructField type
		name := structType.Elem().Field(i).Name

		if idx >= reflect.ValueOf(data).Len() {
			msg := fmt.Sprintf("no remaining data to parse field %s", name)
			mslogger.Mslogger.Error(msg)
			return idx, errors.New(msg)
		}

		switch field.Kind() {

		case reflect.Uint8:
			if idx+1 > lenData {
				msg := fmt.Sprintf("datarow available size exceed at %s by %d",
					name, idx+1-lenData)
				mslogger.Mslogger.Error(msg)
				return idx, errors.New(msg)
			}

			field.SetUint(uint64(data[idx]))
			idx += 1

		case reflect.Int16:
			if idx+2 > lenData {
				msg := fmt.Sprintf("datarow available size exceed at %s by %d",
					name, idx+2-lenData)
				mslogger.Mslogger.Error(msg)
				return idx, errors.New(msg)
			}

			field.SetInt(int64(int16(binary.LittleEndian.Uint16(data[idx : idx+2]))))
			idx += 2

		case reflect.Uint16:
			if idx+2 > lenData {
				msg := fmt.Sprintf("datarow available size exceed at %s by %d",
					name, idx+2-lenData)
				mslogger.Mslogger.Error(msg)
				return idx, errors.New(msg)
			}
			if name == "NumberOfVarLengthCols" &&
				!HasVarLengthCols(uint8(structValPtr.Elem().FieldByName("StatusA").Uint())) {
				msg := "statusA flag reveals that no varying length cols are located instead field number of varlength cols contradicts"
				mslogger.Mslogger.Error(msg)
				return idx, errors.New(msg)
			}
			field.SetUint(uint64(binary.LittleEndian.Uint16(data[idx : idx+2])))
			idx += 2

		case reflect.Int32:
			if idx+4 > lenData {
				msg := fmt.Sprintf("datarow available size exceed at %s by %d",
					name, idx+4-lenData)
				mslogger.Mslogger.Error(msg)
				return idx, errors.New(msg)
			}
			field.SetInt(int64(int32(binary.LittleEndian.Uint32(data[idx : idx+4]))))
			idx += 4

		case reflect.Uint32:
			if name == "PageId" && i == structValPtr.Elem().NumField()-1 {
				continue
			}
			if idx+4 > lenData {
				msg := fmt.Sprintf("datarow available size exceed at %s by %d",
					name, idx+4-lenData)
				mslogger.Mslogger.Error(msg)
				return idx, errors.New(msg)
			}
			field.SetUint(uint64(binary.LittleEndian.Uint32(data[idx : idx+4])))
			idx += 4

		case reflect.Uint64:
			if idx+8 > lenData {
				msg := fmt.Sprintf("datarow available size exceed at %s by %d",
					name, idx+8-lenData)
				mslogger.Mslogger.Error(msg)
				return idx, errors.New(msg)
			}
			field.SetUint(binary.LittleEndian.Uint64(data[idx : idx+8]))
			idx += 8

		case reflect.Int64:
			if idx+8 > lenData {
				msg := fmt.Sprintf("datarow available size exceed at %s by %d",
					name, idx+8-lenData)
				mslogger.Mslogger.Error(msg)
				return idx, errors.New(msg)
			}
			field.SetInt(int64(binary.LittleEndian.Uint64(data[idx : idx+8])))
			idx += 8

		case reflect.Struct:
			nameType := structType.Elem().Field(i).Type.Name()
			name := structType.Elem().Field(i).Name
			//this value is set outside
			if name == "CurrentLSN" {
				continue
			}
			switch nameType {
			case "LSN":
				if idx+10 > len(data) {
					msg := fmt.Sprintf("datarow available size exceed at %s by %d",
						name, idx+10-lenData)
					mslogger.Mslogger.Error(msg)
					return idx, errors.New(msg)
				}
				var lsn LSN

				Unmarshal(data[idx:idx+10], &lsn)
				field.Set(reflect.ValueOf(lsn))
				idx += 10
			case "RowId":
				var rowId RowId
				Unmarshal(data[idx:], &rowId)
				field.Set(reflect.ValueOf(rowId))
				idx += 8
			case "TransactionID":
				var transID TransactionID
				Unmarshal(data[idx:], &transID)
				field.Set(reflect.ValueOf(transID))
				idx += 6
			case "PageSlot":
				var pageSlot PageSlot
				Unmarshal(data[idx:], &pageSlot)
				field.Set(reflect.ValueOf(pageSlot))
				idx += 6
			}

		case reflect.Array:
			arrT := reflect.ArrayOf(field.Len(), reflect.TypeFor[byte]()) //create array type to hold the slice
			arr := reflect.New(arrT).Elem()                               //initialize and access array
			n := field.Len()

			if idx+n > lenData {
				n = lenData - idx
			}
			dst := arr.Slice(0, n).Bytes()
			copy(dst, data[idx:idx+n])
			field.Set(arr)

			idx += n

		case reflect.Slice:
			name := structType.Elem().Field(i).Name

			switch name {
			case "FixedLenCols":
				switch interfaceName {
				case "DataRow":
					var dst []byte

					nofColsOffset := structValPtr.Elem().FieldByName("NofColsOffset").Uint()
					if nofColsOffset == 0 {
						mslogger.Mslogger.Error("datarow does not have fixed len cols.")
						return idx, errors.New("datarow does not have fixed len cols")
					} else if nofColsOffset < 4 {
						mslogger.Mslogger.Error(fmt.Sprintf("fixed len cols offsets cannot end before 4 %d", nofColsOffset))
						return idx, errors.New("fixed len cols offsets cannot end before 4")
					} else if nofColsOffset > 8060 {
						mslogger.Mslogger.Error(fmt.Sprintf("fixed len cols offset cannot exceed max page available area %d", nofColsOffset))
						return idx, errors.New("fixed len cols offset cannot exceed max page available area")
					} else if nofColsOffset > uint64(len(data)) {
						mslogger.Mslogger.Error(fmt.Sprintf("fixed len cols offset cannot exceed available len of data row %d", nofColsOffset))
						return idx, errors.New("fixed len cols offset cannot exceed available len of data row")
					}

					dst = make([]byte, nofColsOffset-uint64(idx))
					copy(dst, data[idx:nofColsOffset])

					field.Set(reflect.ValueOf(dst))
					idx += field.Len()
				case "IndexRow": //already copied
					idx += field.Len()
				}

			case "NullBitmap":
				nofCols := structValPtr.Elem().FieldByName("NumberOfCols").Uint()
				bytesNeeded := int(math.Ceil(float64(nofCols) / 8))
				if idx+bytesNeeded > len(data) {
					msg := fmt.Sprintf("Null Bitmap length exceeds available length of data by %d! \n",
						idx+bytesNeeded-len(data))
					mslogger.Mslogger.Error(msg)
					return idx, errors.New("null bitmap length exceeds available length of data ")
				}
				byteArrayDst := make([]byte, bytesNeeded)
				copy(byteArrayDst, data[idx:idx+bytesNeeded])

				field.Set(reflect.ValueOf(byteArrayDst))
				idx += bytesNeeded
			case "VarLengthColEndOffsets":
				var temp int16
				var arr []int16
				nofVarLenCols := structValPtr.Elem().FieldByName("NumberOfVarLengthCols").Uint()
				for colId := 0; colId < int(nofVarLenCols); colId++ {
					if idx+2 > len(data) {
						msg := fmt.Sprintf("Var Length Col offset calculation exceeds length of data by %d!\n",
							idx+2-len(data))
						mslogger.Mslogger.Error(msg)
						return idx + 2, errors.New("var Length col offset calculation exceeds length of data")
					}
					temp = int16(binary.LittleEndian.Uint16(data[idx : idx+2]))
					arr = append(arr, temp)
					idx += 2
				}
				field.Set(reflect.ValueOf(arr))
			case "RowLogContentOffsets":
				var temp uint16
				var arr []uint16
				nofCols := structValPtr.Elem().FieldByName("NumElements").Uint()
				for colId := 0; colId < int(nofCols); colId++ {
					if idx+2 > len(data) {
						msg := fmt.Sprintf("Log len col offset calculation exceeds length of data by %d!\n",
							idx+2-len(data))
						mslogger.Mslogger.Error(msg)
						return idx + 2, errors.New("log length col offset calculation exceeds length of data")
					}
					temp = binary.LittleEndian.Uint16(data[idx : idx+2])
					arr = append(arr, temp)
					idx += 2
				}
				field.Set(reflect.ValueOf(arr))
			}
		}

	}
	return idx, nil
}

func LocateWindowsCharmap(dbcodepage string) *charmap.Charmap {

	for _, enc := range charmap.All {
		cmap, ok := enc.(*charmap.Charmap)

		if ok && cmap.String() == "Windows "+dbcodepage {
			return cmap

		}
	}
	return nil

}

func Decode(data []byte, cmap *charmap.Charmap, codepage string) string {
	if cmap != nil {
		d := cmap.NewDecoder()
		out, _ := d.Bytes(data)
		return string(out)
	} else if codepage == "65001" { //utf8
		return string(data)
	} else {
		msg := fmt.Sprintf("codepage %s not supported", codepage)
		mslogger.Mslogger.Error(msg)
		return msg
	}

}

func LocateEncoding(collationId string) (string, string, error) {
	b, err := collationsFS.ReadFile("collations.csv")

	if err != nil {
		log.Fatal("Error while reaading the file", err)
	}

	reader := csv.NewReader(bytes.NewReader(b))
	reader.Comma = ';'

	collations, err := reader.ReadAll()

	if err != nil {
		mslogger.Mslogger.Error(err)
		log.Fatal(err)
	}

	for idx, collation := range collations {
		if idx == 0 { //header
			continue
		}
		if collation[1] == collationId {
			return collation[0], collation[2], nil
		}
	}
	return "", "", errors.New("collation not found")
}

func IsZeroed(data []byte) bool {
	for val := 0; val < len(data)/8; val++ {
		if ToInt64(data[val*8:(val+1)*8]) != 0 {
			return false
		}
	}
	return true
}

func StringifyGUID(barray []byte) string {
	return fmt.Sprintf("%x-%x-%x-%x-%x", Bytereverse(barray[0:4]),
		Bytereverse(barray[4:6]), Bytereverse(barray[6:8]),
		barray[8:10], barray[10:])
}
