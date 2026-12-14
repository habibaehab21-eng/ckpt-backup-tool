package minidb

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func mustOpen(t *testing.T, dir string) *DB {
	t.Helper()
	db, err := Open(dir)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	return db
}

func TestPutGetDeleteSurviveReopen(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir)
	db.Put("a", []byte("1"))
	db.Put("b", []byte("2"))
	db.Delete("a")
	db.Put("empty", nil) // empty value is legal and distinct from "missing"
	db.Close()

	db = mustOpen(t, dir)
	defer db.Close()
	if _, ok := db.Get("a"); ok {
		t.Error("deleted key came back")
	}
	if v, _ := db.Get("b"); string(v) != "2" {
		t.Errorf("b = %q", v)
	}
	if _, ok := db.Get("empty"); !ok {
		t.Error("empty value lost")
	}
	if s := db.Stats(); s.LastLSN != 4 || s.Keys != 2 {
		t.Errorf("stats %+v", s)
	}
}

func TestCheckpointThenRecover(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir)
	for i := 0; i < 500; i++ { // > 1 page of records
		db.Put(fmt.Sprintf("k%03d", i), []byte(strings.Repeat("v", 20)))
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	db.Put("after", []byte("x"))
	db.Close()

	db = mustOpen(t, dir)
	defer db.Close()
	s := db.Stats()
	if s.CheckpointLSN != 500 || s.LastLSN != 501 || s.Keys != 501 {
		t.Fatalf("stats %+v", s)
	}
}

func TestTornWALTailIsCut(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir)
	db.Put("a", []byte("1"))
	db.Put("b", []byte("2"))
	db.Close()

	// Simulate a crash in the middle of appending record 3: only half of it reached disk.
	rec := EncodeRecord(3, []Op{{Key: "c", Value: []byte("3")}})
	f, _ := os.OpenFile(filepath.Join(dir, WALFile), os.O_APPEND|os.O_WRONLY, 0)
	f.Write(rec[:len(rec)/2])
	f.Close()

	db = mustOpen(t, dir)
	if _, ok := db.Get("c"); ok {
		t.Fatal("half-written transaction must not be visible")
	}
	if db.Stats().LastLSN != 2 {
		t.Fatalf("last LSN %d", db.Stats().LastLSN)
	}
	// After recovery new commits must land on a clean boundary.
	db.Put("d", []byte("4"))
	db.Close()
	db = mustOpen(t, dir)
	defer db.Close()
	if v, _ := db.Get("d"); string(v) != "4" {
		t.Fatal("commit after torn-tail recovery was lost")
	}
}

func TestBitFlipInWALStopsReplay(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir)
	db.Put("a", []byte("1"))
	db.Put("b", []byte("2"))
	db.Close()
	p := filepath.Join(dir, WALFile)
	raw, _ := os.ReadFile(p)
	raw[len(raw)-1] ^= 0xFF // corrupt the last record's payload
	os.WriteFile(p, raw, 0o644)
	db = mustOpen(t, dir)
	defer db.Close()
	if _, ok := db.Get("b"); ok {
		t.Fatal("record with bad CRC was replayed")
	}
}

func TestCorruptDataPageIsDetected(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir)
	db.Put("a", []byte("hello"))
	db.Checkpoint()
	db.Close()
	p := filepath.Join(dir, DataFile)
	raw, _ := os.ReadFile(p)
	raw[PageSize+pageHdrSize+3] ^= 1 // flip one bit inside page 1's payload
	os.WriteFile(p, raw, 0o644)
	if _, err := Open(dir); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("expected ErrCorrupt, got %v", err)
	}
}

func TestSecondWriterIsRejected(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir)
	defer db.Close()
	if _, err := Open(dir); !errors.Is(err, ErrLocked) {
		t.Fatalf("expected ErrLocked, got %v", err)
	}
}

// A crash after data.db was renamed but before the WAL was reset leaves an old WAL
// whose records are already inside data.db. Recovery must skip, not double-apply, them.
func TestCrashBetweenCheckpointSteps(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir)
	db.Put("n", []byte("1"))
	db.Put("n", []byte("2"))
	oldWAL, _ := os.ReadFile(filepath.Join(dir, WALFile))
	db.Checkpoint()
	db.Close()
	os.WriteFile(filepath.Join(dir, WALFile), oldWAL, 0o644)

	db = mustOpen(t, dir)
	defer db.Close()
	if v, _ := db.Get("n"); string(v) != "2" || db.Stats().LastLSN != 2 {
		t.Fatalf("n=%q lsn=%d", v, db.Stats().LastLSN)
	}
}

func TestValidatePairDetectsCheckpointRace(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir)
	db.Put("a", []byte("1"))
	oldData, _ := os.ReadFile(filepath.Join(dir, DataFile)) // copied before the checkpoint
	db.Put("b", []byte("2"))
	db.Checkpoint()
	db.Put("c", []byte("3"))
	newWAL, _ := os.ReadFile(filepath.Join(dir, WALFile)) // copied after it
	db.Close()

	var gap *GapError
	if _, _, _, _, err := ValidatePair(oldData, newWAL); !errors.As(err, &gap) {
		t.Fatalf("expected GapError, got %v", err)
	}
	newData, _ := os.ReadFile(filepath.Join(dir, DataFile))
	ck, end, keys, _, err := ValidatePair(newData, newWAL)
	if err != nil || ck != 2 || end != 3 || keys != 3 {
		t.Fatalf("ck=%d end=%d keys=%d err=%v", ck, end, keys, err)
	}
}

// Editing one value or inserting one key must leave almost every page byte-identical.
func TestContentDefinedPagesStayStable(t *testing.T) {
	m := map[string][]byte{}
	for i := 0; i < 5000; i++ {
		m[fmt.Sprintf("key%05d", i)] = []byte(strings.Repeat("x", 40+i%17))
	}
	pagesOf := func(b []byte) map[string]bool {
		s := map[string]bool{}
		for i := PageSize; i < len(b); i += PageSize {
			s[string(b[i:i+PageSize])] = true
		}
		return s
	}
	before := pagesOf(EncodeData(m, 1))
	m["key02500"] = []byte("short")      // shrink a value in the middle
	m["key01234-new"] = []byte("insert") // insert a new key
	after := pagesOf(EncodeData(m, 2))
	changed := 0
	for p := range after {
		if !before[p] {
			changed++
		}
	}
	t.Logf("%d of %d pages changed", changed, len(after))
	if changed > 6 {
		t.Fatalf("%d pages changed; content-defined paging should keep it to a few", changed)
	}
}

func TestTruncateWAL(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir)
	for i := 1; i <= 5; i++ {
		db.Put("k", []byte(fmt.Sprint(i)))
	}
	db.Close()
	raw, _ := os.ReadFile(filepath.Join(dir, WALFile))
	cut, err := TruncateWAL(raw, 3)
	if err != nil {
		t.Fatal(err)
	}
	s, _ := ScanWAL(cut)
	if s.LastLSN != 3 || s.TornTail {
		t.Fatalf("%+v", s)
	}
	if _, err := TruncateWAL(raw, 9); err == nil {
		t.Fatal("LSN beyond the log must be rejected")
	}
}

func TestInputValidation(t *testing.T) {
	db := mustOpen(t, t.TempDir())
	defer db.Close()
	if _, err := db.Put("", []byte("x")); err == nil {
		t.Error("empty key accepted")
	}
	if _, err := db.Commit(nil); err == nil {
		t.Error("empty transaction accepted")
	}
	if _, err := db.Put("big", make([]byte, MaxRecordSize)); err == nil {
		t.Error("record larger than a page accepted")
	}
	if _, err := db.Put("fits", make([]byte, MaxRecordSize-4)); err != nil {
		t.Errorf("largest legal record rejected: %v", err)
	}
	if _, _, err := DecodeData([]byte("short")); !errors.Is(err, ErrCorrupt) {
		t.Error("garbage data file accepted")
	}
	if _, err := ScanWAL([]byte("nope")); !errors.Is(err, ErrCorrupt) {
		t.Error("garbage WAL accepted")
	}
}
