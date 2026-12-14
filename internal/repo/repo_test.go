package repo

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"ckpt/internal/bank"
	"ckpt/internal/minidb"
)

func setup(t *testing.T) (*Repo, string, *minidb.DB) {
	t.Helper()
	base := t.TempDir()
	r, err := Init(filepath.Join(base, "repo"))
	if err != nil {
		t.Fatal(err)
	}
	dbDir := filepath.Join(base, "db")
	db, err := minidb.Open(dbDir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return r, dbDir, db
}

func fill(db *minidb.DB, n int, prefix string) {
	for i := 0; i < n; i++ {
		db.Put(fmt.Sprintf("%s%05d", prefix, i), []byte(strings.Repeat("value-", 10)+fmt.Sprint(i)))
	}
}

func openRestored(t *testing.T, dir string) map[string][]byte {
	t.Helper()
	db, err := minidb.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	return db.Snapshot()
}

func TestBackupRestoreRoundTrip(t *testing.T) {
	r, dbDir, db := setup(t)
	fill(db, 300, "k")
	db.Checkpoint()
	fill(db, 50, "w") // these live only in the WAL
	want := db.Snapshot()

	s, err := r.Backup(dbDir, "first")
	if err != nil {
		t.Fatal(err)
	}
	if s.EndLSN != 350 || s.CheckpointLSN != 300 || s.Keys != 350 {
		t.Fatalf("manifest %+v", s)
	}
	to := filepath.Join(t.TempDir(), "restored")
	res, err := r.Restore("latest", to, RestoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	got := openRestored(t, to)
	if res.LSN != 350 || len(got) != len(want) {
		t.Fatalf("restored %d keys at LSN %d", len(got), res.LSN)
	}
	for k, v := range want {
		if string(got[k]) != string(v) {
			t.Fatalf("key %s differs", k)
		}
	}
}

func TestSecondBackupIsIncremental(t *testing.T) {
	r, dbDir, db := setup(t)
	fill(db, 3000, "k")
	db.Checkpoint()
	first, _ := r.Backup(dbDir, "")
	db.Put("k01500", []byte("changed")) // one small change in the middle
	db.Checkpoint()
	second, err := r.Backup(dbDir, "")
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("first: %d new chunks; second: %d new, %d reused", first.Stats.NewChunks, second.Stats.NewChunks, second.Stats.ReusedChunks)
	if second.Stats.ReusedChunks < 3*second.Stats.NewChunks {
		t.Fatalf("expected mostly reused chunks, got %d new / %d reused", second.Stats.NewChunks, second.Stats.ReusedChunks)
	}
	if second.Parent != first.ID {
		t.Fatalf("parent %q, want %q", second.Parent, first.ID)
	}
}

func corruptOneChunk(t *testing.T, r *Repo, s *Snapshot) string {
	t.Helper()
	id := s.Files[0].Chunks[0]
	p := r.chunkPath(id)
	b, _ := os.ReadFile(p)
	b[len(b)/2] ^= 0xFF
	os.WriteFile(p, b, 0o644)
	return id
}

func TestVerifyDetectsBitRotAndRestoreRefuses(t *testing.T) {
	r, dbDir, db := setup(t)
	fill(db, 200, "k")
	db.Checkpoint()
	s, _ := r.Backup(dbDir, "")
	if rep, _ := r.Verify(""); !rep.OK {
		t.Fatalf("fresh repo should verify: %+v", rep.Problems)
	}
	corruptOneChunk(t, r, s)

	rep, err := r.Verify(s.ID)
	if err != nil || rep.OK || len(rep.Problems) == 0 {
		t.Fatalf("corruption not reported: %+v %v", rep, err)
	}
	to := filepath.Join(t.TempDir(), "out")
	if _, err := r.Restore(s.ID, to, RestoreOptions{}); err == nil || !strings.Contains(err.Error(), "nothing was restored") {
		t.Fatalf("restore of damaged snapshot: %v", err)
	}
	if _, err := os.Stat(to); !os.IsNotExist(err) {
		t.Fatal("a failed restore must not leave a target directory behind")
	}
}

func TestMerkleRootCatchesEditedManifest(t *testing.T) {
	r, dbDir, db := setup(t)
	fill(db, 2000, "k")
	db.Checkpoint()
	s, _ := r.Backup(dbDir, "")
	c := s.Files[0].Chunks
	if len(c) < 2 {
		t.Skip("need at least two chunks")
	}
	c[0], c[1] = c[1], c[0] // every chunk is still valid; only the order was tampered with
	b, _ := json.Marshal(s)
	os.WriteFile(r.snapPath(s.ID), b, 0o644)
	rep, _ := r.Verify(s.ID)
	if rep.OK || !strings.Contains(rep.Problems[0].Error, "Merkle") {
		t.Fatalf("tampering not detected: %+v", rep.Problems)
	}
}

func TestPointInTimeRestore(t *testing.T) {
	r, dbDir, db := setup(t)
	db.Put("x", []byte("1")) // LSN 1
	db.Checkpoint()
	db.Put("x", []byte("2")) // LSN 2
	db.Put("y", []byte("a")) // LSN 3
	db.Put("x", []byte("3")) // LSN 4
	s, _ := r.Backup(dbDir, "")

	for lsn, want := range map[uint64]string{1: "1", 2: "2", 4: "3"} {
		to := filepath.Join(t.TempDir(), "pitr")
		if _, err := r.Restore(s.ID, to, RestoreOptions{UpToLSN: lsn}); err != nil {
			t.Fatal(err)
		}
		if got := string(openRestored(t, to)["x"]); got != want {
			t.Errorf("LSN %d: x=%q, want %q", lsn, got, want)
		}
	}
	if _, err := r.Restore(s.ID, filepath.Join(t.TempDir(), "z"), RestoreOptions{UpToLSN: 99}); err == nil {
		t.Error("LSN outside the snapshot must be rejected")
	}
}

func TestRestoreNeverOverwritesSilently(t *testing.T) {
	r, dbDir, db := setup(t)
	db.Put("a", []byte("1"))
	r.Backup(dbDir, "")
	to := t.TempDir()
	os.WriteFile(filepath.Join(to, "precious.txt"), []byte("keep me"), 0o644)
	if _, err := r.Restore("latest", to, RestoreOptions{}); err == nil {
		t.Fatal("restore into a non-empty dir without force must fail")
	}
	res, err := r.Restore("latest", to, RestoreOptions{Force: true})
	if err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(filepath.Join(res.MovedOld, "precious.txt")); err != nil || string(b) != "keep me" {
		t.Fatal("old contents were not preserved")
	}
}

func TestPruneGarbageCollectsChunks(t *testing.T) {
	r, dbDir, db := setup(t)
	for i := 0; i < 3; i++ {
		fill(db, 500, fmt.Sprintf("round%d-", i))
		db.Checkpoint()
		if _, err := r.Backup(dbDir, ""); err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond) // distinct timestamps for ordering
	}
	before, _ := r.Stats()
	dry, _ := r.Prune(1, true)
	if after, _ := r.Stats(); after.Chunks != before.Chunks || len(dry.Removed) != 2 {
		t.Fatal("dry run changed the repository")
	}
	rep, err := r.Prune(1, false)
	if err != nil || len(rep.Removed) != 2 || rep.ChunksDeleted == 0 {
		t.Fatalf("prune: %+v %v", rep, err)
	}
	if v, _ := r.Verify(""); !v.OK {
		t.Fatalf("surviving snapshot broken after GC: %+v", v.Problems)
	}
	if _, err := r.Prune(0, false); err == nil {
		t.Fatal("keep=0 must be rejected")
	}
}

func TestErrorPaths(t *testing.T) {
	r, _, _ := setup(t)
	if _, err := Open(t.TempDir()); err == nil {
		t.Error("opening a non-repo must fail")
	}
	if _, err := Init(r.Dir); err == nil {
		t.Error("re-initialising a repo must fail")
	}
	if _, err := r.Backup(t.TempDir(), ""); err == nil {
		t.Error("backing up a non-database must fail")
	}
	if _, err := r.Load("nope"); err == nil {
		t.Error("unknown snapshot must fail")
	}
	if _, err := r.Load(`..\..\x`); err == nil {
		t.Error("path traversal in snapshot id must be rejected")
	}
	if _, err := r.Restore("latest", t.TempDir(), RestoreOptions{}); err == nil {
		t.Error("restore from an empty repo must fail")
	}
	unlock, _ := r.lock()
	if _, err := r.Prune(1, false); err == nil || !strings.Contains(err.Error(), "busy") {
		t.Errorf("concurrent repo use must be refused: %v", err)
	}
	unlock()
}

// The headline test: back up repeatedly while a writer commits transfers and
// checkpoints underneath. Every snapshot must restore to a database whose bank
// total is unchanged, i.e. no snapshot ever captured half a transaction or mixed
// two checkpoints.
func TestOnlineBackupIsConsistentUnderLoad(t *testing.T) {
	r, dbDir, db := setup(t)
	if err := bank.Setup(db, 50); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	var res bank.Result
	var runErr error
	wg.Add(1)
	go func() {
		defer wg.Done()
		res, runErr = bank.Run(ctx, db, 0, 15, nil)
	}()

	var snaps []*Snapshot
	retried := 0
	for i := 0; i < 20; i++ {
		s, err := r.Backup(dbDir, "")
		if err != nil {
			cancel()
			t.Fatalf("backup %d: %v", i, err)
		}
		if s.Stats.Attempts > 1 {
			retried++
		}
		snaps = append(snaps, s)
		time.Sleep(15 * time.Millisecond)
	}
	cancel()
	wg.Wait()
	if runErr != nil {
		t.Fatal(runErr)
	}
	t.Logf("writer: %d transfers, %d checkpoints, %d deferred; %d/20 backups needed a retry",
		res.Transfers, res.Checkpoints, res.CkptErrors, retried)
	if res.Transfers == 0 {
		t.Fatal("writer made no progress")
	}
	for _, s := range snaps {
		to := filepath.Join(t.TempDir(), s.ID)
		if _, err := r.Restore(s.ID, to, RestoreOptions{}); err != nil {
			t.Fatalf("restore %s: %v", s.ID, err)
		}
		if _, _, err := bank.Check(openRestored(t, to)); err != nil {
			t.Fatalf("snapshot %s at LSN %d: %v", s.ID, s.EndLSN, err)
		}
	}
	if v, _ := r.Verify(""); !v.OK {
		t.Fatalf("verify: %+v", v.Problems)
	}
}

// Forces the race the retry loop exists for: data.db copied before a checkpoint,
// wal.log copied after it. The first attempt must be rejected, the second succeed.
func TestBackupRetriesWhenCheckpointRacesTheCopy(t *testing.T) {
	r, dbDir, db := setup(t)
	db.Put("a", []byte("1"))
	staleData, _ := os.ReadFile(filepath.Join(dbDir, minidb.DataFile))
	db.Put("b", []byte("2"))
	db.Checkpoint()
	db.Put("c", []byte("3"))

	real := readPair
	defer func() { readPair = real }()
	calls := 0
	readPair = func(dir string) ([]byte, []byte, error) {
		calls++
		data, wal, err := real(dir)
		if calls == 1 {
			data = staleData // the checkpoint "happened" between the two reads
		}
		return data, wal, err
	}
	s, err := r.Backup(dbDir, "")
	if err != nil {
		t.Fatal(err)
	}
	if s.Stats.Attempts != 2 || s.EndLSN != 3 || s.Keys != 3 {
		t.Fatalf("attempts=%d end=%d keys=%d", s.Stats.Attempts, s.EndLSN, s.Keys)
	}
}

func TestMerkleRootProperties(t *testing.T) {
	a := MerkleRoot([]string{"aa", "bb", "cc"})
	if a != MerkleRoot([]string{"aa", "bb", "cc"}) {
		t.Fatal("not deterministic")
	}
	if a == MerkleRoot([]string{"bb", "aa", "cc"}) || a == MerkleRoot([]string{"aa", "bb"}) {
		t.Fatal("order or length change not reflected in root")
	}
}
