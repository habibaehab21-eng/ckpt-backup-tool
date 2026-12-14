// Package repo is the backup repository: a content-addressed chunk store plus
// one JSON manifest per snapshot.
//
//	<repo>/config.json            format version and chunker parameters
//	<repo>/chunks/ab/abcd...      gzip(chunk), file name = SHA-256 of the raw chunk
//	<repo>/snapshots/<id>.json    manifest: files -> ordered chunk hashes, LSNs, Merkle root
//	<repo>/LOCK                   held while a backup/prune/restore runs
//
// Because chunks are named by their hash, a chunk that already exists is never
// written again. That alone makes every backup after the first incremental.
package repo

import (
	"bytes"
	"compress/gzip"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"ckpt/internal/chunker"
	"ckpt/internal/minidb"
)

const formatVersion = 1

var ErrNotRepo = errors.New("not a ckpt repository (run `ckpt init` first)")

type Repo struct{ Dir string }

type config struct {
	Version int    `json:"version"`
	Created string `json:"created"`
	Chunker string `json:"chunker"`
}

// FileEntry describes one database file inside a snapshot.
type FileEntry struct {
	Name   string   `json:"name"`
	Size   int64    `json:"size"`
	SHA256 string   `json:"sha256"`
	Chunks []string `json:"chunks"`
}

// Stats records what one backup did.
type Stats struct {
	LogicalBytes int64 `json:"logicalBytes"` // size of the database files
	NewChunks    int   `json:"newChunks"`
	ReusedChunks int   `json:"reusedChunks"`
	StoredBytes  int64 `json:"storedBytes"` // compressed bytes actually written
	Attempts     int   `json:"attempts"`    // copy attempts before a consistent pair was read
	DurationMs   int64 `json:"durationMs"`
}

// Snapshot is the manifest written for every backup.
type Snapshot struct {
	ID            string      `json:"id"`
	Parent        string      `json:"parent,omitempty"`
	Time          time.Time   `json:"time"`
	Source        string      `json:"source"`
	Tag           string      `json:"tag,omitempty"`
	CheckpointLSN uint64      `json:"checkpointLSN"`
	EndLSN        uint64      `json:"endLSN"`
	Keys          int         `json:"keys"`
	Files         []FileEntry `json:"files"`
	MerkleRoot    string      `json:"merkleRoot"`
	Stats         Stats       `json:"stats"`
}

// Init creates an empty repository. It refuses a directory that already has files,
// so it can never overwrite someone's data.
func Init(dir string) (*Repo, error) {
	if entries, err := os.ReadDir(dir); err == nil && len(entries) > 0 {
		if _, err := os.Stat(filepath.Join(dir, "config.json")); err == nil {
			return nil, fmt.Errorf("%s is already a ckpt repository", dir)
		}
		return nil, fmt.Errorf("%s is not empty; choose an empty or new directory", dir)
	}
	for _, d := range []string{"chunks", "snapshots"} {
		if err := os.MkdirAll(filepath.Join(dir, d), 0o755); err != nil {
			return nil, err
		}
	}
	b, _ := json.MarshalIndent(config{formatVersion, time.Now().UTC().Format(time.RFC3339),
		fmt.Sprintf("fastcdc min=%d avg=%d max=%d", chunker.MinSize, chunker.AvgSize, chunker.MaxSize)}, "", "  ")
	if err := writeAtomic(filepath.Join(dir, "config.json"), b); err != nil {
		return nil, err
	}
	return &Repo{dir}, nil
}

// Open checks that dir is a repository with a supported format.
func Open(dir string) (*Repo, error) {
	b, err := os.ReadFile(filepath.Join(dir, "config.json"))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", dir, ErrNotRepo)
	}
	var c config
	if err := json.Unmarshal(b, &c); err != nil || c.Version != formatVersion {
		return nil, fmt.Errorf("%s: unsupported or damaged config.json", dir)
	}
	return &Repo{dir}, nil
}

// lock gives one process exclusive use of the repo for writing operations.
func (r *Repo) lock() (func(), error) {
	p := filepath.Join(r.Dir, "LOCK")
	f, err := os.OpenFile(p, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		if os.IsExist(err) {
			// shortcut: no stale-lock detection; the message tells the user what to delete.
			return nil, fmt.Errorf("repository is busy (another backup/prune is running); if none is, delete %s", p)
		}
		return nil, err
	}
	fmt.Fprintf(f, "pid=%d time=%s\n", os.Getpid(), time.Now().Format(time.RFC3339))
	f.Close()
	return func() { os.Remove(p) }, nil
}

// ---------- backup ----------

// MaxAttempts bounds the optimistic copy loop in Backup.
const MaxAttempts = 8

// Backup takes a consistent online snapshot of the minidb database in dbDir.
//
// The writer is never stopped. Consistency comes from the database format:
//  1. copy data.db (it is only replaced by atomic rename, so the copy is one whole version)
//  2. copy wal.log (append-only; a half-written last record fails its CRC and is cut)
//  3. ValidatePair: if the WAL does not start right after data.db's checkpoint LSN,
//     a checkpoint ran between steps 1 and 2. Back off and retry (optimistic concurrency,
//     the same idea as a seqlock).
//
// The result restores to exactly the state after transaction EndLSN.
func (r *Repo) Backup(dbDir, tag string) (*Snapshot, error) {
	start := time.Now()
	if fi, err := os.Stat(filepath.Join(dbDir, minidb.DataFile)); err != nil || fi.IsDir() {
		return nil, fmt.Errorf("%s is not a minidb database (no %s)", dbDir, minidb.DataFile)
	}
	unlock, err := r.lock()
	if err != nil {
		return nil, err
	}
	defer unlock()

	var data, wal []byte
	var ckpt, end uint64
	var keys, attempt int
	for attempt = 1; ; attempt++ {
		data, wal, err = readPair(dbDir)
		if err == nil {
			var walLen int
			ckpt, end, keys, walLen, err = minidb.ValidatePair(data, wal)
			if err == nil {
				wal = wal[:walLen] // drop a torn tail that a concurrent append left behind
				break
			}
		}
		var gap *minidb.GapError
		retryable := errors.As(err, &gap) || errors.Is(err, minidb.ErrCorrupt) || isSharingViolation(err)
		if !retryable || attempt >= MaxAttempts {
			return nil, fmt.Errorf("could not read a consistent copy after %d attempt(s): %w", attempt, err)
		}
		time.Sleep(time.Duration(attempt*attempt) * 5 * time.Millisecond) // quadratic backoff
	}

	snap := &Snapshot{
		ID: newID(), Time: time.Now().UTC(), Tag: tag,
		CheckpointLSN: ckpt, EndLSN: end, Keys: keys,
	}
	snap.Source, _ = filepath.Abs(dbDir)
	if prev, _ := r.List(); len(prev) > 0 {
		for i := len(prev) - 1; i >= 0; i-- {
			if prev[i].Source == snap.Source {
				snap.Parent = prev[i].ID
				break
			}
		}
	}
	var leaves []string
	for _, f := range []struct {
		name string
		b    []byte
	}{{minidb.DataFile, data}, {minidb.WALFile, wal}} {
		fe, err := r.storeFile(f.name, f.b, &snap.Stats)
		if err != nil {
			return nil, err
		}
		snap.Files = append(snap.Files, fe)
		leaves = append(leaves, fe.Chunks...)
	}
	snap.MerkleRoot = MerkleRoot(leaves)
	snap.Stats.Attempts = attempt
	snap.Stats.DurationMs = time.Since(start).Milliseconds()
	b, _ := json.MarshalIndent(snap, "", "  ")
	// The manifest is written last: until it exists the snapshot does not exist, so a
	// crash mid-backup leaves only unreferenced chunks that the next prune removes.
	if err := writeAtomic(r.snapPath(snap.ID), b); err != nil {
		return nil, err
	}
	return snap, nil
}

// readPair is a variable only so a test can inject a checkpoint race deterministically.
var readPair = func(dir string) (data, wal []byte, err error) {
	if data, err = os.ReadFile(filepath.Join(dir, minidb.DataFile)); err != nil {
		return nil, nil, err
	}
	wal, err = os.ReadFile(filepath.Join(dir, minidb.WALFile))
	return data, wal, err
}

// isSharingViolation is true for transient Windows errors seen while the database
// renames a file during checkpoint.
func isSharingViolation(err error) bool {
	if err == nil {
		return false
	}
	s := err.Error()
	return errors.Is(err, os.ErrNotExist) || strings.Contains(s, "being used by another process") || strings.Contains(s, "Access is denied")
}

func (r *Repo) storeFile(name string, b []byte, st *Stats) (FileEntry, error) {
	sum := sha256.Sum256(b)
	fe := FileEntry{Name: name, Size: int64(len(b)), SHA256: hex.EncodeToString(sum[:])}
	st.LogicalBytes += int64(len(b))
	for _, c := range chunker.Split(b) {
		h := sha256.Sum256(c)
		id := hex.EncodeToString(h[:])
		fe.Chunks = append(fe.Chunks, id)
		p := r.chunkPath(id)
		if _, err := os.Stat(p); err == nil {
			st.ReusedChunks++
			continue
		}
		var z bytes.Buffer
		zw := gzip.NewWriter(&z)
		zw.Write(c)
		zw.Close()
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			return fe, err
		}
		if err := writeAtomic(p, z.Bytes()); err != nil {
			return fe, err
		}
		st.NewChunks++
		st.StoredBytes += int64(z.Len())
	}
	return fe, nil
}

// ---------- read side ----------

// List returns all snapshots, oldest first. Damaged manifests are skipped and
// reported by Verify, so one bad file does not hide every other backup.
func (r *Repo) List() ([]*Snapshot, error) {
	entries, err := os.ReadDir(filepath.Join(r.Dir, "snapshots"))
	if err != nil {
		return nil, err
	}
	var out []*Snapshot
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		if s, err := r.Load(strings.TrimSuffix(e.Name(), ".json")); err == nil {
			out = append(out, s)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Time.Before(out[j].Time) })
	return out, nil
}

// Load reads one manifest. "latest" selects the newest snapshot; a unique ID prefix also works.
func (r *Repo) Load(id string) (*Snapshot, error) {
	if id == "" {
		return nil, errors.New("snapshot id is required")
	}
	if id == "latest" {
		all, err := r.List()
		if err != nil {
			return nil, err
		}
		if len(all) == 0 {
			return nil, errors.New("repository has no snapshots yet")
		}
		return all[len(all)-1], nil
	}
	if strings.ContainsAny(id, `/\.`) {
		return nil, fmt.Errorf("invalid snapshot id %q", id)
	}
	b, err := os.ReadFile(r.snapPath(id))
	if os.IsNotExist(err) {
		matches, _ := filepath.Glob(filepath.Join(r.Dir, "snapshots", id+"*.json"))
		if len(matches) != 1 {
			return nil, fmt.Errorf("snapshot %q not found (%d matches)", id, len(matches))
		}
		b, err = os.ReadFile(matches[0])
	}
	if err != nil {
		return nil, err
	}
	var s Snapshot
	if err := json.Unmarshal(b, &s); err != nil {
		return nil, fmt.Errorf("snapshot %s: damaged manifest: %w", id, err)
	}
	return &s, nil
}

// readChunk loads, decompresses and hash-checks one chunk.
func (r *Repo) readChunk(id string) ([]byte, error) {
	z, err := os.ReadFile(r.chunkPath(id))
	if err != nil {
		return nil, fmt.Errorf("chunk %s missing: %w", id[:12], err)
	}
	zr, err := gzip.NewReader(bytes.NewReader(z))
	if err != nil {
		return nil, fmt.Errorf("chunk %s: bad compression: %w", id[:12], err)
	}
	b, err := io.ReadAll(io.LimitReader(zr, chunker.MaxSize+1))
	if err != nil {
		return nil, fmt.Errorf("chunk %s: bad compression: %w", id[:12], err)
	}
	h := sha256.Sum256(b)
	if hex.EncodeToString(h[:]) != id {
		return nil, fmt.Errorf("chunk %s: content hash mismatch (bit rot or tampering)", id[:12])
	}
	return b, nil
}

// assemble rebuilds every file of a snapshot in memory and checks whole-file hashes.
func (r *Repo) assemble(s *Snapshot) (map[string][]byte, error) {
	out := map[string][]byte{}
	for _, f := range s.Files {
		buf := make([]byte, 0, f.Size)
		for _, c := range f.Chunks {
			b, err := r.readChunk(c)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", f.Name, err)
			}
			buf = append(buf, b...)
		}
		h := sha256.Sum256(buf)
		if int64(len(buf)) != f.Size || hex.EncodeToString(h[:]) != f.SHA256 {
			return nil, fmt.Errorf("%s: reassembled file does not match its recorded SHA-256", f.Name)
		}
		out[f.Name] = buf
	}
	return out, nil
}

// ---------- restore ----------

// RestoreOptions controls Restore. UpToLSN = 0 restores the whole snapshot.
type RestoreOptions struct {
	UpToLSN uint64
	Force   bool // move an existing non-empty target aside instead of failing
}

// RestoreResult reports what was restored.
type RestoreResult struct {
	Target   string `json:"target"`
	LSN      uint64 `json:"lsn"`
	Keys     int    `json:"keys"`
	MovedOld string `json:"movedOld,omitempty"`
}

// Restore rebuilds the database into target. Every chunk is verified before
// anything is written; files are staged in target+".restore-tmp" and the directory
// is renamed into place only after the restored database opens cleanly.
func (r *Repo) Restore(id, target string, opt RestoreOptions) (*RestoreResult, error) {
	if target == "" {
		return nil, errors.New("restore target directory is required")
	}
	s, err := r.Load(id)
	if err != nil {
		return nil, err
	}
	files, err := r.assemble(s)
	if err != nil {
		return nil, fmt.Errorf("snapshot %s is damaged, nothing was restored: %w", s.ID, err)
	}
	lsn := s.EndLSN
	if opt.UpToLSN != 0 {
		if opt.UpToLSN < s.CheckpointLSN || opt.UpToLSN > s.EndLSN {
			return nil, fmt.Errorf("snapshot %s can restore LSN %d..%d only; pick another snapshot for LSN %d",
				s.ID, s.CheckpointLSN, s.EndLSN, opt.UpToLSN)
		}
		if files[minidb.WALFile], err = minidb.TruncateWAL(files[minidb.WALFile], opt.UpToLSN); err != nil {
			return nil, err
		}
		lsn = opt.UpToLSN
	}

	res := &RestoreResult{Target: target, LSN: lsn}
	if entries, err := os.ReadDir(target); err == nil && len(entries) > 0 {
		if !opt.Force {
			return nil, fmt.Errorf("target %s is not empty (use force to move it aside)", target)
		}
		res.MovedOld = fmt.Sprintf("%s.old-%s", strings.TrimRight(target, `/\`), time.Now().Format("20060102-150405"))
	}
	stage := strings.TrimRight(target, `/\`) + ".restore-tmp"
	os.RemoveAll(stage)
	if err := os.MkdirAll(stage, 0o755); err != nil {
		return nil, err
	}
	for name, b := range files {
		if err := writeAtomic(filepath.Join(stage, name), b); err != nil {
			os.RemoveAll(stage)
			return nil, err
		}
	}
	// Prove the staged copy is a working database before it replaces anything.
	db, err := minidb.Open(stage)
	if err != nil {
		os.RemoveAll(stage)
		return nil, fmt.Errorf("restored database failed to open: %w", err)
	}
	st := db.Stats()
	db.Close()
	if st.LastLSN != lsn {
		os.RemoveAll(stage)
		return nil, fmt.Errorf("restored database is at LSN %d, expected %d", st.LastLSN, lsn)
	}
	res.Keys = st.Keys

	if res.MovedOld != "" {
		if err := os.Rename(target, res.MovedOld); err != nil {
			os.RemoveAll(stage)
			return nil, fmt.Errorf("could not move existing target aside: %w", err)
		}
	} else {
		os.Remove(target) // empty dir (or absent); Rename needs the name free
	}
	if err := os.Rename(stage, target); err != nil {
		return nil, err
	}
	return res, nil
}

// ---------- verify ----------

// Problem is one integrity failure found by Verify.
type Problem struct {
	Snapshot string `json:"snapshot"`
	Error    string `json:"error"`
}

// VerifyReport is the result of Verify.
type VerifyReport struct {
	Snapshots     int       `json:"snapshots"`
	ChunksChecked int       `json:"chunksChecked"`
	Problems      []Problem `json:"problems"`
	OK            bool      `json:"ok"`
}

// Verify checks snapshot id (or all snapshots when id is empty) at four levels:
// every chunk's SHA-256, every file's SHA-256, the Merkle root over the chunk
// list, and finally that data.db + wal.log decode into a consistent database at
// the recorded LSN with every page CRC valid.
func (r *Repo) Verify(id string) (*VerifyReport, error) {
	var snaps []*Snapshot
	if id == "" {
		var err error
		if snaps, err = r.List(); err != nil {
			return nil, err
		}
		// manifests that List skipped because they do not parse are problems too
		entries, _ := os.ReadDir(filepath.Join(r.Dir, "snapshots"))
		rep := &VerifyReport{}
		for _, e := range entries {
			if n := strings.TrimSuffix(e.Name(), ".json"); n != e.Name() {
				if _, err := r.Load(n); err != nil {
					rep.Problems = append(rep.Problems, Problem{n, err.Error()})
				}
			}
		}
		return r.verifyList(snaps, rep), nil
	}
	s, err := r.Load(id)
	if err != nil {
		return nil, err
	}
	return r.verifyList([]*Snapshot{s}, &VerifyReport{}), nil
}

func (r *Repo) verifyList(snaps []*Snapshot, rep *VerifyReport) *VerifyReport {
	seen := map[string]error{}
	for _, s := range snaps {
		rep.Snapshots++
		var leaves []string
		bad := false
		for _, f := range s.Files {
			for _, c := range f.Chunks {
				leaves = append(leaves, c)
				err, done := seen[c]
				if !done {
					_, err = r.readChunk(c)
					seen[c] = err
					rep.ChunksChecked++
				}
				if err != nil {
					rep.Problems = append(rep.Problems, Problem{s.ID, f.Name + ": " + err.Error()})
					bad = true
				}
			}
		}
		if MerkleRoot(leaves) != s.MerkleRoot {
			rep.Problems = append(rep.Problems, Problem{s.ID, "Merkle root mismatch: manifest chunk list was altered"})
			continue
		}
		if bad {
			continue
		}
		files, err := r.assemble(s)
		if err != nil {
			rep.Problems = append(rep.Problems, Problem{s.ID, err.Error()})
			continue
		}
		ckpt, end, _, _, err := minidb.ValidatePair(files[minidb.DataFile], files[minidb.WALFile])
		if err != nil {
			rep.Problems = append(rep.Problems, Problem{s.ID, "database check: " + err.Error()})
		} else if ckpt != s.CheckpointLSN || end != s.EndLSN {
			rep.Problems = append(rep.Problems, Problem{s.ID, fmt.Sprintf("database decodes to LSN %d..%d, manifest says %d..%d", ckpt, end, s.CheckpointLSN, s.EndLSN)})
		}
	}
	rep.OK = len(rep.Problems) == 0
	return rep
}

// ---------- prune + garbage collection ----------

// PruneReport is the result of Prune.
type PruneReport struct {
	Removed       []string `json:"removed"`
	Kept          int      `json:"kept"`
	ChunksDeleted int      `json:"chunksDeleted"`
	BytesFreed    int64    `json:"bytesFreed"`
	DryRun        bool     `json:"dryRun"`
}

// Prune keeps the newest keepLast snapshots, deletes the rest, then garbage-collects
// chunks with mark-and-sweep: mark every chunk referenced by a surviving manifest,
// sweep every chunk file that is not marked. Manifests go first, so a crash in the
// middle only leaves extra chunks, never a snapshot pointing at a deleted chunk.
func (r *Repo) Prune(keepLast int, dryRun bool) (*PruneReport, error) {
	if keepLast < 1 {
		return nil, errors.New("keep must be at least 1")
	}
	unlock, err := r.lock()
	if err != nil {
		return nil, err
	}
	defer unlock()
	all, err := r.List()
	if err != nil {
		return nil, err
	}
	rep := &PruneReport{DryRun: dryRun}
	cut := max(0, len(all)-keepLast)
	for _, s := range all[:cut] {
		rep.Removed = append(rep.Removed, s.ID)
		if !dryRun {
			if err := os.Remove(r.snapPath(s.ID)); err != nil {
				return nil, err
			}
		}
	}
	rep.Kept = len(all) - cut

	marked := map[string]bool{}
	for _, s := range all[cut:] {
		for _, f := range s.Files {
			for _, c := range f.Chunks {
				marked[c] = true
			}
		}
	}
	err = filepath.WalkDir(filepath.Join(r.Dir, "chunks"), func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		if marked[d.Name()] {
			return nil
		}
		if info, err := d.Info(); err == nil {
			rep.BytesFreed += info.Size()
		}
		rep.ChunksDeleted++
		if dryRun {
			return nil
		}
		return os.Remove(p)
	})
	return rep, err
}

// RepoStats summarises space use and the deduplication ratio.
type RepoStats struct {
	Snapshots    int     `json:"snapshots"`
	Chunks       int     `json:"chunks"`
	StoredBytes  int64   `json:"storedBytes"`
	LogicalBytes int64   `json:"logicalBytes"`
	Ratio        float64 `json:"ratio"` // logical / stored
}

func (r *Repo) Stats() (*RepoStats, error) {
	all, err := r.List()
	if err != nil {
		return nil, err
	}
	st := &RepoStats{Snapshots: len(all)}
	for _, s := range all {
		st.LogicalBytes += s.Stats.LogicalBytes
	}
	filepath.WalkDir(filepath.Join(r.Dir, "chunks"), func(p string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			if info, err := d.Info(); err == nil {
				st.Chunks++
				st.StoredBytes += info.Size()
			}
		}
		return nil
	})
	if st.StoredBytes > 0 {
		st.Ratio = float64(st.LogicalBytes) / float64(st.StoredBytes)
	}
	return st, nil
}

// ---------- Merkle tree ----------

// MerkleRoot hashes the ordered chunk list into one root. Leaves are prefixed with
// 0x00 and inner nodes with 0x01 (RFC 6962 style) so a leaf can never be passed
// off as an inner node. An odd node is promoted unchanged to the next level.
func MerkleRoot(chunkIDs []string) string {
	if len(chunkIDs) == 0 {
		h := sha256.Sum256(nil)
		return hex.EncodeToString(h[:])
	}
	level := make([][]byte, len(chunkIDs))
	for i, id := range chunkIDs {
		h := sha256.Sum256(append([]byte{0}, id...))
		level[i] = h[:]
	}
	for len(level) > 1 {
		var next [][]byte
		for i := 0; i < len(level); i += 2 {
			if i+1 == len(level) {
				next = append(next, level[i])
				continue
			}
			h := sha256.Sum256(append(append([]byte{1}, level[i]...), level[i+1]...))
			next = append(next, h[:])
		}
		level = next
	}
	return hex.EncodeToString(level[0])
}

// ---------- helpers ----------

func (r *Repo) chunkPath(id string) string { return filepath.Join(r.Dir, "chunks", id[:2], id) }
func (r *Repo) snapPath(id string) string  { return filepath.Join(r.Dir, "snapshots", id+".json") }

func newID() string {
	var b [3]byte
	rand.Read(b[:])
	return time.Now().UTC().Format("20060102-150405") + "-" + hex.EncodeToString(b[:])
}

func writeAtomic(path string, b []byte) error {
	tmp := path + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	_, err = f.Write(b)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp, path)
	}
	if err != nil {
		os.Remove(tmp)
		return err
	}
	minidb.SyncDir(filepath.Dir(path))
	return nil
}
