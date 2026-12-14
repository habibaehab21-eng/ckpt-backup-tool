// Package minidb is the small file-backed key-value database that ckpt backs up.
//
// On disk a database is a directory with three files:
//
//	data.db  checkpoint image: fixed 4 KiB pages, each with its own CRC-32C.
//	         Page 0 is the header (checkpoint LSN, page count, record count);
//	         pages 1..n hold whole records in key order, cut at content-defined
//	         boundaries (see pageBreakAfter).
//	wal.log  write-ahead log: every committed transaction is appended here and
//	         fsync'ed before Commit returns. Each record carries its LSN and a CRC.
//	LOCK     present while a process has the database open for writing.
//
// Recovery = load data.db, then replay WAL records whose LSN > checkpoint LSN,
// stopping at the first torn/corrupt record (a crash in the middle of an append).
//
// Checkpoint = write a new data.db next to the old one, fsync, atomic rename,
// then start a fresh WAL whose base LSN = checkpoint LSN + 1. Because data.db is
// only ever replaced by rename and the WAL is append-only, a reader that copies
// data.db and then wal.log always gets a consistent prefix of history, unless a
// checkpoint ran between the two reads, which is detectable (see ValidatePair).
package minidb

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
)

const (
	PageSize    = 4096
	pageHdrSize = 16 // magic(4) reserved(4) payloadLen(4) crc(4)
	PagePayload = PageSize - pageHdrSize
	walHdrSize  = 16 // magic(4) version(4) baseLSN(8)
	recHdrSize  = 8  // length(4) crc(4)
	tombstone   = 0xFFFFFFFF
	maxRecord   = 64 << 20 // sanity cap so a corrupt length field cannot make us allocate GBs

	DataFile = "data.db"
	WALFile  = "wal.log"
	LockFile = "LOCK"
)

var (
	pageMagic = []byte("MDBP")
	dataMagic = []byte("MINIDB01")
	walMagic  = []byte("MWAL")
	castag    = crc32.MakeTable(crc32.Castagnoli)

	ErrCorrupt = errors.New("minidb: corrupt data")
	ErrLocked  = errors.New("minidb: database is locked by another process")
	ErrClosed  = errors.New("minidb: database is closed")
)

// Op is one write inside a transaction. Delete=true removes Key.
type Op struct {
	Key    string
	Value  []byte
	Delete bool
}

// DB is a single-writer database. All methods are safe for concurrent use by goroutines.
type DB struct {
	mu      sync.Mutex
	dir     string
	data    map[string][]byte
	ckptLSN uint64 // LSN covered by data.db
	lastLSN uint64 // LSN of the last committed transaction
	wal     *os.File
	walSize int64
	closed  bool
}

// Open opens (or creates) the database in dir and runs crash recovery.
func Open(dir string) (*DB, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	// O_EXCL makes lock creation atomic: two writers on one directory would corrupt the WAL.
	lf, err := os.OpenFile(filepath.Join(dir, LockFile), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		if os.IsExist(err) {
			// shortcut: no stale-lock detection; after a crash the user deletes LOCK by hand (error says so).
			return nil, fmt.Errorf("%w (%s exists; delete it only if no process is using the database)", ErrLocked, filepath.Join(dir, LockFile))
		}
		return nil, err
	}
	fmt.Fprintf(lf, "pid=%d\n", os.Getpid())
	lf.Close()

	db := &DB{dir: dir, data: map[string][]byte{}}
	if err := db.recover(); err != nil {
		os.Remove(filepath.Join(dir, LockFile))
		return nil, err
	}
	return db, nil
}

func (db *DB) recover() error {
	raw, err := os.ReadFile(filepath.Join(db.dir, DataFile))
	switch {
	case os.IsNotExist(err):
		// fresh database: write an empty checkpoint so the directory is always a valid pair
		if err := writeFileAtomic(filepath.Join(db.dir, DataFile), EncodeData(nil, 0)); err != nil {
			return err
		}
	case err != nil:
		return err
	default:
		ckpt, data, err := DecodeData(raw)
		if err != nil {
			return fmt.Errorf("%s: %w", DataFile, err)
		}
		db.data, db.ckptLSN = data, ckpt
	}
	db.lastLSN = db.ckptLSN

	walPath := filepath.Join(db.dir, WALFile)
	raw, err = os.ReadFile(walPath)
	if os.IsNotExist(err) {
		return db.resetWAL(db.ckptLSN + 1)
	}
	if err != nil {
		return err
	}
	scan, err := ScanWAL(raw)
	if err != nil {
		return fmt.Errorf("%s: %w", WALFile, err)
	}
	if scan.BaseLSN > db.ckptLSN+1 {
		return fmt.Errorf("%w: WAL starts at LSN %d but checkpoint only covers %d (missing log)", ErrCorrupt, scan.BaseLSN, db.ckptLSN)
	}
	for _, tx := range scan.Txns {
		if tx.LSN <= db.ckptLSN {
			continue // already folded into data.db by a checkpoint that crashed before resetting the WAL
		}
		apply(db.data, tx.Ops)
		db.lastLSN = tx.LSN
	}
	// Cut a torn tail so new appends start on a record boundary.
	if scan.ValidLen < len(raw) {
		if err := os.Truncate(walPath, int64(scan.ValidLen)); err != nil {
			return err
		}
	}
	db.wal, err = os.OpenFile(walPath, os.O_WRONLY|os.O_APPEND, 0o644)
	db.walSize = int64(scan.ValidLen)
	return err
}

// Commit atomically applies ops as one transaction and returns its LSN.
// The WAL record is fsync'ed before the in-memory state changes.
func (db *DB) Commit(ops []Op) (uint64, error) {
	if len(ops) == 0 {
		return 0, errors.New("minidb: empty transaction")
	}
	for _, op := range ops {
		if op.Key == "" {
			return 0, errors.New("minidb: empty key")
		}
		if len(op.Key)+len(op.Value) > MaxRecordSize {
			return 0, fmt.Errorf("minidb: key+value is %d bytes, limit is %d", len(op.Key)+len(op.Value), MaxRecordSize)
		}
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return 0, ErrClosed
	}
	lsn := db.lastLSN + 1
	rec := EncodeRecord(lsn, ops)
	if _, err := db.wal.Write(rec); err != nil {
		return 0, err
	}
	if err := db.wal.Sync(); err != nil {
		return 0, err
	}
	db.walSize += int64(len(rec))
	apply(db.data, ops)
	db.lastLSN = lsn
	return lsn, nil
}

func (db *DB) Put(key string, val []byte) (uint64, error) {
	return db.Commit([]Op{{Key: key, Value: val}})
}

func (db *DB) Delete(key string) (uint64, error) {
	return db.Commit([]Op{{Key: key, Delete: true}})
}

func (db *DB) Get(key string) ([]byte, bool) {
	db.mu.Lock()
	defer db.mu.Unlock()
	v, ok := db.data[key]
	return bytes.Clone(v), ok
}

// Snapshot returns a copy of all key/value pairs.
func (db *DB) Snapshot() map[string][]byte {
	db.mu.Lock()
	defer db.mu.Unlock()
	out := make(map[string][]byte, len(db.data))
	for k, v := range db.data {
		out[k] = bytes.Clone(v)
	}
	return out
}

// Stats is a point-in-time summary used by the CLI and GUI.
type Stats struct {
	Keys          int    `json:"keys"`
	LastLSN       uint64 `json:"lastLSN"`
	CheckpointLSN uint64 `json:"checkpointLSN"`
	WALBytes      int64  `json:"walBytes"`
}

func (db *DB) Stats() Stats {
	db.mu.Lock()
	defer db.mu.Unlock()
	return Stats{len(db.data), db.lastLSN, db.ckptLSN, db.walSize}
}

// Checkpoint folds the WAL into data.db and starts an empty WAL.
// If any step fails the old files are still a valid pair, so no data is lost.
func (db *DB) Checkpoint() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return ErrClosed
	}
	if err := writeFileAtomic(filepath.Join(db.dir, DataFile), EncodeData(db.data, db.lastLSN)); err != nil {
		return fmt.Errorf("checkpoint: %w", err)
	}
	db.ckptLSN = db.lastLSN
	// Windows cannot rename over a file we hold open, so close the WAL first.
	db.wal.Close()
	if err := db.resetWAL(db.lastLSN + 1); err != nil {
		// data.db already holds everything; reopen the old WAL so commits continue.
		var err2 error
		db.wal, err2 = os.OpenFile(filepath.Join(db.dir, WALFile), os.O_WRONLY|os.O_APPEND, 0o644)
		return errors.Join(fmt.Errorf("checkpoint: reset wal: %w", err), err2)
	}
	return nil
}

func (db *DB) resetWAL(base uint64) error {
	path := filepath.Join(db.dir, WALFile)
	if err := writeFileAtomic(path, walHeader(base)); err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	db.wal, db.walSize = f, walHdrSize
	return nil
}

// Close releases the WAL handle and the LOCK file.
func (db *DB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return nil
	}
	db.closed = true
	err := db.wal.Close()
	return errors.Join(err, os.Remove(filepath.Join(db.dir, LockFile)))
}

func apply(m map[string][]byte, ops []Op) {
	for _, op := range ops {
		if op.Delete {
			delete(m, op.Key)
		} else {
			m[op.Key] = bytes.Clone(op.Value)
		}
	}
}

// ---------- data.db encoding ----------

// MaxRecordSize is the largest key+value that fits in one page (records never span pages).
// shortcut: no overflow pages, so values are limited to about 4 KiB; add overflow chains if bigger values are needed.
const MaxRecordSize = PagePayload - 8

// pageBreakAfter decides content-defined page boundaries: a page ends after any key
// whose CRC has its low 5 bits zero (about 1 key in 32), or when the next record
// would not fit. Because boundaries depend on keys, not offsets, editing or
// inserting one record changes only the page(s) around it; the layout resyncs at
// the next boundary key. That keeps unchanged pages byte-identical between
// checkpoints, which is what lets the backup deduplicate them.
func pageBreakAfter(key string) bool { return crc32.Checksum([]byte(key), castag)&31 == 0 }

// EncodeData serialises the whole map into checksummed pages. Keys are sorted so
// identical content always produces identical bytes.
func EncodeData(m map[string][]byte, ckptLSN uint64) []byte {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var pages [][]byte
	var cur []byte
	for _, k := range keys {
		if len(cur)+8+len(k)+len(m[k]) > PagePayload {
			pages, cur = append(pages, cur), nil
		}
		cur = binary.LittleEndian.AppendUint32(cur, uint32(len(k)))
		cur = binary.LittleEndian.AppendUint32(cur, uint32(len(m[k])))
		cur = append(cur, k...)
		cur = append(cur, m[k]...)
		if pageBreakAfter(k) {
			pages, cur = append(pages, cur), nil
		}
	}
	if len(cur) > 0 {
		pages = append(pages, cur)
	}
	hdr := append([]byte{}, dataMagic...)
	hdr = binary.LittleEndian.AppendUint64(hdr, ckptLSN)
	hdr = binary.LittleEndian.AppendUint32(hdr, uint32(1+len(pages)))
	hdr = binary.LittleEndian.AppendUint32(hdr, uint32(len(keys)))

	out := make([]byte, 0, (1+len(pages))*PageSize)
	out = appendPage(out, hdr)
	for _, p := range pages {
		out = appendPage(out, p)
	}
	return out
}

// Page layout: magic(4) reserved(4) payloadLen(4) crc(4) payload.
// There is deliberately no page number: inserting a page must not renumber
// (and so change the bytes of) every page after it.
func appendPage(out []byte, payload []byte) []byte {
	page := make([]byte, PageSize)
	copy(page, pageMagic)
	binary.LittleEndian.PutUint32(page[8:], uint32(len(payload)))
	copy(page[pageHdrSize:], payload)
	// CRC covers the header fields (bytes 0..12) plus the payload, so a truncated
	// or garbled header is caught, not just flipped payload bits.
	crc := crc32.Update(crc32.Checksum(page[:12], castag), castag, payload)
	binary.LittleEndian.PutUint32(page[12:], crc)
	return append(out, page...)
}

// VerifyPages checks every page header and CRC; it returns the number of good pages.
func VerifyPages(raw []byte) (int, error) {
	if len(raw) == 0 || len(raw)%PageSize != 0 {
		return 0, fmt.Errorf("%w: size %d is not a whole number of %d-byte pages", ErrCorrupt, len(raw), PageSize)
	}
	n := len(raw) / PageSize
	for i := 0; i < n; i++ {
		p := raw[i*PageSize : (i+1)*PageSize]
		plen := binary.LittleEndian.Uint32(p[8:])
		if !bytes.Equal(p[:4], pageMagic) || plen > PagePayload {
			return i, fmt.Errorf("%w: page %d has a bad header", ErrCorrupt, i)
		}
		want := binary.LittleEndian.Uint32(p[12:])
		got := crc32.Update(crc32.Checksum(p[:12], castag), castag, p[pageHdrSize:pageHdrSize+plen])
		if want != got {
			return i, fmt.Errorf("%w: page %d checksum mismatch (stored %08x, computed %08x)", ErrCorrupt, i, want, got)
		}
	}
	return n, nil
}

// DecodeData validates every page and rebuilds the map. It returns the checkpoint LSN.
func DecodeData(raw []byte) (uint64, map[string][]byte, error) {
	n, err := VerifyPages(raw)
	if err != nil {
		return 0, nil, err
	}
	payload := func(i int) []byte {
		p := raw[i*PageSize:]
		return p[pageHdrSize : pageHdrSize+binary.LittleEndian.Uint32(p[8:])]
	}
	hdr := payload(0)
	if len(hdr) < 24 || !bytes.Equal(hdr[:8], dataMagic) {
		return 0, nil, fmt.Errorf("%w: bad data header", ErrCorrupt)
	}
	ckpt := binary.LittleEndian.Uint64(hdr[8:])
	pages := int(binary.LittleEndian.Uint32(hdr[16:]))
	count := int(binary.LittleEndian.Uint32(hdr[20:]))
	if pages != n {
		return 0, nil, fmt.Errorf("%w: header says %d pages, file has %d", ErrCorrupt, pages, n)
	}
	m := make(map[string][]byte, count)
	for i := 1; i < n; i++ {
		p := payload(i)
		for off := 0; off < len(p); {
			if off+8 > len(p) {
				return 0, nil, fmt.Errorf("%w: truncated record in page %d", ErrCorrupt, i)
			}
			kl := int(binary.LittleEndian.Uint32(p[off:]))
			vl := int(binary.LittleEndian.Uint32(p[off+4:]))
			off += 8
			if kl > len(p)-off || vl > len(p)-off-kl {
				return 0, nil, fmt.Errorf("%w: record overruns page %d", ErrCorrupt, i)
			}
			m[string(p[off:off+kl])] = bytes.Clone(p[off+kl : off+kl+vl])
			off += kl + vl
		}
	}
	if len(m) != count {
		return 0, nil, fmt.Errorf("%w: header says %d records, found %d", ErrCorrupt, count, len(m))
	}
	return ckpt, m, nil
}

// ---------- wal.log encoding ----------

func walHeader(base uint64) []byte {
	h := append([]byte{}, walMagic...)
	h = binary.LittleEndian.AppendUint32(h, 1)
	return binary.LittleEndian.AppendUint64(h, base)
}

// EncodeRecord builds one WAL record: [len][crc][lsn][nOps]{[klen][vlen][key][val]}.
func EncodeRecord(lsn uint64, ops []Op) []byte {
	body := binary.LittleEndian.AppendUint64(nil, lsn)
	body = binary.LittleEndian.AppendUint32(body, uint32(len(ops)))
	for _, op := range ops {
		vl := uint32(len(op.Value))
		if op.Delete {
			vl = tombstone
		}
		body = binary.LittleEndian.AppendUint32(body, uint32(len(op.Key)))
		body = binary.LittleEndian.AppendUint32(body, vl)
		body = append(body, op.Key...)
		if !op.Delete {
			body = append(body, op.Value...)
		}
	}
	rec := binary.LittleEndian.AppendUint32(nil, uint32(len(body)))
	rec = binary.LittleEndian.AppendUint32(rec, crc32.Checksum(body, castag))
	return append(rec, body...)
}

// Txn is one decoded WAL record.
type Txn struct {
	LSN    uint64
	Ops    []Op
	Offset int // byte offset of the record in wal.log
	End    int // offset just past the record
}

// WALScan is the result of reading a WAL image.
type WALScan struct {
	BaseLSN  uint64
	Txns     []Txn
	ValidLen int    // bytes up to the end of the last good record
	LastLSN  uint64 // LSN of the last good record (BaseLSN-1 if none)
	TornTail bool   // true if bytes after ValidLen were ignored
}

// ScanWAL reads records until the first incomplete, corrupt or out-of-sequence one.
// That is the classic WAL recovery rule: everything after the first bad record is
// treated as never written, because a crash can only tear the tail.
func ScanWAL(raw []byte) (WALScan, error) {
	if len(raw) < walHdrSize || !bytes.Equal(raw[:4], walMagic) {
		return WALScan{}, fmt.Errorf("%w: bad WAL header", ErrCorrupt)
	}
	s := WALScan{BaseLSN: binary.LittleEndian.Uint64(raw[8:]), ValidLen: walHdrSize}
	if s.BaseLSN == 0 {
		return WALScan{}, fmt.Errorf("%w: WAL base LSN is 0", ErrCorrupt)
	}
	s.LastLSN = s.BaseLSN - 1
	off := walHdrSize
	for off < len(raw) {
		if off+recHdrSize > len(raw) {
			break
		}
		n := int(binary.LittleEndian.Uint32(raw[off:]))
		if n < 12 || n > maxRecord || off+recHdrSize+n > len(raw) {
			break
		}
		body := raw[off+recHdrSize : off+recHdrSize+n]
		if crc32.Checksum(body, castag) != binary.LittleEndian.Uint32(raw[off+4:]) {
			break
		}
		lsn := binary.LittleEndian.Uint64(body)
		if lsn != s.LastLSN+1 {
			break
		}
		ops, ok := decodeOps(body[8:])
		if !ok {
			break
		}
		end := off + recHdrSize + n
		s.Txns = append(s.Txns, Txn{LSN: lsn, Ops: ops, Offset: off, End: end})
		s.LastLSN, s.ValidLen, off = lsn, end, end
	}
	s.TornTail = s.ValidLen < len(raw)
	return s, nil
}

func decodeOps(b []byte) ([]Op, bool) {
	if len(b) < 4 {
		return nil, false
	}
	n := int(binary.LittleEndian.Uint32(b))
	b = b[4:]
	ops := make([]Op, 0, min(n, 1024))
	for i := 0; i < n; i++ {
		if len(b) < 8 {
			return nil, false
		}
		kl, vl := binary.LittleEndian.Uint32(b), binary.LittleEndian.Uint32(b[4:])
		b = b[8:]
		if uint64(kl) > uint64(len(b)) {
			return nil, false
		}
		op := Op{Key: string(b[:kl])}
		b = b[kl:]
		if vl == tombstone {
			op.Delete = true
		} else {
			if uint64(vl) > uint64(len(b)) {
				return nil, false
			}
			op.Value = bytes.Clone(b[:vl])
			b = b[vl:]
		}
		ops = append(ops, op)
	}
	return ops, len(b) == 0
}

// TruncateWAL returns the WAL image cut right after the record with LSN == upTo,
// which is how point-in-time restore picks a moment in history.
func TruncateWAL(raw []byte, upTo uint64) ([]byte, error) {
	s, err := ScanWAL(raw)
	if err != nil {
		return nil, err
	}
	if upTo < s.BaseLSN-1 {
		return nil, fmt.Errorf("LSN %d is older than this WAL (starts at %d)", upTo, s.BaseLSN)
	}
	if upTo > s.LastLSN {
		return nil, fmt.Errorf("LSN %d is newer than the last record in this WAL (%d)", upTo, s.LastLSN)
	}
	end := walHdrSize
	for _, t := range s.Txns {
		if t.LSN > upTo {
			break
		}
		end = t.End
	}
	return raw[:end], nil
}

// ValidatePair checks that a data.db image and a wal.log image copied at slightly
// different moments still describe one consistent state. It returns the LSN that
// the pair restores to. A gap (WAL base > checkpoint+1) means a checkpoint ran
// between the two copies and the caller must retry.
func ValidatePair(data, wal []byte) (ckptLSN, endLSN uint64, keys int, walValid int, err error) {
	ckptLSN, m, err := DecodeData(data)
	if err != nil {
		return 0, 0, 0, 0, fmt.Errorf("%s: %w", DataFile, err)
	}
	s, err := ScanWAL(wal)
	if err != nil {
		return 0, 0, 0, 0, fmt.Errorf("%s: %w", WALFile, err)
	}
	if s.BaseLSN > ckptLSN+1 {
		return 0, 0, 0, 0, &GapError{ckptLSN, s.BaseLSN}
	}
	endLSN = ckptLSN
	for _, t := range s.Txns {
		if t.LSN > ckptLSN {
			apply(m, t.Ops)
			endLSN = t.LSN
		}
	}
	return ckptLSN, endLSN, len(m), s.ValidLen, nil
}

// GapError reports that the WAL does not continue from the checkpoint.
type GapError struct{ CheckpointLSN, WALBase uint64 }

func (e *GapError) Error() string {
	return "checkpoint LSN " + strconv.FormatUint(e.CheckpointLSN, 10) + " but WAL starts at " + strconv.FormatUint(e.WALBase, 10) + " (a checkpoint ran during the copy)"
}

// ---------- file helpers ----------

// writeFileAtomic writes to a temp file, fsyncs it, then renames it over path.
// Readers see either the whole old file or the whole new one, never a mix.
func writeFileAtomic(path string, b []byte) error {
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
	SyncDir(filepath.Dir(path))
	return nil
}

// SyncDir fsyncs a directory so a rename survives power loss (POSIX). Windows
// cannot open directories for sync, so there it is a no-op by design.
func SyncDir(dir string) {
	if d, err := os.Open(dir); err == nil {
		d.Sync()
		d.Close()
	}
}
