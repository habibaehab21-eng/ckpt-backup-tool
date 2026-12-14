# Code walkthrough (read this before the discussion)

The doctor will ask about every line and the logic behind it. This file explains each part in the
order data flows through the system, then lists likely questions with short answers.

## 1. minidb: the database being backed up (`internal/minidb/minidb.go`)

**Files in a database directory**: `data.db` (checkpoint image), `wal.log` (write-ahead log), `LOCK`.

**Open → `recover()`**
1. Create `LOCK` with `O_CREATE|O_EXCL`. That flag combination is atomic in the OS: if two processes try, exactly one wins.
   Two writers appending to one WAL would interleave records and corrupt it.
2. Read `data.db` → `DecodeData`: every page's CRC is checked (`VerifyPages`) before any record is trusted.
3. Read `wal.log` → `ScanWAL`: walk records; stop at the **first** record that is short, has a bad CRC, or has an LSN that is
   not `previous+1`. A crash can only tear the *end* of an append-only file, so everything after the first bad record is
   treated as never written.
4. Replay only records with `LSN > checkpointLSN`. Records ≤ checkpoint are already inside `data.db`. That happens if we crashed
   after renaming the new `data.db` but before resetting the WAL (`TestCrashBetweenCheckpointSteps`).
5. Truncate the torn tail so the next append starts on a clean record boundary.

**Commit(ops)**: build one record (`EncodeRecord`) → `Write` → `Sync` (fsync) → only then change the in-memory map.
That order is what "write-*ahead*" means: the log is durable before the change is visible.
A transaction with several ops is one record with one CRC, so it is all-or-nothing.

**Checkpoint()**: `writeFileAtomic(data.db)`, which writes `data.db.tmp`, fsyncs it, renames it over `data.db` and fsyncs the directory.
Rename is atomic, so readers see the old file or the new one, never a mix. Then reset the WAL the same way with
`baseLSN = lastLSN+1`. If any step fails, the old pair is still valid. On Windows we must close our own WAL handle
before renaming over it.

**Page format**: 4096 bytes = 16-byte header (`MDBP`, reserved, payload length, CRC-32C) + payload.
CRC-32C (Castagnoli) is used because it detects burst errors better than CRC-32 IEEE and CPUs have an instruction for it.

**Content-defined paging (`pageBreakAfter`)**: records are packed in key order, and a page ends after any key whose
CRC has its 5 low bits zero (about 1 key in 32), or when the next record does not fit. *Why?* If pages were filled to the brim,
making one value longer would push every later record into the next page, so every page after the edit would change and
backups could not dedup them. With key-based boundaries the change stays local. There is no page number in
the header for the same reason: inserting one page must not renumber, and so change, all following pages.

**`ValidatePair(data, wal)`**: the heart of backup consistency. It decodes both copies and checks
`wal.BaseLSN <= checkpointLSN+1`. If the WAL starts later, a checkpoint happened between our two reads and the
records in between are in neither copy: `GapError`, retry.

## 2. chunker: FastCDC (`internal/chunker/fastcdc.go`)

* **Problem**: fixed 8 KiB blocks. Insert 1 byte at the start → every block shifts → 0% reuse (`TestShiftResilience` shows 0.0%).
* **Idea**: cut where the *content* says so. Rolling **Gear hash** `fp = (fp << 1) + Gear[b]`. Each shift pushes old bytes
  out of the top after 64 steps, so `fp` depends only on the last 64 bytes, a sliding window for free.
* Cut when `fp & mask == 0`. Mask on the **top** bits because they mix the most bytes.
* **Cut-point skipping**: start hashing at `MinSize` (2 KiB). No chunk is smaller than that, and it is faster.
* **Normalized chunking**: before 8 KiB use `maskS` (15 bits, harder to match), after it `maskL` (11 bits, easier) → sizes cluster near 8 KiB.
* **MaxSize** 64 KiB caps chunks (needed for low-entropy data such as all zeros).
* The Gear table comes from SplitMix64 with a fixed seed. It must never change, or old and new backups would cut differently.

## 3. repo: the backup repository (`internal/repo/repo.go`)

**Storage**: `chunks/ab/<sha256>` holds gzip(chunk), named by the SHA-256 of the *uncompressed* chunk. Same content means same
name, so storing it again is skipped. That is the deduplication and what makes every backup after the first incremental.

**Backup(dbDir)**
1. Take the repo `LOCK` (one backup/prune at a time).
2. Loop up to 8 attempts: `readPair` → `ValidatePair`. On `GapError`, corrupt data (for example a half-renamed file) or a Windows
   sharing violation, sleep `attempt² × 5 ms` (quadratic backoff) and retry. This is **optimistic concurrency**: we never
   block the writer; we copy, then check whether the copy is valid. It is the same idea as a seqlock.
3. Cut the WAL copy at `walValid`, dropping a half-appended record.
4. `storeFile`: split → hash → write the chunk only if it does not exist (atomic tmp+rename).
5. Compute the Merkle root over all chunk IDs and write the manifest **last**. The manifest is the commit point: a crash
   before it leaves only orphan chunks, which prune removes.

**Restore(id, target, upToLSN)**
1. `assemble`: read every chunk → gunzip (capped at 64 KiB+1 against zip bombs) → re-hash → must equal its name.
   Concatenate and compare the whole-file SHA-256. **Nothing is written until all of this passes.**
2. PITR: `TruncateWAL(wal, lsn)` keeps records ≤ lsn. Allowed range is `[checkpointLSN, endLSN]`, because older states
   are not in this snapshot's WAL.
3. Write files to `<target>.restore-tmp`, then **open it with minidb** to prove it recovers to exactly `lsn`.
4. If the target is non-empty: refuse, or with `force` *move* it to `<target>.old-<time>`. It is never deleted.
5. Rename the staging directory to the target.

**Verify** checks four levels: (1) each chunk's hash, (2) Merkle root of the chunk list (catches an edited or reordered
manifest even when every chunk is fine), (3) whole-file SHA-256, (4) `ValidatePair` decodes the DB and its LSNs must match
the manifest. Chunks shared by several snapshots are checked once (`seen` map).

**Prune(keep)** deletes old manifests, then **mark-and-sweep**: mark every chunk referenced by a surviving manifest, sweep
(delete) all unmarked chunk files. Manifests go first so a crash can never leave a manifest pointing to a deleted chunk.

**MerkleRoot**: leaves `H(0x00 || id)`, nodes `H(0x01 || left || right)`; an odd node is promoted unchanged. The 0x00/0x01
prefixes (RFC 6962) stop an attacker from presenting an inner node as a leaf.

## 4. bank: the consistency oracle (`internal/bank/bank.go`)

N accounts × 1000. Each transfer moves money between two accounts in **one** `Commit`, so the total is constant. If a backup
ever captured half a transfer or mixed two moments, the restored total would be wrong. `Check` is therefore an automatic test
of backup consistency.

## 5. CLI (`cmd/ckpt/main.go`) and GUI (`internal/gui/`)

* CLI: one `flag.FlagSet` per command; `usageErr` → exit 2 plus help, verify problems → exit 3, any other error → exit 1.
* GUI: `net/http` with Go 1.22 method patterns (`POST /api/backup`). `index.html` is compiled into the binary with `//go:embed`.
  JSON decoding rejects unknown fields and bodies over 1 MiB; bad input → HTTP 400, operation failure → 500.
  It refuses non-loopback addresses and refuses to restore over the live database directory.

## Likely questions

| Question | Short answer |
|---|---|
| Why not just copy the files? | The copy can mix two moments (data.db before a checkpoint, WAL after) or include half a record. We validate with LSNs and CRCs and retry. |
| Why not lock the database during backup? | It would stop writers (downtime). Optimistic copy + validate needs no lock; the test shows 0–1 retries in practice. |
| What is an LSN? | Log Sequence Number: increases by 1 per committed transaction. It orders history and names a restore point. |
| Why fsync? Why rename? | `write` only reaches the OS cache; fsync forces it to disk. Rename atomically swaps files, so readers never see a half-written file. |
| How do you detect a torn write? | Length + CRC per WAL record and per page; LSN must be exactly previous+1. |
| Why CDC instead of fixed blocks? | Shift-resistance: 99.6% vs 0% reuse after an insert (measured). |
| Why SHA-256 for chunks but CRC for pages? | CRC is fast and catches accidental errors; SHA-256 is collision-resistant, so it can safely *name* chunks and catch tampering. |
| What does the Merkle root add? | One hash that commits to the exact ordered chunk list; detects manifest edits that per-chunk hashes cannot. |
| What if the machine crashes mid-backup? Mid-prune? | Backup: no manifest → snapshot doesn't exist, orphan chunks are GC'd later. Prune: manifests deleted first → only extra chunks remain. |
| What if restore finds a bad chunk? | It stops before writing anything; the target is untouched. |
| Why Go? | Memory-safe, stdlib has everything (CRC-32C, SHA-256, gzip, HTTP), goroutines for concurrent tests, single binary. |
| Limitations? | Single writer, ~4 KiB values, in-memory DB, no encryption, no stale-lock detection. |
