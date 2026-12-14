# ckpt — Database Backup and Checkpoint Tool (Project 18)

**Repository:** https://github.com/habibaehab21-eng/ckpt-backup-tool · Systems Programming, Project 18, Team 22

`ckpt` takes **consistent online snapshots** of a file-backed database, stores them
**deduplicated** in a content-addressed repository, **verifies** them at four levels, and
**restores** to any committed transaction a snapshot covers (point-in-time restore).
It also ships the database it backs up (`minidb`: checksummed pages + write-ahead log),
a CLI, and a browser GUI. The core is pure Go with **no third-party dependencies**.

| Feature | How |
|---|---|
| Consistent backup while the DB is writing, no lock | Optimistic copy of `data.db` + `wal.log`, validated by LSNs, retried if a checkpoint raced |
| Incremental / deduplicated storage | FastCDC content-defined chunking + SHA-256 content addressing + gzip |
| Small diffs on a paged file | Content-defined page boundaries in `minidb` |
| Integrity | CRC-32C per page and WAL record, SHA-256 per chunk and file, Merkle root per snapshot, full DB decode on verify |
| Point-in-time restore | WAL truncated at the chosen LSN, staged, opened, then renamed into place |
| Retention | `prune` + mark-and-sweep garbage collection of chunks |
| Consistency proof | Bank-transfer workload whose total must never change |

## Prerequisites

* Go 1.22 or newer. All tests and the end-to-end checks pass on **Windows 11 (Go 1.27)** and
  **Ubuntu 26.04 (Go 1.26)**; on Ubuntu the race detector (`go test -race`) is clean too.
  macOS: compiles and passes `go vet` (`GOOS=darwin`), not run.
* Nothing else. The GUI runs in any browser.

## Build

```powershell
go build -o bin/ckpt.exe ./cmd/ckpt      # Linux/macOS: go build -o bin/ckpt ./cmd/ckpt
```

## Quick start (CLI)

```powershell
bin\ckpt init repo                                   # create an empty backup repository
bin\ckpt bank setup -db mydb -accounts 100           # create a database with 100 accounts
bin\ckpt bank run   -db mydb -n 2000 -ckpt-every 300 # generate transactions + checkpoints
bin\ckpt backup  -repo repo -db mydb -tag first      # snapshot
bin\ckpt db put  -db mydb user:1 Habiba               # change something
bin\ckpt backup  -repo repo -db mydb -tag second     # incremental: mostly reused chunks
bin\ckpt list    -repo repo
bin\ckpt verify  -repo repo                          # exit 3 if anything is damaged
bin\ckpt restore -repo repo -snapshot latest -to restored
bin\ckpt bank check -db restored                     # CONSISTENT: 100 accounts, total 100000
bin\ckpt restore -repo repo -snapshot latest -to pitr -lsn 2001   # point-in-time
bin\ckpt prune   -repo repo -keep 1                  # delete old snapshots, GC chunks
bin\ckpt stats   -repo repo
```

Run `bin\ckpt help` for every command. Exit codes: `0` ok, `1` failed, `2` bad usage, `3` verify found problems.

## GUI

```powershell
bin\ckpt gui -repo repo -db mydb          # then open http://127.0.0.1:8090
```

The GUI creates the repository if it is missing and opens the database. From the page you can:
start/stop the bank workload, **back up while it runs**, verify one or all snapshots, prune
(dry-run or real), checkpoint, put keys, and restore any snapshot to any LSN. Every result or
error appears in the Activity log. The server only binds to loopback because its API can write directories.

Screenshots: [docs/evidence/gui-main.jpg](docs/evidence/gui-main.jpg), [docs/evidence/gui-restore.jpg](docs/evidence/gui-restore.jpg).

## Tests

```powershell
go test ./... -v                                          # 26 unit/integration tests
powershell -ExecutionPolicy Bypass -File scripts\e2e.ps1  # 24 end-to-end checks on the real binary (Windows)
bash scripts/e2e.sh                                       # the same 24 checks (Linux/macOS)
go test -race ./...                                       # race detector (needs gcc + libc6-dev on Linux)
go test ./internal/chunker -bench .                       # chunking throughput
```

Saved outputs: Windows [go test](docs/evidence/go-test-output.txt), [e2e](docs/evidence/e2e-output.txt);
Linux [go test + race](docs/evidence/linux-go-test-output.txt), [e2e](docs/evidence/linux-e2e-output.txt).

Highlights:
* `TestOnlineBackupIsConsistentUnderLoad`: 20 backups while a goroutine commits transfers and checkpoints; every snapshot restores with the bank total unchanged.
* `TestBackupRetriesWhenCheckpointRacesTheCopy`: injects the race deterministically; the backup detects it and retries.
* `TestShiftResilience`: after an 8-byte insert, FastCDC reuses 99.6% of chunks, fixed-size blocks 0%.
* `TestContentDefinedPagesStayStable`: one edit plus one insert changes 3 of 185 pages.
* Corruption: torn WAL tail, WAL bit flip, page bit flip, chunk bit flip, edited manifest (Merkle), second writer, crash inside a checkpoint.

## Layout

```
cmd/ckpt/          CLI (argument parsing, output, exit codes)
internal/minidb/   the database: pages + CRC, WAL, recovery, checkpoint, LOCK
internal/chunker/  FastCDC content-defined chunking
internal/repo/     repository: chunk store, manifests, backup, restore, verify, prune/GC, Merkle
internal/bank/     consistency workload and invariant check
internal/gui/      HTTP server + embedded index.html
scripts/e2e.ps1    end-to-end test of the binary
docs/              walkthrough, requirements checklist, test evidence, screenshots
```

See [docs/WALKTHROUGH.md](docs/WALKTHROUGH.md) for how every part works, and
[docs/CHECKLIST.md](docs/CHECKLIST.md) for the course-requirements checklist.

## On-disk formats

* `data.db`: 4096-byte pages. Header `magic "MDBP" | reserved u32 | payloadLen u32 | crc32c u32`.
  Page 0 holds `"MINIDB01" | checkpointLSN u64 | pageCount u32 | recordCount u32`.
  Other pages hold whole records `klen u32 | vlen u32 | key | value` in key order.
* `wal.log`: header `"MWAL" | version u32 | baseLSN u64`, then records
  `len u32 | crc32c u32 | lsn u64 | nOps u32 | { klen u32 | vlen u32 (0xFFFFFFFF = delete) | key | value }`.
* Repository: `config.json`, `chunks/ab/<sha256>` (gzip), `snapshots/<id>.json`, `LOCK` while busy.

## Known limitations

* minidb has a single writer per directory (enforced by `LOCK`). After a crash, delete `LOCK` by hand; the error message says so.
* Key + value must fit in one page (about 4 KiB); there are no overflow pages.
* The database and each backed-up file are held in memory: fine for course-sized data, not for multi-GB databases.
* No encryption at rest. Repository and database `LOCK` files have no stale-lock detection.
* Windows cannot fsync a directory, so rename durability there relies on NTFS journaling.
* On Windows a checkpoint can be deferred while a backup is reading the file (Windows refuses to rename over an open file);
  the database stays consistent and checkpoints at the next interval. Linux has no such restriction.
