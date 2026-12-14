#!/usr/bin/env bash
# End-to-end test of the real ckpt binary on Linux/macOS (same 24 checks as e2e.ps1).
# Usage:  bash scripts/e2e.sh
set -u
root="$(cd "$(dirname "$0")/.." && pwd)"
exe="$root/bin/ckpt"
(cd "$root" && go build -o "$exe" ./cmd/ckpt) || { echo "build failed"; exit 1; }

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
repo="$work/repo"; db="$work/db"; n=0

# step NAME WANT_EXIT WANT_REGEX ARGS...
step() {
  local name="$1" want="$2" re="$3"; shift 3
  n=$((n+1))
  out="$("$exe" "$@" 2>&1)"; code=$?
  if [ "$code" -eq "$want" ] && { [ -z "$re" ] || grep -Eq "$re" <<<"$out"; }; then
    printf '[PASS] %2d. %s\n' "$n" "$name"
  else
    printf '[FAIL] %2d. %s\n      exit=%s want=%s, expected /%s/ in:\n%s\n' "$n" "$name" "$code" "$want" "$re" "$out"
    exit 1
  fi
}

step 'usage error exits 2'                2 'required'       backup -repo "$repo"
step 'init repository'                    0 'initialized'    init "$repo"
step 'init twice is refused'              1 'already'        init "$repo"
step 'backup before any db exists fails'  1 'not a minidb'   backup -repo "$repo" -db "$db"
step 'create bank accounts'               0 'bank ready'     bank setup -db "$db" -accounts 200
step 'run 1500 transfers w/ checkpoints'  0 '1500 transfers' bank run -db "$db" -n 1500 -ckpt-every 300
step 'bank invariant holds'               0 'CONSISTENT'     bank check -db "$db"
step 'full backup'                        0 'snapshot'       backup -repo "$repo" -db "$db" -tag first
step 'put a key'                          0 'LSN'            db put -db "$db" user:1 Habiba
step 'incremental backup reuses chunks'   0 'reused'         backup -repo "$repo" -db "$db" -tag second
step 'list shows both snapshots'          0 'second'         list -repo "$repo"
step 'stats shows dedup ratio'            0 'ratio'          stats -repo "$repo"
step 'verify all OK'                      0 'RESULT: OK'     verify -repo "$repo"

restored="$work/restored"
step 'restore latest'                     0 'restored to'    restore -repo "$repo" -snapshot latest -to "$restored"
step 'restored key is present'            0 'Habiba'         db get -db "$restored" user:1
step 'restored bank is consistent'        0 'CONSISTENT'     bank check -db "$restored"
step 'restore into non-empty dir refused' 1 'not empty'      restore -repo "$repo" -snapshot latest -to "$restored"

# Newest snapshot id and end LSN from the JSON listing (no jq needed).
json="$("$exe" list -repo "$repo" -json)"
id="$(grep -o '"id": "[^"]*"' <<<"$json" | tail -1 | cut -d'"' -f4)"
end="$(grep -o '"endLSN": [0-9]*' <<<"$json" | tail -1 | grep -o '[0-9]*$')"
lsn=$((end-1))
step "point-in-time restore to LSN $lsn"   0 "LSN $lsn"       restore -repo "$repo" -snapshot "$id" -to "$work/pitr" -lsn "$lsn"
step 'key written after that LSN is absent' 1 'not found'     db get -db "$work/pitr" user:1
step 'LSN outside snapshot rejected'      1 'can restore LSN' restore -repo "$repo" -snapshot "$id" -to "$work/x" -lsn 999999
step 'unknown snapshot rejected'          1 'not found'      restore -repo "$repo" -snapshot nope -to "$work/y"

# Damage one chunk on disk: verify must exit 3.
chunk="$(find "$repo/chunks" -type f | head -1)"
printf '\xff' | dd of="$chunk" bs=1 seek=10 conv=notrunc status=none
step 'verify detects corrupted chunk (exit 3)' 3 'PROBLEM'   verify -repo "$repo"
step 'prune keeps newest, GCs chunks'     0 'removed 1'      prune -repo "$repo" -keep 1
step 'prune -keep 0 rejected'             1 'at least 1'     prune -repo "$repo" -keep 0

echo
echo "All $n end-to-end checks passed."
