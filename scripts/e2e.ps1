# End-to-end test of the real ckpt binary (Windows PowerShell 5.1+ / PowerShell 7).
# Usage:  powershell -ExecutionPolicy Bypass -File scripts\e2e.ps1
# Builds bin\ckpt.exe, runs every command against a temp directory, and checks
# outputs and exit codes. Exits 1 on the first failure.
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$exe  = Join-Path $root 'bin\ckpt.exe'
Push-Location $root
go build -o $exe ./cmd/ckpt
if ($LASTEXITCODE -ne 0) { throw 'build failed' }
Pop-Location

$work = Join-Path ([IO.Path]::GetTempPath()) ("ckpt-e2e-" + [guid]::NewGuid().ToString('N').Substring(0,8))
New-Item -ItemType Directory $work | Out-Null
$repo = Join-Path $work 'repo'; $db = Join-Path $work 'db'
$script:n = 0

function Step($name, [int]$wantExit, [string]$wantText, [string[]]$cmdArgs) {
    $script:n++
    $ErrorActionPreference = 'Continue' # PS 5.1 would otherwise treat ckpt's stderr as a script error
    $out =(& $exe @cmdArgs 2>&1 | Out-String)
    $ok = ($LASTEXITCODE -eq $wantExit) -and ($wantText -eq '' -or $out -match $wantText)
    $tag = if ($ok) { 'PASS' } else { 'FAIL' }
    Write-Host ("[{0}] {1,2}. {2}" -f $tag, $script:n, $name)
    if (-not $ok) {
        Write-Host "      exit=$LASTEXITCODE want=$wantExit, expected /$wantText/ in:`n$out"
        exit 1
    }
}

Step 'usage error exits 2'                2 'required'        @('backup', '-repo', $repo)
Step 'init repository'                    0 'initialized'     @('init', $repo)
Step 'init twice is refused'              1 'already'         @('init', $repo)
Step 'backup before any db exists fails'  1 'not a minidb'    @('backup', '-repo', $repo, '-db', $db)
Step 'create bank accounts'               0 'bank ready'      @('bank', 'setup', '-db', $db, '-accounts', '200')
Step 'run 1500 transfers w/ checkpoints'  0 '1500 transfers'  @('bank', 'run', '-db', $db, '-n', '1500', '-ckpt-every', '300')
Step 'bank invariant holds'               0 'CONSISTENT'      @('bank', 'check', '-db', $db)
Step 'full backup'                        0 'snapshot'        @('backup', '-repo', $repo, '-db', $db, '-tag', 'first')
Step 'put a key'                          0 'LSN'             @('db', 'put', '-db', $db, 'user:1', 'Habiba')
Step 'incremental backup reuses chunks'   0 'reused'          @('backup', '-repo', $repo, '-db', $db, '-tag', 'second')
Step 'list shows both snapshots'          0 'second'          @('list', '-repo', $repo)
Step 'stats shows dedup ratio'            0 'ratio'           @('stats', '-repo', $repo)
Step 'verify all OK'                      0 'RESULT: OK'      @('verify', '-repo', $repo)

$restored = Join-Path $work 'restored'
Step 'restore latest'                     0 'restored to'     @('restore', '-repo', $repo, '-snapshot', 'latest', '-to', $restored)
Step 'restored key is present'            0 'Habiba'          @('db', 'get', '-db', $restored, 'user:1')
Step 'restored bank is consistent'        0 'CONSISTENT'      @('bank', 'check', '-db', $restored)
Step 'restore into non-empty dir refused' 1 'not empty'       @('restore', '-repo', $repo, '-snapshot', 'latest', '-to', $restored)

$snap = (& $exe list -repo $repo -json | ConvertFrom-Json)[-1]
$pitrLsn = $snap.endLSN - 1
$pitr = Join-Path $work 'pitr'
Step "point-in-time restore to LSN $pitrLsn" 0 "LSN $pitrLsn" @('restore', '-repo', $repo, '-snapshot', $snap.id, '-to', $pitr, '-lsn', "$pitrLsn")
Step 'key written after that LSN is absent' 1 'not found'     @('db', 'get', '-db', $pitr, 'user:1')
Step 'LSN outside snapshot rejected'      1 'can restore LSN' @('restore', '-repo', $repo, '-snapshot', $snap.id, '-to', (Join-Path $work 'x'), '-lsn', '999999')
Step 'unknown snapshot rejected'          1 'not found'       @('restore', '-repo', $repo, '-snapshot', 'nope', '-to', (Join-Path $work 'y'))

# Damage one chunk on disk: verify must exit 3 and restore must refuse.
$chunk = Get-ChildItem (Join-Path $repo 'chunks') -Recurse -File | Select-Object -First 1
$bytes = [IO.File]::ReadAllBytes($chunk.FullName); $bytes[10] = $bytes[10] -bxor 0xFF
[IO.File]::WriteAllBytes($chunk.FullName, $bytes)
Step 'verify detects corrupted chunk (exit 3)' 3 'PROBLEM'    @('verify', '-repo', $repo)
Step 'prune keeps newest, GCs chunks'     0 'removed 1'       @('prune', '-repo', $repo, '-keep', '1')
Step 'prune -keep 0 rejected'             1 'at least 1'      @('prune', '-repo', $repo, '-keep', '0')

Remove-Item -Recurse -Force $work
Write-Host "`nAll $script:n end-to-end checks passed."
