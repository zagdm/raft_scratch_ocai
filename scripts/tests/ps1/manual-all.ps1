param(
  [int]$BasePort = 18080,
  [int]$PortStride = 10,
  [int]$StartupTimeoutSec = 60,
  [switch]$Sequential,
  [int]$MaxParallel = 0,
  [string]$Filter = '*',
  [Alias('h','?')][switch]$Help
)

if ($Help) {
  Write-Host "manual-all.ps1 - run all self-contained manual tests and collect pass/fail results."
  Write-Host "Each test starts/stops its own nodes. By default tests run in parallel on non-overlapping port ranges."
  Write-Host ""
  Write-Host "Params:"
  Write-Host "  -BasePort <int>          First base port (default: 18080). Each test gets BasePort + index*PortStride."
  Write-Host "  -PortStride <int>        Port range reserved per test (default: 10; must cover the test's node count)."
  Write-Host "  -StartupTimeoutSec <int> Passed to tests that support it (default: 60)."
  Write-Host "  -Sequential              Run tests one by one (useful for debugging)."
  Write-Host "  -MaxParallel <int>       Max parallel tests (default: number of tests). Ignored with -Sequential."
  Write-Host "  -Filter <pattern>        Run only matching test names (wildcard '*cas*', or 'name1,name2')."
  Write-Host "  -Help, -h                Show this help"
  Write-Host ""
  Write-Host "Logs: %TEMP%\myraft-tests\manual-all\<test>.log"
  Write-Host "Exit code: 0 if all passed, 1 if any failed."
  exit 0
}

$ErrorActionPreference = 'Stop'
$repo = (Resolve-Path (Join-Path $PSScriptRoot '..\..\..')).Path
$selfDir = $PSScriptRoot
$logDir = Join-Path $env:TEMP 'myraft-tests\manual-all'
New-Item -ItemType Directory -Force -Path $logDir | Out-Null

# Port stride must cover the largest cluster (five-node-quorum uses 5 ports).
$tests = @(
  @{ Name = 'manual-cas-mismatch';              Script = 'manual-cas-mismatch.ps1';              NeedsStartupTimeout = $true;  ExtraArgs = @() }
  @{ Name = 'manual-file-storage';              Script = 'manual-file-storage.ps1';              NeedsStartupTimeout = $true;  ExtraArgs = @() }
  @{ Name = 'manual-follower-redirect';         Script = 'manual-follower-redirect.ps1';         NeedsStartupTimeout = $true;  ExtraArgs = @() }
  @{ Name = 'manual-leader-failover';          Script = 'manual-leader-failover.ps1';          NeedsStartupTimeout = $true;  ExtraArgs = @() }
  @{ Name = 'manual-leader-write-follower-catchup'; Script = 'manual-leader-write-follower-catchup.ps1'; NeedsStartupTimeout = $true; ExtraArgs = @() }
  @{ Name = 'manual-load-follower-catchup';    Script = 'manual-load-follower-catchup.ps1';    NeedsStartupTimeout = $true;  ExtraArgs = @() }
  @{ Name = 'manual-large-value';               Script = 'manual-large-value.ps1';               NeedsStartupTimeout = $true;  ExtraArgs = @() }
  @{ Name = 'manual-lock-query-cas';            Script = 'manual-lock-query-cas.ps1';            NeedsStartupTimeout = $true;  ExtraArgs = @() }
  @{ Name = 'manual-lock-ttl';                  Script = 'manual-lock-ttl.ps1';                  NeedsStartupTimeout = $true;  ExtraArgs = @() }
  @{ Name = 'manual-lock-leader-failover';     Script = 'manual-lock-leader-failover.ps1';     NeedsStartupTimeout = $true;  ExtraArgs = @() }
  @{ Name = 'manual-five-node-quorum';         Script = 'manual-five-node-quorum.ps1';         NeedsStartupTimeout = $true;  ExtraArgs = @() }
)

$filterParts = @($Filter -split '[,;|]' | ForEach-Object { $_.Trim() } | Where-Object { $_ })
$selected = @()
$slot = 0
foreach ($t in $tests) {
  $match = $false
  foreach ($fp in $filterParts) { if ($t.Name -like $fp) { $match = $true; break } }
  if (-not $match) { continue }
  $base = $BasePort + ($slot * $PortStride)
  $scriptPath = Join-Path $selfDir $t.Script
  $argList = @('-NoProfile', '-ExecutionPolicy', 'Bypass', '-File', "`"$scriptPath`"", '-BasePort', "$base")
  if ($t.NeedsStartupTimeout) { $argList += @('-StartupTimeoutSec', "$StartupTimeoutSec") }
  # file-storage: isolate state file per slot so parallel runs never collide.
  if ($t.Name -eq 'manual-file-storage') {
    $stateFile = "data/node-1-manual-all-$base.json"
    $argList += @('-StateFile', $stateFile)
  }
  foreach ($a in $t.ExtraArgs) { $argList += $a }
  $selected += [pscustomobject]@{
    Name       = $t.Name
    ScriptPath = $scriptPath
    BasePort   = $base
    ArgList    = $argList
    Log        = Join-Path $logDir ($t.Name + '.log')
  }
  $slot++
}

if ($selected.Count -eq 0) {
  Write-Host "No tests matched filter '$Filter'." -ForegroundColor Yellow
  exit 1
}

if ($MaxParallel -le 0) { $MaxParallel = $selected.Count }
if ($Sequential) { $MaxParallel = 1 }

Write-Host "== manual-all: $($selected.Count) test(s), basePort=$BasePort stride=$PortStride maxParallel=$MaxParallel ==" -ForegroundColor Cyan
foreach ($t in $selected) {
  Write-Host ("  - {0} (basePort={1})" -f $t.Name, $t.BasePort) -ForegroundColor DarkGray
}
Write-Host ""

# Pre-clean all reserved port ranges (best effort) and remove stale runner state files.
foreach ($t in $selected) {
  for ($p = $t.BasePort; $p -lt ($t.BasePort + $PortStride); $p++) {
    Get-NetTCPConnection -LocalPort $p -State Listen -ErrorAction SilentlyContinue |
      Select-Object -ExpandProperty OwningProcess -Unique |
      ForEach-Object { Stop-Process -Id $_ -Force -ErrorAction SilentlyContinue }
  }
}
Get-ChildItem -Path (Join-Path $repo 'data') -Filter 'node-1-manual-all-*.json' -ErrorAction SilentlyContinue |
  Remove-Item -Force -ErrorAction SilentlyContinue

$results = @()
$pending = New-Object System.Collections.Generic.Queue[object]
foreach ($t in $selected) { $pending.Enqueue($t) }
$running = @()

function Start-TestProc($t) {
  if (Test-Path $t.Log) { Remove-Item $t.Log -Force -ErrorAction SilentlyContinue }
  $p = Start-Process -FilePath 'powershell.exe' -ArgumentList $t.ArgList -WorkingDirectory $repo `
    -RedirectStandardOutput $t.Log -RedirectStandardError ($t.Log + '.err') -PassThru
  # Cache process handle so ExitCode is readable after fast exit (known PS/.NET race).
  # If the process already exited, Handle may throw; WaitForExit() makes ExitCode safe.
  $handle = $null
  try { $handle = $p.Handle } catch {
    try { $p.WaitForExit() } catch { }
  }
  return [pscustomobject]@{
    Name      = $t.Name
    BasePort  = $t.BasePort
    Log       = $t.Log
    ErrLog    = ($t.Log + '.err')
    Process   = $p
    Handle    = $handle
    StartedAt = Get-Date
  }
}

function Finish-TestProc($r) {
  try { $r.Process.WaitForExit() } catch { }
  $finishedAt = Get-Date
  $exitCode = 1
  try { $exitCode = [int]$r.Process.ExitCode } catch { $exitCode = 1 }
  $status = if ($exitCode -eq 0) { 'PASS' } else { 'FAIL' }
  $duration = [int]($finishedAt - $r.StartedAt).TotalSeconds

  # Merge stderr into the main log tail for convenience.
  if (Test-Path $r.ErrLog) {
    $err = Get-Content -Raw $r.ErrLog -ErrorAction SilentlyContinue
    if (-not [string]::IsNullOrWhiteSpace($err)) {
      Add-Content -Path $r.Log -Value "`r`n=== STDERR ===`r`n$err"
    }
    Remove-Item $r.ErrLog -Force -ErrorAction SilentlyContinue
  }

  $color = if ($status -eq 'PASS') { 'Green' } else { 'Red' }
  Write-Host ("[{0}] {1} ({2}s, exit={3}, basePort={4})" -f $status, $r.Name, $duration, $exitCode, $r.BasePort) -ForegroundColor $color
  if ($status -ne 'PASS') {
    Write-Host ("       log: {0}" -f $r.Log) -ForegroundColor DarkGray
  }
  return [pscustomobject]@{
    Name     = $r.Name
    Status   = $status
    ExitCode = $exitCode
    Seconds  = $duration
    BasePort = $r.BasePort
    Log      = $r.Log
  }
}

# Launch initial batch (stagger starts to avoid PowerShell/cmd startup race).
while ($running.Count -lt $MaxParallel -and $pending.Count -gt 0) {
  $next = $pending.Dequeue()
  Write-Host ("[START] {0} (basePort={1})" -f $next.Name, $next.BasePort) -ForegroundColor DarkGray
  $running += Start-TestProc $next
  if ($pending.Count -gt 0 -and $running.Count -lt $MaxParallel) { Start-Sleep -Milliseconds 750 }
}

# Drain.
while ($running.Count -gt 0) {
  $done = @($running | Where-Object { $_.Process.HasExited })
  if ($done.Count -eq 0) {
    Start-Sleep -Milliseconds 500
    continue
  }
  foreach ($r in $done) {
    $results += Finish-TestProc $r

    # Defensive cleanup: if a test failed/crashed before its own cleanup,
    # free its reserved port range so it does not leak node processes.
    for ($p = $r.BasePort; $p -lt ($r.BasePort + $PortStride); $p++) {
      Get-NetTCPConnection -LocalPort $p -State Listen -ErrorAction SilentlyContinue |
        Select-Object -ExpandProperty OwningProcess -Unique |
        ForEach-Object { Stop-Process -Id $_ -Force -ErrorAction SilentlyContinue }
    }

    $running = @($running | Where-Object { $_.Process.Id -ne $r.Process.Id })
  }
  while ($running.Count -lt $MaxParallel -and $pending.Count -gt 0) {
    $next = $pending.Dequeue()
    Write-Host ("[START] {0} (basePort={1})" -f $next.Name, $next.BasePort) -ForegroundColor DarkGray
    $running += Start-TestProc $next
    if ($pending.Count -gt 0 -and $running.Count -lt $MaxParallel) { Start-Sleep -Milliseconds 750 }
  }
}

# In sequential mode the order is preserved; in parallel sort by name for stable summary.
$results = @($results | Sort-Object Name)
$passed = @($results | Where-Object { $_.Status -eq 'PASS' }).Count
$failed = @($results | Where-Object { $_.Status -ne 'PASS' }).Count
$total = $results.Count
$sumSec = ($results | Measure-Object -Property Seconds -Sum).Sum

Write-Host ""
Write-Host "== SUMMARY ==" -ForegroundColor Cyan
$results | Format-Table -AutoSize Name, Status, Seconds, BasePort, ExitCode | Out-String -Width 4096 | Write-Host
Write-Host ("Passed: {0}/{1}  Failed: {2}/{1}  Total time: {3}s (sum of test durations)" -f $passed, $total, $failed, $sumSec)
Write-Host ("Logs: {0}" -f $logDir)

if ($failed -gt 0) {
  Write-Host "Failed tests:" -ForegroundColor Red
  foreach ($r in @($results | Where-Object { $_.Status -ne 'PASS' })) {
    Write-Host ("  - {0}: {1}" -f $r.Name, $r.Log) -ForegroundColor Red
  }
  exit 1
}

Write-Host "ALL MANUAL TESTS PASSED" -ForegroundColor Green
exit 0
