param(
  [int]$BasePort = 18080,
  [int]$StartupTimeoutSec = 60,
  [string]$StateFile = '',
  [Alias('h','?')][switch]$Help
)

if ($Help) {
  Write-Host "manual-file-storage.ps1 - self-contained live cluster test (starts/stops a single node)."
  Write-Host "Runs one node with -Draft.storage.type=file, writes x=1 then x=2, stops it, verifies the state file exists, restarts it with the same file."
  Write-Host "Checks that term is not rolled back and the committed KV value and log entries are restored by replay."
  Write-Host "The state file is removed before and after the test."
  Write-Host ""
  Write-Host "Params:"
  Write-Host "  -BasePort <int>          HTTP port (default: 18080)"
  Write-Host "  -StartupTimeoutSec <int> Leader wait timeout, seconds (default: 60)"
  Write-Host "  -StateFile <path>        State file path (default: data/node-1.json, relative to repo root)"
  Write-Host "  -Help, -h                Show this help"
  exit 0
}

$ErrorActionPreference = 'Stop'
$repo = (Resolve-Path (Join-Path $PSScriptRoot '..\..\..')).Path
$port = $BasePort
$script:TestPorts = @($port)
# Default to a repo-relative path (ASCII-safe) to avoid cmd quoting issues with
# Cyrillic/spaces in the full repo path when passed through start-node.cmd --jvm.
if ([string]::IsNullOrWhiteSpace($StateFile)) { $StateFile = "data\node-1-file-storage-$port.json" }
$stateFile = if ([System.IO.Path]::IsPathRooted($StateFile)) { $StateFile } else { Join-Path $repo $StateFile }
# Pass a repo-relative path to JVM when possible (working dir is repo root).
$storagePathForJvm = $stateFile
$repoPrefix = $repo.TrimEnd('\') + '\'
if ($storagePathForJvm.StartsWith($repoPrefix, [System.StringComparison]::OrdinalIgnoreCase)) {
  $storagePathForJvm = $storagePathForJvm.Substring($repoPrefix.Length)
}
$storagePathForJvm = $storagePathForJvm -replace '\\','/'
$jvm = "-Draft.storage.type=file -Draft.storage.conf.path=$storagePathForJvm"

function Write-Step($msg) { Write-Host "`n== $msg ==" -ForegroundColor Cyan }
function Info($msg) { Write-Host "  $msg" -ForegroundColor DarkGray }
function Stop-TestPorts {
  $portsToStop = @()
  if (Get-Variable -Name TestPorts -Scope Script -ErrorAction SilentlyContinue) { $portsToStop = @($script:TestPorts) }
  foreach ($p in $portsToStop) {
    Get-NetTCPConnection -LocalPort $p -State Listen -ErrorAction SilentlyContinue |
      Select-Object -ExpandProperty OwningProcess -Unique |
      ForEach-Object { Stop-Process -Id $_ -Force -ErrorAction SilentlyContinue }
  }
}
function Fail($msg) { Write-Host "FAIL: $msg" -ForegroundColor Red; Stop-TestPorts; exit 1 }
function Expect($name, $cond, $actual) {
  if ($cond) { Write-Host "  [OK] $name" -ForegroundColor Green; return $true }
  Write-Host "  [BAD] $name`n        actual: $actual" -ForegroundColor Red; return $false
}
function Stop-NodePort($port) {
  Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction SilentlyContinue |
    Select-Object -ExpandProperty OwningProcess -Unique |
    ForEach-Object { Stop-Process -Id $_ -Force -ErrorAction SilentlyContinue }
}
function Invoke-Json($method, $uri, $body=$null, $timeoutSec=10) {
  try {
    $params = @{ Method=$method; Uri=$uri; TimeoutSec=$timeoutSec }
    if ($null -ne $body) { $params.ContentType = 'application/json'; $params.Body = $body }
    $r = Invoke-RestMethod @params
    $json = $r | ConvertTo-Json -Compress -Depth 10
    return @{ ok=$true; status=200; body=$r; json=$json; text=$json }
  } catch {
    $resp = $_.Exception.Response
    if ($resp) {
      $sr = New-Object System.IO.StreamReader($resp.GetResponseStream())
      $text = $sr.ReadToEnd()
      $obj = $null
      try { $obj = $text | ConvertFrom-Json } catch {}
      return @{ ok=$false; status=[int]$resp.StatusCode; body=$obj; text=$text; json=$text }
    }
    return @{ ok=$false; status=0; body=$null; text=$_.Exception.Message; json=$_.Exception.Message }
  }
}
function Wait-Leader($port, $timeoutSec) {
  $deadline = (Get-Date).AddSeconds($timeoutSec)
  while ((Get-Date) -lt $deadline) {
    $s = Invoke-Json 'GET' "http://localhost:$port/status" $null 2
    if ($s.ok -and $s.body.isLeader -eq $true) { return $true }
    Start-Sleep -Milliseconds 500
  }
  return $false
}
function Start-Node($n, $total, $basePort, $jvmExtra) {
  # cmd /s /c with one quoted command string: preserves '=' in -Dfoo=bar flags.
  $command = '"scripts\runtime\start-node.cmd" {0} {1} {2}' -f $n, $total, $basePort
  if (-not [string]::IsNullOrWhiteSpace($jvmExtra)) {
    # Quote the flags as one --jvm value for cmd /s /c. start-node.cmd forwards
    # them unmodified to java, preserving '=' in -Dfoo=bar properties.
    $command += ' --jvm "' + $jvmExtra.Trim() + '"'
  }
  $argList = @('/d','/s','/c', ('"' + $command + '"'))
  $logDir = Join-Path $env:TEMP 'myraft-tests'
  New-Item -ItemType Directory -Force -Path $logDir | Out-Null
  $logSuffix = "$n-$basePort"
  Start-Process -FilePath 'cmd.exe' -ArgumentList $argList -WorkingDirectory $repo `
    -RedirectStandardOutput (Join-Path $logDir "start-node-$logSuffix.out.log") `
    -RedirectStandardError (Join-Path $logDir "start-node-$logSuffix.err.log") | Out-Null
}

Write-Step "Cleanup and start node with file storage on port $port"
Stop-TestPorts
Start-Sleep -Seconds 1
if (Test-Path $stateFile) { Remove-Item $stateFile -Force }
Start-Node 1 1 $port $jvm
if (-not (Wait-Leader $port $StartupTimeoutSec)) { Fail "node did not become leader" }
$base = "http://localhost:$port"
$allOk = $true

Write-Step "1. Write x=1 then x=2"
foreach ($v in 1,2) {
  $body = '{"key":"x","value":' + $v + '}'
  $r = Invoke-Json 'POST' "$base/query" $body
  $allOk = (Expect "write x=$v committed" ($r.status -eq 200) "status=$($r.status) body=$($r.text)") -and $allOk
}
$statusBefore = Invoke-Json 'GET' "$base/status" $null 2
$termBefore = [int]$statusBefore.body.currentTerm
Info "term before restart: $termBefore"

Write-Step "2. Stop node and verify state file"
Stop-NodePort $port
Start-Sleep -Seconds 1
$fileExists = Test-Path $stateFile
$allOk = (Expect "state file created" $fileExists "path=$stateFile") -and $allOk
if (-not $fileExists) { Fail "state file missing: $stateFile" }

Write-Step "3. Restart node with the same file"
Start-Node 1 1 $port $jvm
if (-not (Wait-Leader $port $StartupTimeoutSec)) { Fail "node did not become leader after restart" }
$r = Invoke-Json 'GET' "$base/query?key=x" $null 10
$allOk = (Expect "committed value restored" ($r.status -eq 200 -and $r.body.value -eq 2) $r.text) -and $allOk
$statusAfter = Invoke-Json 'GET' "$base/status" $null 2
$termAfter = [int]$statusAfter.body.currentTerm
$allOk = (Expect "term not rolled back" ($termAfter -ge $termBefore) "before=$termBefore after=$termAfter") -and $allOk
$log = Invoke-Json 'GET' "$base/log" $null 10
$arr = @()
if ($log.ok -and $log.body) { $arr = @($log.body) }
$hasX = [bool](@($arr | Where-Object { $_.key -eq 'x' }).Count)
$allOk = (Expect "committed entry restored in /log" $hasX "count=$($arr.Count)") -and $allOk

Write-Step "Cleanup"
Stop-TestPorts
Start-Sleep -Milliseconds 500
if (Test-Path $stateFile) { Remove-Item $stateFile -Force }

if ($allOk) { Write-Host "`nPASS: manual-file-storage" -ForegroundColor Green; exit 0 }
Write-Host "`nFAIL: manual-file-storage" -ForegroundColor Red; exit 1
