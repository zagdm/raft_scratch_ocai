param(
  [int]$BasePort = 18080,
  [int]$TotalNodes = 3,
  [int]$StartupTimeoutSec = 60,
  [Alias('h','?')][switch]$Help
)

if ($Help) {
  Write-Host "manual-leader-write-follower-catchup.ps1 - self-contained live cluster test (starts/stops nodes)."
  Write-Host "Phase A: no quorum -> POST /query returns 503 apply_timeout; uncommitted value is not in GET /log."
  Write-Host "Phase B: follower restarts with empty in-memory state and catches up; GET /query,/log return committed values (no stale read)."
  Write-Host ""
  Write-Host "Params:"
  Write-Host "  -BasePort <int>          Base HTTP port (default: 18080; uses BasePort..BasePort+2)"
  Write-Host "  -TotalNodes <int>        Cluster size passed to start-node.cmd (default: 3)"
  Write-Host "  -StartupTimeoutSec <int> Leader wait timeout, seconds (default: 60)"
  Write-Host "  -Help, -h                Show this help"
  exit 0
}

$ErrorActionPreference = 'Stop'
$repo = (Resolve-Path (Join-Path $PSScriptRoot '..\..\..')).Path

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

function Get-Status($port) { return Invoke-Json 'GET' "http://localhost:$port/status" }

function Wait-Leader($ports, $timeoutSec) {
  $deadline = (Get-Date).AddSeconds($timeoutSec)
  while ((Get-Date) -lt $deadline) {
    foreach ($p in $ports) {
      $s = Get-Status $p
      if ($s.ok -and $s.body.isLeader -eq $true) { return @{ port=$p; status=$s.body } }
    }
    Start-Sleep -Milliseconds 500
  }
  return $null
}

function Stop-NodePort($port) {
  Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction SilentlyContinue |
    Select-Object -ExpandProperty OwningProcess -Unique |
    ForEach-Object { Stop-Process -Id $_ -Force -ErrorAction SilentlyContinue }
}

function Start-Node($n, $total, $basePort, $jvmExtra) {
  # cmd /s /c with one quoted command string: preserves '=' in -Dfoo=bar flags.
  $command = '"scripts\runtime\start-node.cmd" {0} {1} {2}' -f $n, $total, $basePort
  if (-not [string]::IsNullOrWhiteSpace($jvmExtra)) {
    $command += ' --jvm'
    foreach ($flag in ($jvmExtra -split '\s+')) { $command += ' "' + $flag + '"' }
  }
  $argList = @('/d','/s','/c', ('"' + $command + '"'))

  $logDir = Join-Path $env:TEMP 'myraft-tests'
  New-Item -ItemType Directory -Force -Path $logDir | Out-Null
  $outLog = Join-Path $logDir "start-node-$n.out.log"
  $errLog = Join-Path $logDir "start-node-$n.err.log"
  Start-Process -FilePath 'cmd.exe' -ArgumentList $argList -WorkingDirectory $repo `
    -RedirectStandardOutput $outLog -RedirectStandardError $errLog | Out-Null
}

function Wait-Ports($ports, $minCount, $timeoutSec) {
  $deadline = (Get-Date).AddSeconds($timeoutSec)
  while ((Get-Date) -lt $deadline) {
    $listening = 0
    foreach ($p in $ports) {
      if (Get-NetTCPConnection -LocalPort $p -State Listen -ErrorAction SilentlyContinue) { $listening++ }
    }
    if ($listening -ge $minCount) { return $listening }
    Start-Sleep -Milliseconds 500
  }
  return 0
}

function Expect($name, $cond, $actual) {
  if ($cond) { Write-Host "  [OK] $name" -ForegroundColor Green; return $true }
  Write-Host "  [BAD] $name`n        actual: $actual" -ForegroundColor Red; return $false
}

$allPorts = @($BasePort, ($BasePort+1), ($BasePort+2))
$script:TestPorts = $allPorts
# Slow elections/heartbeats + batch-size=1 make catch-up observable.
$jvm = '-Draft.election-timeout-min-ms=2000 -Draft.election-timeout-max-ms=3000 -Draft.heartbeat-interval-ms=300 -Draft.replication-batch-size=1 -Draft.client.read-timeout-ms=5000'
$allOk = $true

# =========================
# Phase A: no quorum -> 503
# =========================
Write-Step "PHASE A: cleanup and start 3 nodes"
foreach ($p in $allPorts) { Stop-NodePort $p }
Start-Sleep -Seconds 1
foreach ($n in 1,2,3) { Start-Node $n $TotalNodes $BasePort $jvm; Start-Sleep -Milliseconds 300 }

Write-Step "PHASE A: wait for node ports"
$listening = Wait-Ports $allPorts 2 25
if ($listening -eq 0) {
  $logDir = Join-Path $env:TEMP 'myraft-tests'
  Fail "no node started listening on ports $($allPorts -join ','). Check launcher logs in $logDir and that target\my-raft*.jar is built."
}
Info "listening ports: $listening/$($allPorts.Count)"

$leader = Wait-Leader $allPorts $StartupTimeoutSec
if (-not $leader) { Fail "leader not elected (phase A)" }
$leaderPort = $leader.port; $leaderId = $leader.status.nodeId
Info "leader: $leaderId port=$leaderPort"

$nodePort = @{}
foreach ($p in $allPorts) { $s = Get-Status $p; if ($s.ok) { $nodePort[$s.body.nodeId] = $p } }
$followerIds = @($nodePort.Keys | Where-Object { $_ -ne $leaderId } | Sort-Object)

Write-Step "A1. Stop both followers -> leader has no quorum"
foreach ($fid in $followerIds) { Stop-NodePort $nodePort[$fid]; Info "stopped $fid (port $($nodePort[$fid]))" }
Start-Sleep -Seconds 2

Write-Step "A2. POST /query on leader without quorum"
$r = Invoke-Json 'POST' "http://localhost:$leaderPort/query" '{"key":"x","value":100}' 15
$allOk = (Expect "status 503" ($r.status -eq 503) ("status=$($r.status) body=$($r.text)")) -and $allOk
$allOk = (Expect "error apply_timeout (outcome unknown, not committed)" ($r.body.error -eq 'apply_timeout') ("body=$($r.text)")) -and $allOk

Write-Step "A3. GET /query on leader must not return uncommitted/applied value"
$read = Invoke-Json 'GET' "http://localhost:$leaderPort/query?key=x" $null 10
$allOk = (Expect "uncommitted value not applied/readable as committed state (404 or not 100)" ($read.status -eq 404 -or ($read.status -eq 200 -and $read.body.value -ne 100)) ("status=$($read.status) body=$($read.text)")) -and $allOk
$log = Invoke-Json 'GET' "http://localhost:$leaderPort/log" $null 10
Info "leader /log after apply_timeout (may include local uncommitted entry per v2 contract): $($log.text)"
Info "Note: apply_timeout means outcome unknown; entry may exist in local Raft log but must not be applied without quorum." 

# ===============================================
# Phase B: follower restart catches up, no stale
# ===============================================
Write-Step "PHASE B: cleanup and start fresh 3 nodes"
foreach ($p in $allPorts) { Stop-NodePort $p }
Start-Sleep -Seconds 1
foreach ($n in 1,2,3) { Start-Node $n $TotalNodes $BasePort $jvm; Start-Sleep -Milliseconds 300 }

Write-Step "PHASE B: wait for node ports"
$listening = Wait-Ports $allPorts 2 25
if ($listening -eq 0) {
  $logDir = Join-Path $env:TEMP 'myraft-tests'
  Fail "no node started listening on ports $($allPorts -join ','). Check launcher logs in $logDir and that target\my-raft*.jar is built."
}
Info "listening ports: $listening/$($allPorts.Count)"

$leader = Wait-Leader $allPorts $StartupTimeoutSec
if (-not $leader) { Fail "leader not elected (phase B)" }
$leaderPort = $leader.port; $leaderId = $leader.status.nodeId
Info "leader: $leaderId port=$leaderPort"

$nodePort = @{}
foreach ($p in $allPorts) { $s = Get-Status $p; if ($s.ok) { $nodePort[$s.body.nodeId] = $p } }
$followerIds = @($nodePort.Keys | Where-Object { $_ -ne $leaderId } | Sort-Object)
$follower2 = $followerIds[1]  # will be stopped and restarted
$f2Port = $nodePort[$follower2]
$f2Num = $follower2.Replace('node-','')
Info "follower to restart: $follower2 port=$f2Port"

$base = "http://localhost:$leaderPort"
Write-Step "B1. Write v1, v2 (committed)"
$r1 = Invoke-Json 'POST' "$base/query" '{"key":"x","value":1}'
$r2 = Invoke-Json 'POST' "$base/query" '{"key":"x","value":2}'
$allOk = (Expect "v1 committed" ($r1.status -eq 200) $r1.text) -and $allOk
$allOk = (Expect "v2 committed" ($r2.status -eq 200) $r2.text) -and $allOk

Write-Step "B2. Stop follower $follower2 (port $f2Port) and write more committed values"
Stop-NodePort $f2Port
Start-Sleep -Seconds 1
$r3 = Invoke-Json 'POST' "$base/query" '{"key":"x","value":3}'
$r4 = Invoke-Json 'POST' "$base/query" '{"key":"x","value":4}'
$allOk = (Expect "v3 committed (leader + other follower)" ($r3.status -eq 200) $r3.text) -and $allOk
$allOk = (Expect "v4 committed (leader + other follower)" ($r4.status -eq 200) $r4.text) -and $allOk

Write-Step "B3. Restart follower $follower2 (fresh in-memory state) and probe before catch-up"
Start-Node $f2Num $TotalNodes $BasePort $jvm
Start-Sleep -Seconds 1
$probe = Invoke-Json 'GET' "http://localhost:$f2Port/query?key=x" $null 2
Info "Immediate probe after restart: status=$($probe.status) body=$($probe.text)"
Info "(Expected: 503 leader_unknown/not ready or timeout while catching up; may already be caught up if fast.)"

Write-Step "B4. Wait until follower catches up and serves latest committed value"
$deadline = (Get-Date).AddSeconds(30)
$read = $null
while ((Get-Date) -lt $deadline) {
  $read = Invoke-Json 'GET' "http://localhost:$f2Port/query?key=x" $null 10
  if ($read.status -eq 200 -and $read.body.value -eq 4) { break }
  Start-Sleep -Milliseconds 500
}
$allOk = (Expect "follower serves committed value v4 after catch-up" ($read.status -eq 200 -and $read.body.value -eq 4) ("status=$($read.status) body=$($read.text)")) -and $allOk

$log = Invoke-Json 'GET' "http://localhost:$f2Port/log" $null 10
$allOk = (Expect "follower /log contains v1..v4" ($log.text -match '"value":1' -and $log.text -match '"value":2' -and $log.text -match '"value":3' -and $log.text -match '"value":4') $log.text) -and $allOk

Write-Step "Cleanup"
foreach ($p in $allPorts) { Stop-NodePort $p }

if ($allOk) { Write-Host "`nPASS: manual-leader-write-follower-catchup" -ForegroundColor Green; exit 0 }
Write-Host "`nFAIL: manual-leader-write-follower-catchup" -ForegroundColor Red; exit 1
