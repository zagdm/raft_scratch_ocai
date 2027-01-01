param(
  [int]$BasePort = 18080,
  [int]$TotalNodes = 3,
  [int]$StartupTimeoutSec = 60,
  [Alias('h','?')][switch]$Help
)

if ($Help) {
  Write-Host "manual-leader-failover.ps1 - self-contained live cluster test (starts/stops nodes)."
  Write-Host "Rotates leadership across all nodes in a circle: on each leader step writes a unique key,"
  Write-Host "stops current leader to force re-election, restarts stopped node (fresh in-memory state)"
  Write-Host "and waits for catch-up. Verifies every node was leader at least once and all writes are preserved."
  Write-Host ""
  Write-Host "Params:"
  Write-Host "  -BasePort <int>          Base HTTP port (default: 18080; uses BasePort..BasePort+N-1)"
  Write-Host "  -TotalNodes <int>        Cluster size (default: 3)"
  Write-Host "  -StartupTimeoutSec <int> Leader wait timeout, seconds (default: 60)"
  Write-Host "  -Help, -h                Show this help"
  exit 0
}

$ErrorActionPreference = 'Stop'
$repo = (Resolve-Path (Join-Path $PSScriptRoot '..\..\..')).Path
$ports = @()
for ($n = 1; $n -le $TotalNodes; $n++) { $ports += ($BasePort + $n - 1) }

$script:TestPorts = $ports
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
function Invoke-Json($method, $uri, $body=$null, $timeoutSec=10, $noRedirect=$false) {
  try {
    $params = @{ Method=$method; Uri=$uri; TimeoutSec=$timeoutSec; UseBasicParsing=$true }
    if ($noRedirect) { $params.MaximumRedirection = 0 }
    if ($null -ne $body) { $params.ContentType = 'application/json'; $params.Body = $body }
    $r = Invoke-WebRequest @params
    $text = [string]$r.Content
    $obj = $null
    try { $obj = $text | ConvertFrom-Json } catch {}
    $json = if ($null -ne $obj) { $obj | ConvertTo-Json -Compress -Depth 10 } else { $text }
    $loc = ''
    try { $loc = [string]$r.Headers['Location'] } catch {}
    return @{ ok=$true; status=[int]$r.StatusCode; body=$obj; json=$json; text=$text; location=$loc }
  } catch {
    $resp = $_.Exception.Response
    if ($resp) {
      $sr = New-Object System.IO.StreamReader($resp.GetResponseStream())
      $text = $sr.ReadToEnd()
      $obj = $null
      try { $obj = $text | ConvertFrom-Json } catch {}
      $loc = ''
      try { $loc = [string]$resp.Headers['Location'] } catch {}
      return @{ ok=$false; status=[int]$resp.StatusCode; body=$obj; text=$text; json=$text; location=$loc }
    }
    return @{ ok=$false; status=0; body=$null; text=$_.Exception.Message; json=$_.Exception.Message; location='' }
  }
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
function Wait-Leader($ports, $timeoutSec, $exclude=@()) {
  $deadline = (Get-Date).AddSeconds($timeoutSec)
  while ((Get-Date) -lt $deadline) {
    foreach ($p in $ports) {
      if ($exclude -contains $p) { continue }
      $s = Invoke-Json 'GET' "http://localhost:$p/status" $null 2
      if ($s.ok -and $s.body.isLeader -eq $true) { return $p }
    }
    Start-Sleep -Milliseconds 500
  }
  return $null
}
function Start-Node($n, $total, $basePort) {
  $command = '"scripts\runtime\start-node.cmd" {0} {1} {2}' -f $n, $total, $basePort
  $argList = @('/d','/s','/c', ('"' + $command + '"'))
  $logDir = Join-Path $env:TEMP 'myraft-tests'
  New-Item -ItemType Directory -Force -Path $logDir | Out-Null
  $logSuffix = "$n-$basePort"
  Start-Process -FilePath 'cmd.exe' -ArgumentList $argList -WorkingDirectory $repo `
    -RedirectStandardOutput (Join-Path $logDir "start-node-$logSuffix.out.log") `
    -RedirectStandardError (Join-Path $logDir "start-node-$logSuffix.err.log") | Out-Null
}
function NodeIdForPort($port) { return "node-" + ($port - $BasePort + 1) }
function Wait-FollowerCatchup($port, $leaderPort, $key, $expectedValue, $timeoutSec) {
  $deadline = (Get-Date).AddSeconds($timeoutSec)
  $last = ''
  while ((Get-Date) -lt $deadline) {
    $s = Invoke-Json 'GET' "http://localhost:$port/status" $null 2
    $r = Invoke-Json 'GET' "http://localhost:$port/query?key=$key" $null 2
    $last = "status=$($s.status) role=$($s.body.role) leaderId=$($s.body.leaderId) readStatus=$($r.status) body=$($r.text)"
    $caughtUp = ($s.ok -and $s.body.role -eq 'FOLLOWER' -and $s.body.leaderId -eq (NodeIdForPort $leaderPort) -and $r.status -eq 200 -and [string]$r.body.value -eq [string]$expectedValue)
    if ($caughtUp) { return @{ ok=$true; detail=$last } }
    Start-Sleep -Milliseconds 500
  }
  return @{ ok=$false; detail=$last }
}

if ($TotalNodes -lt 3) { Fail "need at least 3 nodes for quorum-preserving leader rotation" }

Write-Step "Cleanup and start $TotalNodes nodes"
foreach ($p in $ports) { Stop-NodePort $p }
Start-Sleep -Seconds 1
foreach ($n in 1..$TotalNodes) { Start-Node $n $TotalNodes $BasePort; Start-Sleep -Milliseconds 300 }

$listening = Wait-Ports $ports $TotalNodes 30
if ($listening -lt $TotalNodes) { Fail "only $listening of $TotalNodes nodes listening" }
$leader = Wait-Leader $ports $StartupTimeoutSec
if (-not $leader) { Fail "no initial leader" }
Info "initial leader: $leader ( $(NodeIdForPort $leader) )"

$allOk = $true
$seenLeaders = @()
$writes = @()
$stoppedPort = $null

# Rotate leadership until every node has been leader at least once.
# Election winner is not forced; we rotate by stopping current leader and allow extra rounds.
$maxSteps = $TotalNodes * 4
for ($step = 1; $step -le $maxSteps -and $seenLeaders.Count -lt $TotalNodes; $step++) {
  $leader = Wait-Leader $ports $StartupTimeoutSec @($stoppedPort)
  if (-not $leader) { Fail "no leader on rotation step $step (stopped=$stoppedPort)" }

  $leaderNode = NodeIdForPort $leader
  if ($seenLeaders -notcontains $leaderNode) { $seenLeaders += $leaderNode }

  $key = "k$step"
  $value = $step
  Write-Step "$step. Leader $leaderNode writes $key=$value"
  $r = Invoke-Json 'POST' "http://localhost:$leader/query" ('{"key":"' + $key + '","value":' + $value + '}')
  $allOk = (Expect "write $key committed on $leaderNode" ($r.status -eq 200) "status=$($r.status) body=$($r.text)") -and $allOk
  $writes += @{ key=$key; value=$value; leader=$leaderNode; port=$leader }

  # Before stopping this leader, restart previously stopped node and wait for catch-up.
  if ($null -ne $stoppedPort) {
    $restartNode = ($stoppedPort - $BasePort + 1)
    Write-Step "$step. Restart stopped node-$restartNode (fresh in-memory state) and wait for catch-up"
    Start-Node $restartNode $TotalNodes $BasePort
    $lastWrite = $writes[$writes.Count - 1]
    $catch = Wait-FollowerCatchup $stoppedPort $leader $lastWrite.key $lastWrite.value 30
    $allOk = (Expect "restarted node-$restartNode catches up as follower of $leaderNode" $catch.ok $catch.detail) -and $allOk
    $stoppedPort = $null
  }

  # Stop current leader to force next election unless we've already seen every node as leader.
  if ($seenLeaders.Count -lt $TotalNodes) {
    Write-Step "$step. Stop leader $leaderNode to force re-election"
    Stop-NodePort $leader
    $stoppedPort = $leader
    Info "stopped $leader ($leaderNode)"
    Start-Sleep -Seconds 1
  } else {
    Info "all nodes have been leader; keeping cluster running for final checks"
  }
}

Write-Step "Verify every node was leader at least once"
$allOk = (Expect "all $TotalNodes nodes were leaders" ($seenLeaders.Count -eq $TotalNodes) ("seen=" + ($seenLeaders -join ','))) -and $allOk
foreach ($n in 1..$TotalNodes) {
  $id = "node-$n"
  $allOk = (Expect "$id was leader" ($seenLeaders -contains $id) ("seen=" + ($seenLeaders -join ','))) -and $allOk
}

# Restart last stopped node if loop ended in a stopped state (should not with current logic), then final checks.
if ($null -ne $stoppedPort) {
  $restartNode = ($stoppedPort - $BasePort + 1)
  Write-Step "Restart last stopped node-$restartNode"
  Start-Node $restartNode $TotalNodes $BasePort
  $stoppedPort = $null
  Start-Sleep -Seconds 2
}

$finalLeader = Wait-Leader $ports $StartupTimeoutSec
if (-not $finalLeader) { Fail "no leader after rotation" }
Info "final leader: $finalLeader ($(NodeIdForPort $finalLeader))"

Write-Step "Final: every node serves every written value"
foreach ($p in $ports) {
  foreach ($w in $writes) {
    $okRead = $false
    $last = ''
    $deadline = (Get-Date).AddSeconds(20)
    while ((Get-Date) -lt $deadline) {
      $r = Invoke-Json 'GET' "http://localhost:$p/query?key=$($w.key)" $null 2
      $last = "status=$($r.status) body=$($r.text)"
      if ($r.status -eq 200 -and [string]$r.body.value -eq [string]$w.value) { $okRead = $true; break }
      Start-Sleep -Milliseconds 500
    }
    $allOk = (Expect "node $(NodeIdForPort $p) has $($w.key)=$($w.value)" $okRead $last) -and $allOk
  }
}

Write-Step "Final: cluster still accepts writes after rotation"
$finalKey = "k-final"
$finalValue = 999
$r = Invoke-Json 'POST' "http://localhost:$finalLeader/query" ('{"key":"' + $finalKey + '","value":' + $finalValue + '}')
$allOk = (Expect "final write committed" ($r.status -eq 200) "status=$($r.status) body=$($r.text)") -and $allOk
foreach ($p in $ports) {
  $okRead = $false
  $last = ''
  $deadline = (Get-Date).AddSeconds(20)
  while ((Get-Date) -lt $deadline) {
    $r = Invoke-Json 'GET' "http://localhost:$p/query?key=$finalKey" $null 2
    $last = "status=$($r.status) body=$($r.text)"
    if ($r.status -eq 200 -and [string]$r.body.value -eq [string]$finalValue) { $okRead = $true; break }
    Start-Sleep -Milliseconds 500
  }
  $allOk = (Expect "node $(NodeIdForPort $p) has final write" $okRead $last) -and $allOk
}

Write-Step "Cleanup"
foreach ($p in $ports) { Stop-NodePort $p }

if ($allOk) { Write-Host "`nPASS: manual-leader-failover" -ForegroundColor Green; exit 0 }
Write-Host "`nFAIL: manual-leader-failover" -ForegroundColor Red; exit 1
