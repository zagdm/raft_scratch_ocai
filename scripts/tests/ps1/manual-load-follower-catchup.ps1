param(
  [int]$BasePort = 18080,
  [int]$TotalNodes = 3,
  [int]$StartupTimeoutSec = 60,
  [int]$LoadCount = 40,
  [Alias('h','?')][switch]$Help
)

if ($Help) {
  Write-Host "manual-load-follower-catchup.ps1 - self-contained live cluster test (starts/stops nodes)."
  Write-Host "Stops a follower, writes k1..kN to leader (committed by quorum), restarts follower, polls /status,/log until catch-up, verifies final state via /log and /query."
  Write-Host ""
  Write-Host "Params:"
  Write-Host "  -BasePort <int>          Base HTTP port (default: 18080; uses BasePort..BasePort+2)"
  Write-Host "  -TotalNodes <int>        Cluster size passed to start-node.cmd (default: 3)"
  Write-Host "  -StartupTimeoutSec <int> Leader wait timeout, seconds (default: 60)"
  Write-Host "  -LoadCount <int>         Number of keys to write (default: 40)"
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
    foreach ($p in $ports) { $s = Get-Status $p; if ($s.ok -and $s.body.isLeader -eq $true) { return @{ port=$p; status=$s.body } } }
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
  # Plain "/c \"...\"" with backslash-escaped quotes breaks JVM options on cmd.exe.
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
# batch-size=1 makes replication/catch-up progress visible in polls.
$jvm = '-Draft.election-timeout-min-ms=2000 -Draft.election-timeout-max-ms=3000 -Draft.heartbeat-interval-ms=300 -Draft.replication-batch-size=1 -Draft.client.read-timeout-ms=5000'
$allOk = $true

Write-Step "Cleanup and start 3 nodes"
foreach ($p in $allPorts) { Stop-NodePort $p }
Start-Sleep -Seconds 1
foreach ($n in 1,2,3) { Start-Node $n $TotalNodes $BasePort $jvm; Start-Sleep -Milliseconds 300 }

Write-Step "Wait for node ports"
$listening = Wait-Ports $allPorts 2 25
if ($listening -eq 0) {
  $logDir = Join-Path $env:TEMP 'myraft-tests'
  Fail "no node started listening on ports $($allPorts -join ','). Check launcher logs in $logDir and that target\my-raft*.jar is built."
}
Info "listening ports: $listening/$($allPorts.Count)"

$leader = Wait-Leader $allPorts $StartupTimeoutSec
if (-not $leader) { Fail "leader not elected" }
$leaderPort = $leader.port; $leaderId = $leader.status.nodeId
Info "leader: $leaderId port=$leaderPort"

$nodePort = @{}
foreach ($p in $allPorts) { $s = Get-Status $p; if ($s.ok) { $nodePort[$s.body.nodeId] = $p } }
$followerIds = @($nodePort.Keys | Where-Object { $_ -ne $leaderId } | Sort-Object)
$follower = $followerIds[0]
$followerPort = $nodePort[$follower]
$followerNum = $follower.Replace('node-','')
Info "observed follower: $follower port=$followerPort"

Write-Step "1. Stop follower so it misses writes"
Stop-NodePort $followerPort
Start-Sleep -Seconds 1

Write-Step "2. Write $LoadCount keys to leader while follower is down (committed by quorum of 2)"
$okCount = 0; $failCount = 0
for ($i = 1; $i -le $LoadCount; $i++) {
  $body = '{"key":"k' + $i + '","value":' + $i + '}'
  $r = Invoke-Json 'POST' "http://localhost:$leaderPort/query" $body 10
  if ($r.status -eq 200) { $okCount++ } else { $failCount++; Info "write k$i failed: status=$($r.status) body=$($r.text)" }
}
$allOk = (Expect "all writes committed (ok=$okCount fail=$failCount)" ($okCount -eq $LoadCount -and $failCount -eq 0) "ok=$okCount fail=$failCount") -and $allOk

Write-Step "3. Restart follower (fresh in-memory state) and observe catch-up"
Start-Node $followerNum $TotalNodes $BasePort $jvm
Start-Sleep -Seconds 1

$lastCount = -1
$stable = 0
for ($t = 0; $t -lt 40; $t++) {
  Start-Sleep -Milliseconds 1000
  $s = Get-Status $followerPort
  $log = Invoke-Json 'GET' "http://localhost:$followerPort/log" $null 5
  $count = -1
  $lastKey = ''
  $logErr = ''
  if ($log.ok -and $log.body) {
    $arr = @($log.body)
    $count = $arr.Count
    if ($count -gt 0) { $lastKey = $arr[-1].key }
  } else {
    $logErr = "status=$($log.status) body=$($log.text)"
  }
  $role = if ($s.ok) { $s.body.role } else { 'down' }
  $leaderKnown = if ($s.ok) { $s.body.leaderId } else { '' }
  Write-Host ("  t={0,2}s role={1,-8} leader={2,-7} logCount={3,3} last={4,-6} {5}" -f $t, $role, $leaderKnown, $count, $lastKey, $logErr)
  if ($count -eq $lastCount -and $count -ge $LoadCount) { $stable++ } else { $stable = 0 }
  $lastCount = $count
  if ($stable -ge 2) { break }
}

Write-Step "4. Final assertions on follower"
$finalLog = Invoke-Json 'GET' "http://localhost:$followerPort/log" $null 10
$finalArr = @()
if ($finalLog.ok -and $finalLog.body) { $finalArr = @($finalLog.body) }
$hasK1 = [bool](@($finalArr | Where-Object { $_.key -eq 'k1' }).Count)
$hasLast = [bool](@($finalArr | Where-Object { $_.key -eq ("k$LoadCount") }).Count)
$allOk = (Expect "follower has k1" $hasK1 "hasK1=$hasK1 count=$($finalArr.Count)") -and $allOk
$allOk = (Expect "follower has k$LoadCount" $hasLast "hasK$LoadCount=$hasLast count=$($finalArr.Count)") -and $allOk
$allOk = (Expect "follower log count >= $LoadCount" ($finalArr.Count -ge $LoadCount) "count=$($finalArr.Count)") -and $allOk

$finalRead = Invoke-Json 'GET' "http://localhost:$followerPort/query?key=k$LoadCount" $null 10
$allOk = (Expect "follower GET returns last value" ($finalRead.status -eq 200 -and $finalRead.body.value -eq $LoadCount) $finalRead.text) -and $allOk

Write-Step "Cleanup"
foreach ($p in $allPorts) { Stop-NodePort $p }

if ($allOk) { Write-Host "`nPASS: manual-load-follower-catchup" -ForegroundColor Green; exit 0 }
Write-Host "`nFAIL: manual-load-follower-catchup" -ForegroundColor Red; exit 1
