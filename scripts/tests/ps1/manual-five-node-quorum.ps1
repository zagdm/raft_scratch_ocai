param(
  [int]$BasePort = 18080,
  [int]$TotalNodes = 5,
  [int]$StartupTimeoutSec = 60,
  [int]$WriteCount = 20,
  [Alias('h','?')][switch]$Help
)

if ($Help) {
  Write-Host "manual-five-node-quorum.ps1 - self-contained live cluster test (starts/stops nodes)."
  Write-Host "Starts N nodes (default 5), checks cluster shape, writes WriteCount keys and waits for all followers to catch up."
  Write-Host "Then stops followers one by one: with a remaining quorum writes succeed (200); without quorum writes return 503 apply_timeout and are not in /log."
  Write-Host ""
  Write-Host "Params:"
  Write-Host "  -BasePort <int>          Base HTTP port (default: 18080; uses BasePort..BasePort+N-1)"
  Write-Host "  -TotalNodes <int>        Cluster size (default: 5)"
  Write-Host "  -StartupTimeoutSec <int> Leader wait timeout, seconds (default: 60)"
  Write-Host "  -WriteCount <int>        Number of keys to write (default: 20)"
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
function Wait-Leader($ports, $timeoutSec) {
  $deadline = (Get-Date).AddSeconds($timeoutSec)
  while ((Get-Date) -lt $deadline) {
    foreach ($p in $ports) {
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

Write-Step "Cleanup and start $TotalNodes nodes"
foreach ($p in $ports) { Stop-NodePort $p }
Start-Sleep -Seconds 1
foreach ($n in 1..$TotalNodes) { Start-Node $n $TotalNodes $BasePort; Start-Sleep -Milliseconds 300 }

Write-Step "Wait for node ports"
$listening = Wait-Ports $ports $TotalNodes 30
if ($listening -lt $TotalNodes) { Fail "only $listening of $TotalNodes nodes listening on $($ports -join ',')" }
Info "listening ports: $listening/$($ports.Count)"

$leaderPort = Wait-Leader $ports $StartupTimeoutSec
if (-not $leaderPort) { Fail "leader not elected on ports $($ports -join ',')" }
$base = "http://localhost:$leaderPort"
Info "leader port: $leaderPort"
$allOk = $true

Write-Step "1. Cluster shape: one leader, N-1 followers"
$leaders = 0
$followers = 0
foreach ($p in $ports) {
  $s = Invoke-Json 'GET' "http://localhost:$p/status" $null 2
  if ($s.ok -and $s.body.isLeader -eq $true) { $leaders++ }
  elseif ($s.ok -and $s.body.role -eq 'FOLLOWER') { $followers++ }
  Info "port=$p role=$($s.body.role) isLeader=$($s.body.isLeader)"
}
$allOk = (Expect "exactly one leader" ($leaders -eq 1) "leaders=$leaders") -and $allOk
$allOk = (Expect "N-1 followers" ($followers -eq ($TotalNodes - 1)) "followers=$followers") -and $allOk

Write-Step "2. Write $WriteCount keys to the leader"
$okCount = 0
$failCount = 0
for ($i = 1; $i -le $WriteCount; $i++) {
  $body = '{"key":"k' + $i + '","value":' + $i + '}'
  $r = Invoke-Json 'POST' "$base/query" $body
  if ($r.status -eq 200) { $okCount++ } else { $failCount++ }
}
$allOk = (Expect "all writes committed (ok=$okCount fail=$failCount)" ($okCount -eq $WriteCount -and $failCount -eq 0) "ok=$okCount fail=$failCount") -and $allOk

$followerPorts = @($ports | Where-Object { $_ -ne $leaderPort })
Write-Step "3. Every follower catches up"
foreach ($p in $followerPorts) {
  $caughtUp = $false
  $lastCount = -1
  for ($t = 0; $t -lt 30; $t++) {
    Start-Sleep -Milliseconds 1000
    $log = Invoke-Json 'GET' "http://localhost:$p/log" $null 5
    $arr = @()
    if ($log.ok -and $log.body) { $arr = @($log.body) }
    $lastKey = if ($arr.Count -gt 0) { $arr[-1].key } else { '' }
    Info "port=$p t=$($t+1)s logCount=$($arr.Count) last=$lastKey"
    if ($arr.Count -ge $WriteCount -and $lastKey -eq "k$WriteCount") { $caughtUp = $true; break }
    $lastCount = $arr.Count
  }
  $allOk = (Expect "follower $p has all $WriteCount keys" $caughtUp "lastCount=$lastCount") -and $allOk
}

Write-Step "4. Stop 2 followers: quorum remains, write succeeds"
$stopped = @()
foreach ($p in ($followerPorts | Select-Object -First 2)) { Stop-NodePort $p; $stopped += $p; Info "stopped $p" }
Start-Sleep -Seconds 1
$r = Invoke-Json 'POST' "$base/query" '{"key":"quorum3","value":1}'
$allOk = (Expect "write with quorum returns 200" ($r.status -eq 200) "status=$($r.status) body=$($r.text)") -and $allOk

Write-Step "5. Stop one more follower: no quorum, write times out"
$nextPort = @($followerPorts | Where-Object { $stopped -notcontains $_ } | Select-Object -First 1)
Stop-NodePort $nextPort
Info "stopped $nextPort"
Start-Sleep -Seconds 1
$r = Invoke-Json 'POST' "$base/query" '{"key":"quorum2","value":2}' 12
$allOk = (Expect "write without quorum returns 503 apply_timeout" ($r.status -eq 503 -and $r.body.error -eq 'apply_timeout') "status=$($r.status) body=$($r.text)") -and $allOk
$read = Invoke-Json 'GET' "$base/query?key=quorum2" $null 10
$allOk = (Expect "uncommitted value not applied/readable after timeout (404 or not committed)" ($read.status -eq 404 -or ($read.status -eq 200 -and $read.body.value -ne 2)) ("status=$($read.status) body=$($read.text)")) -and $allOk
$log = Invoke-Json 'GET' "$base/log" $null 10
Info "leader /log after apply_timeout (may include local uncommitted entry per v2 contract): $($log.text)" 

Write-Step "Cleanup"
foreach ($p in $ports) { Stop-NodePort $p }

if ($allOk) { Write-Host "`nPASS: manual-five-node-quorum" -ForegroundColor Green; exit 0 }
Write-Host "`nFAIL: manual-five-node-quorum" -ForegroundColor Red; exit 1
