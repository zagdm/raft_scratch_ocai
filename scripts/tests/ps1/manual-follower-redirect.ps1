param(
  [int]$BasePort = 18080,
  [int]$TotalNodes = 3,
  [int]$StartupTimeoutSec = 60,
  [Alias('h','?')][switch]$Help
)

if ($Help) {
  Write-Host "manual-follower-redirect.ps1 - self-contained live cluster test (starts/stops nodes)."
  Write-Host "Posts to /query, /cas, /lock and /release on a follower with redirects disabled."
  Write-Host "Each call must return 307 with Location pointing at the leader, and no entry may appear in the follower's local /log."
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

$listening = Wait-Ports $ports $TotalNodes 30
if ($listening -lt $TotalNodes) { Fail "only $listening of $TotalNodes nodes listening" }
$leaderPort = Wait-Leader $ports $StartupTimeoutSec
if (-not $leaderPort) { Fail "leader not elected" }
$followerPort = @($ports | Where-Object { $_ -ne $leaderPort } | Select-Object -First 1)
Info "leader=$leaderPort follower=$followerPort"
$allOk = $true
$fb = "http://localhost:$followerPort"

Write-Step "1. POST /query on follower -> 307 to leader"
$r = Invoke-Json 'POST' "$fb/query" '{"key":"redirect_key","value":7}' 5 $true
$allOk = (Expect "status 307" ($r.status -eq 307) "status=$($r.status) body=$($r.text)") -and $allOk
$allOk = (Expect "Location points to leader /query" ($r.location -match ":$leaderPort/query") "location=$($r.location)") -and $allOk

Write-Step "2. POST /cas on follower -> 307 to leader"
$r = Invoke-Json 'POST' "$fb/cas" '{"key":"redirect_key","expected":0,"new":1}' 5 $true
$allOk = (Expect "status 307" ($r.status -eq 307) "status=$($r.status) body=$($r.text)") -and $allOk
$allOk = (Expect "Location points to leader /cas" ($r.location -match ":$leaderPort/cas") "location=$($r.location)") -and $allOk

Write-Step "3. POST /lock on follower -> 307 to leader"
$r = Invoke-Json 'POST' "$fb/lock" '{"key":"redirect_key","owner_id":"o1","ttl":30}' 5 $true
$allOk = (Expect "status 307" ($r.status -eq 307) "status=$($r.status) body=$($r.text)") -and $allOk
$allOk = (Expect "Location points to leader /lock" ($r.location -match ":$leaderPort/lock") "location=$($r.location)") -and $allOk

Write-Step "4. POST /release on follower -> 307 to leader"
$r = Invoke-Json 'POST' "$fb/release" '{"key":"redirect_key","owner_id":"o1"}' 5 $true
$allOk = (Expect "status 307" ($r.status -eq 307) "status=$($r.status) body=$($r.text)") -and $allOk
$allOk = (Expect "Location points to leader /release" ($r.location -match ":$leaderPort/release") "location=$($r.location)") -and $allOk

Write-Step "5. Follower log has no redirected writes"
Start-Sleep -Seconds 1
$log = Invoke-Json 'GET' "$fb/log" $null 10
$arr = @()
if ($log.ok -and $log.body) { $arr = @($log.body) }
$leaked = [bool](@($arr | Where-Object { $_.key -eq 'redirect_key' }).Count)
$allOk = (Expect "redirect_key absent in follower /log" (-not $leaked) "count=$($arr.Count) leaked=$leaked") -and $allOk

Write-Step "Cleanup"
foreach ($p in $ports) { Stop-NodePort $p }

if ($allOk) { Write-Host "`nPASS: manual-follower-redirect" -ForegroundColor Green; exit 0 }
Write-Host "`nFAIL: manual-follower-redirect" -ForegroundColor Red; exit 1
