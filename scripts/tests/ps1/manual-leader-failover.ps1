param(
  [int]$BasePort = 18080,
  [int]$TotalNodes = 3,
  [int]$StartupTimeoutSec = 60,
  [Alias('h','?')][switch]$Help
)

if ($Help) {
  Write-Host "manual-leader-failover.ps1 - self-contained live cluster test (starts/stops nodes)."
  Write-Host "Writes v1, stops the leader, waits for a new leader, writes v2 and reads both values."
  Write-Host "Restarts the old leader with empty in-memory state: it must come back as a follower and redirect POST /query to the current leader (307)."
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

Write-Step "Cleanup and start $TotalNodes nodes"
foreach ($p in $ports) { Stop-NodePort $p }
Start-Sleep -Seconds 1
foreach ($n in 1..$TotalNodes) { Start-Node $n $TotalNodes $BasePort; Start-Sleep -Milliseconds 300 }

$listening = Wait-Ports $ports $TotalNodes 30
if ($listening -lt $TotalNodes) { Fail "only $listening of $TotalNodes nodes listening" }
$oldLeader = Wait-Leader $ports $StartupTimeoutSec
if (-not $oldLeader) { Fail "no initial leader" }
Info "initial leader: $oldLeader"
$allOk = $true

Write-Step "1. Write v1 to the leader"
$r = Invoke-Json 'POST' "http://localhost:$oldLeader/query" '{"key":"x","value":1}'
$allOk = (Expect "v1 committed" ($r.status -eq 200) "status=$($r.status) body=$($r.text)") -and $allOk

Write-Step "2. Stop the leader and wait for a new one"
Stop-NodePort $oldLeader
Info "stopped $oldLeader"
$newLeader = Wait-Leader $ports 30 @($oldLeader)
if (-not $newLeader) { Fail "no new leader elected after stopping $oldLeader" }
Info "new leader: $newLeader"
$allOk = (Expect "new leader differs from old" ($newLeader -ne $oldLeader) "old=$oldLeader new=$newLeader") -and $allOk

Write-Step "3. Write v2 and read both values from the new leader"
$newBase = "http://localhost:$newLeader"
$r = Invoke-Json 'POST' "$newBase/query" '{"key":"x","value":2}'
$allOk = (Expect "v2 committed on new leader" ($r.status -eq 200) "status=$($r.status) body=$($r.text)") -and $allOk
$r = Invoke-Json 'GET' "$newBase/query?key=x"
$allOk = (Expect "new leader reads value 2" ($r.status -eq 200 -and $r.body.value -eq 2) $r.text) -and $allOk

Write-Step "4. Restart the old leader (fresh in-memory state)"
$oldNode = ($oldLeader - $BasePort + 1)
Start-Node $oldNode $TotalNodes $BasePort
$ready = $false
for ($t = 0; $t -lt 40; $t++) {
  Start-Sleep -Milliseconds 500
  $s = Invoke-Json 'GET' "http://localhost:$oldLeader/status" $null 2
  if ($s.ok -and $s.body.role -eq 'FOLLOWER' -and $s.body.leaderId -eq "node-$($newLeader - $BasePort + 1)") { $ready = $true; break }
}
$allOk = (Expect "old leader came back as follower of new leader" $ready "port=$oldLeader") -and $allOk

Write-Step "5. Follower write redirect"
$r = Invoke-Json 'POST' "http://localhost:$oldLeader/query" '{"key":"redirected","value":9}' 5 $true
$allOk = (Expect "POST /query on follower returns 307" ($r.status -eq 307) "status=$($r.status) body=$($r.text)") -and $allOk
$allOk = (Expect "Location points to new leader" ($r.location -match ":$newLeader/query") "location=$($r.location)") -and $allOk

Write-Step "6. Restarted follower catches up"
$caught = $false
for ($t = 0; $t -lt 20; $t++) {
  $r = Invoke-Json 'GET' "http://localhost:$oldLeader/query?key=x" $null 2
  if ($r.status -eq 200 -and $r.body.value -eq 2) { $caught = $true; break }
  Start-Sleep -Milliseconds 500
}
$allOk = (Expect "restarted follower serves committed value 2" $caught "lastStatus=$($r.status) body=$($r.text)") -and $allOk

Write-Step "Cleanup"
foreach ($p in $ports) { Stop-NodePort $p }

if ($allOk) { Write-Host "`nPASS: manual-leader-failover" -ForegroundColor Green; exit 0 }
Write-Host "`nFAIL: manual-leader-failover" -ForegroundColor Red; exit 1
