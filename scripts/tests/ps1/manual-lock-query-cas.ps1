param(
  [int]$BasePort = 18080,
  [int]$TotalNodes = 3,
  [int]$StartupTimeoutSec = 60,
  [Alias('h','?')][switch]$Help
)

if ($Help) {
  Write-Host "manual-lock-query-cas.ps1 - self-contained live cluster test (starts/stops nodes)."
  Write-Host "Starts 2 of N nodes, then checks: PUT/GET for string+object, LOCK/renew, PUT+CAS while lock held, conflicting LOCK, wrong-owner release, RELEASE/retired release, PUT+CAS after unlock."
  Write-Host "Shows KV (/query,/cas) independence from lease namespace and CAS/lock error cases (compare_failed, lease_held, lease_changed, owner_retired)."
  Write-Host ""
  Write-Host "Params:"
  Write-Host "  -BasePort <int>          Base HTTP port (default: 18080; uses BasePort, BasePort+1)"
  Write-Host "  -TotalNodes <int>        Cluster size passed to start-node.cmd (default: 3)"
  Write-Host "  -StartupTimeoutSec <int> Leader wait timeout, seconds (default: 60)"
  Write-Host "  -Help, -h                Show this help"
  exit 0
}

$ErrorActionPreference = 'Stop'
$repo = (Resolve-Path (Join-Path $PSScriptRoot '..\..\..')).Path
$startNode = Join-Path $repo 'scripts\runtime\start-node.cmd'
$ports = @($BasePort, ($BasePort + 1))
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

function Invoke-Json($method, $uri, $body=$null) {
  try {
    $params = @{ Method=$method; Uri=$uri; TimeoutSec=5 }
    if ($null -ne $body) { $params.ContentType = 'application/json'; $params.Body = $body }
    $r = Invoke-RestMethod @params
    return @{ ok=$true; status=200; body=$r; json=($r | ConvertTo-Json -Compress -Depth 10) }
  } catch {
    $resp = $_.Exception.Response
    if ($resp) {
      $sr = New-Object System.IO.StreamReader($resp.GetResponseStream())
      $text = $sr.ReadToEnd()
      $obj = $null
      try { $obj = $text | ConvertFrom-Json } catch {}
      return @{ ok=$false; status=[int]$resp.StatusCode; body=$obj; text=$text }
    }
    return @{ ok=$false; status=0; body=$null; text=$_.Exception.Message }
  }
}

function Wait-Leader($ports, $timeoutSec) {
  $deadline = (Get-Date).AddSeconds($timeoutSec)
  while ((Get-Date) -lt $deadline) {
    foreach ($p in $ports) {
      $s = Invoke-Json 'GET' "http://localhost:$p/status"
      if ($s.ok -and $s.body.isLeader -eq $true) { return $p }
    }
    Start-Sleep -Seconds 1
  }
  return $null
}

function Expect($name, $cond, $actual) {
  if ($cond) { Write-Host "  [OK] $name" -ForegroundColor Green; return $true }
  Write-Host "  [BAD] $name`n        actual: $actual" -ForegroundColor Red; return $false
}

function Start-Node($n, $total, $basePort) {
  # cmd /s /c: one quoted command string; Start-Process without -Wait decouples
  # node windows from this script (no console-handle inheritance).
  $command = '"scripts\runtime\start-node.cmd" {0} {1} {2}' -f $n, $total, $basePort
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

# cleanup ports
Write-Step "Cleanup ports $($ports -join ',')"
foreach ($p in $ports) {
  Get-NetTCPConnection -LocalPort $p -State Listen -ErrorAction SilentlyContinue |
    Select-Object -ExpandProperty OwningProcess -Unique |
    ForEach-Object { Stop-Process -Id $_ -Force -ErrorAction SilentlyContinue }
}
Start-Sleep -Seconds 1

# start 2 nodes
Write-Step "Start 2 of $TotalNodes nodes (base port $BasePort)"
foreach ($n in 1,2) { Start-Node $n $TotalNodes $BasePort; Start-Sleep -Milliseconds 300 }

Write-Step "Wait for node ports"
$listening = Wait-Ports $ports 2 25
if ($listening -eq 0) {
  $logDir = Join-Path $env:TEMP 'myraft-tests'
  Fail "no node started listening on ports $($ports -join ','). Check launcher logs in $logDir and that target\my-raft*.jar is built."
}
Info "listening ports: $listening/$($ports.Count)"

Write-Step "Wait for leader (timeout ${StartupTimeoutSec}s)"
$leaderPort = Wait-Leader $ports $StartupTimeoutSec
if (-not $leaderPort) { Fail "leader not elected on ports $($ports -join ',')" }
Write-Host "  leader: http://localhost:$leaderPort"

$base = "http://localhost:$leaderPort"
$allOk = $true

Write-Step "1. POST /query (write initial values: string + object)"
$r = Invoke-Json 'POST' "$base/query" '{"key":"res","value":1}'
$allOk = (Expect "status 200" ($r.status -eq 200) $r.status) -and $allOk
$allOk = (Expect "leader_log_index present" ($null -ne $r.body.leader_log_index) $r.json) -and $allOk
$r = Invoke-Json 'POST' "$base/query" '{"key":"cfg","value":{"mode":"init","retries":1}}'
$allOk = (Expect "cfg write status 200" ($r.status -eq 200) ("status=$($r.status) body=$($r.text)")) -and $allOk

Write-Step "2. GET /query (read initial values)"
$r = Invoke-Json 'GET' "$base/query?key=res"
$allOk = (Expect "res == 1" ($r.status -eq 200 -and $r.body.value -eq 1) $r.json) -and $allOk
$r = Invoke-Json 'GET' "$base/query?key=cfg"
$cfgOk = ($r.status -eq 200 -and $r.body.value.mode -eq 'init' -and [int]$r.body.value.retries -eq 1)
$allOk = (Expect "cfg object round-trips" $cfgOk $r.json) -and $allOk

Write-Step "3. POST /lock (acquire lock res by o1)"
$r = Invoke-Json 'POST' "$base/lock" '{"key":"res","owner_id":"o1","ttl":30}'
$allOk = (Expect "status 200" ($r.status -eq 200) ("status=$($r.status) body=$($r.text)")) -and $allOk

Write-Step "4. POST /lock renew by same owner"
$r = Invoke-Json 'POST' "$base/lock" '{"key":"res","owner_id":"o1","ttl":30}'
$allOk = (Expect "renew status 200" ($r.status -eq 200) ("status=$($r.status) body=$($r.text)")) -and $allOk

Write-Step "5. POST /query while lock is held (KV namespace independent)"
$r = Invoke-Json 'POST' "$base/query" '{"key":"res","value":2}'
$allOk = (Expect "status 200 (PUT not blocked by lock)" ($r.status -eq 200) ("status=$($r.status) body=$($r.text)")) -and $allOk

Write-Step "6. POST /lock by another owner while lock is held"
$r = Invoke-Json 'POST' "$base/lock" '{"key":"res","owner_id":"o2","ttl":30}'
$allOk = (Expect "status 412 lease_held" ($r.status -eq 412 -and $r.body.error -eq 'lease_held') ("status=$($r.status) body=$($r.text)")) -and $allOk

Write-Step "7. POST /cas while lock is held (independent) + mismatched CAS"
$r = Invoke-Json 'POST' "$base/cas" '{"key":"res","expected":999,"new":-1}'
$allOk = (Expect "CAS mismatch 412 compare_failed" ($r.status -eq 412 -and $r.body.error -eq 'compare_failed') ("status=$($r.status) body=$($r.text)")) -and $allOk
$r = Invoke-Json 'POST' "$base/cas" '{"key":"res","expected":2,"new":3}'
$allOk = (Expect "CAS success 200 (not blocked by lock)" ($r.status -eq 200) ("status=$($r.status) body=$($r.text)")) -and $allOk

Write-Step "8. GET /query after writes while lock is held"
$r = Invoke-Json 'GET' "$base/query?key=res"
$allOk = (Expect "value == 3" ($r.status -eq 200 -and $r.body.value -eq 3) $r.json) -and $allOk

Write-Step "9. POST /release wrong owner while held"
$r = Invoke-Json 'POST' "$base/release" '{"key":"res","owner_id":"o2"}'
$allOk = (Expect "status 412 lease_changed" ($r.status -eq 412 -and $r.body.error -eq 'lease_changed') ("status=$($r.status) body=$($r.text)")) -and $allOk

Write-Step "10. POST /release by owner"
$r = Invoke-Json 'POST' "$base/release" '{"key":"res","owner_id":"o1"}'
$allOk = (Expect "status 200" ($r.status -eq 200) ("status=$($r.status) body=$($r.text)")) -and $allOk

Write-Step "11. POST /release again (retired owner token)"
$r = Invoke-Json 'POST' "$base/release" '{"key":"res","owner_id":"o1"}'
$allOk = (Expect "status 412 owner_retired" ($r.status -eq 412 -and $r.body.error -eq 'owner_retired') ("status=$($r.status) body=$($r.text)")) -and $allOk

Write-Step "12. POST /query + /cas after unlock (independent key still readable)"
$r = Invoke-Json 'POST' "$base/query" '{"key":"res","value":10}'
$allOk = (Expect "PUT after unlock 200" ($r.status -eq 200) ("status=$($r.status) body=$($r.text)")) -and $allOk
$r = Invoke-Json 'POST' "$base/cas" '{"key":"res","expected":10,"new":11}'
$allOk = (Expect "CAS after unlock 200" ($r.status -eq 200) ("status=$($r.status) body=$($r.text)")) -and $allOk
$r = Invoke-Json 'POST' "$base/cas" '{"key":"cfg","expected":{"mode":"init","retries":1},"new":{"mode":"armed","retries":2}}'
$allOk = (Expect "CAS object key 200" ($r.status -eq 200) ("status=$($r.status) body=$($r.text)")) -and $allOk

Write-Step "13. GET /query final values"
$r = Invoke-Json 'GET' "$base/query?key=res"
$allOk = (Expect "res == 11" ($r.status -eq 200 -and $r.body.value -eq 11) $r.json) -and $allOk
$r = Invoke-Json 'GET' "$base/query?key=cfg"
$cfgOk = ($r.status -eq 200 -and $r.body.value.mode -eq 'armed' -and [int]$r.body.value.retries -eq 2)
$allOk = (Expect "cfg updated" $cfgOk $r.json) -and $allOk

Write-Step "Cleanup"
foreach ($p in $ports) {
  Get-NetTCPConnection -LocalPort $p -State Listen -ErrorAction SilentlyContinue |
    Select-Object -ExpandProperty OwningProcess -Unique |
    ForEach-Object { Stop-Process -Id $_ -Force -ErrorAction SilentlyContinue }
}

if ($allOk) { Write-Host "`nPASS: manual-lock-query-cas" -ForegroundColor Green; exit 0 }
Write-Host "`nFAIL: manual-lock-query-cas" -ForegroundColor Red; exit 1
