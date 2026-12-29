param(
  [int]$BasePort = 18080,
  [int]$TotalNodes = 3,
  [int]$StartupTimeoutSec = 60,
  [Alias('h','?')][switch]$Help
)

if ($Help) {
  Write-Host "manual-lock-leader-failover.ps1 - self-contained live cluster test (starts/stops nodes)."
  Write-Host "Creates several locks, lets some expire, kills leader, then verifies lock semantics on new leader."
  Write-Host ""
  Write-Host "Combinations:"
  Write-Host "  - k-expired:        TTL elapsed before leader kill -> old owner retired, new owner can acquire"
  Write-Host "  - k-alive:          TTL still active across failover -> lease_held for others, same owner can renew/release"
  Write-Host "  - k-renew:          renewed on new leader -> remains held"
  Write-Host "  - k-rel:            released before failover -> old owner retired, key free"
  Write-Host "  - k-expired-regrab: expired before failover, re-acquired and renewed on new leader"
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
function Fail($msg) { Write-Host "FAIL: $msg" -ForegroundColor Red; Stop-TestPorts; Pop-Location; exit 1 }
function Expect($name, $cond, $actual) {
  if ($cond) { Write-Host "  [OK] $name" -ForegroundColor Green; return $true }
  Write-Host "  [BAD] $name`n        actual: $actual" -ForegroundColor Red; return $false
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
      if ($s.ok -and $s.body.isLeader -eq $true) { return @{ port = $p; status = $s.body } }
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
function Stop-NodePort($port) {
  Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction SilentlyContinue |
    Select-Object -ExpandProperty OwningProcess -Unique |
    ForEach-Object { Stop-Process -Id $_ -Force -ErrorAction SilentlyContinue }
}
function Dump-ClusterState($portsToDump, $label) {
  Write-Host "  -- $label --" -ForegroundColor DarkGray
  foreach ($p in $portsToDump) {
    $s = Invoke-Json 'GET' "http://localhost:$p/status" $null 2
    if ($s.ok) {
      Write-Host ("    port={0} node={1} role={2} term={3} leader={4}" -f $p, $s.body.nodeId, $s.body.role, $s.body.currentTerm, $s.body.leaderId)
    } else {
      Write-Host ("    port={0} unreachable ({1})" -f $p, $s.text) -ForegroundColor DarkYellow
    }
  }
}
function Post-Lock($baseUri, $key, $owner, $ttl) {
  return Invoke-Json 'POST' "$baseUri/lock" ('{"key":"' + $key + '","owner_id":"' + $owner + '","ttl":' + $ttl + '}')
}
function Post-Release($baseUri, $key, $owner) {
  return Invoke-Json 'POST' "$baseUri/release" ('{"key":"' + $key + '","owner_id":"' + $owner + '"}')
}
function Post-Query($baseUri, $key, $value) {
  return Invoke-Json 'POST' "$baseUri/query" ('{"key":"' + $key + '","value":"' + $value + '"}')
}

Push-Location $repo
try {
  Write-Step "Cleanup ports $($ports -join ',')"
  foreach ($p in $ports) { Stop-NodePort $p }
  Start-Sleep -Seconds 1

  Write-Step "Start $TotalNodes nodes (ports $($ports -join ','))"
  foreach ($n in 1..$TotalNodes) { Start-Node $n $TotalNodes $BasePort; Start-Sleep -Milliseconds 300 }

  Write-Step "Wait for node ports"
  $listening = Wait-Ports $ports $TotalNodes 30
  if ($listening -lt $TotalNodes) {
    $logDir = Join-Path $env:TEMP 'myraft-tests'
    Fail "only $listening of $TotalNodes nodes listening. Check launcher logs in $logDir and that target\my-raft*.jar is built."
  }
  Info "listening ports: $listening/$($ports.Count)"

  Write-Step "Wait for leader"
  $leader = Wait-Leader $ports $StartupTimeoutSec
  if (-not $leader) { Fail "leader not elected on ports $($ports -join ',')" }
  $oldLeaderPort = [int]$leader.port
  $oldLeaderId = [string]$leader.status.nodeId
  $oldLeaderUri = "http://localhost:$oldLeaderPort"
  Write-Host "  leader: $oldLeaderId on port $oldLeaderPort term=$($leader.status.currentTerm)" -ForegroundColor Green
  Dump-ClusterState $ports 'initial cluster'

  $allOk = $true

  Write-Step "Prepare KV and locks on leader (mixed TTLs)"
  $r = Post-Query $oldLeaderUri 'kv-before-failover' 'ok'
  $allOk = (Expect "KV PUT before failover" ($r.status -eq 200) $r.text) -and $allOk

  $r = Post-Lock $oldLeaderUri 'k-expired' 'o1' 2
  $allOk = (Expect "lock k-expired ttl=2 o1" ($r.status -eq 200) $r.text) -and $allOk
  $r = Post-Lock $oldLeaderUri 'k-alive' 'o2' 60
  $allOk = (Expect "lock k-alive ttl=60 o2" ($r.status -eq 200) $r.text) -and $allOk
  $r = Post-Lock $oldLeaderUri 'k-renew' 'o1' 60
  $allOk = (Expect "lock k-renew ttl=60 o1" ($r.status -eq 200) $r.text) -and $allOk
  $r = Post-Lock $oldLeaderUri 'k-rel' 'o1' 60
  $allOk = (Expect "lock k-rel ttl=60 o1" ($r.status -eq 200) $r.text) -and $allOk
  $r = Post-Release $oldLeaderUri 'k-rel' 'o1'
  $allOk = (Expect "release k-rel o1 before failover" ($r.status -eq 200) $r.text) -and $allOk
  $r = Post-Lock $oldLeaderUri 'k-expired-regrab' 'o1' 2
  $allOk = (Expect "lock k-expired-regrab ttl=2 o1" ($r.status -eq 200) $r.text) -and $allOk

  $r = Post-Lock $oldLeaderUri 'k-alive' 'o3' 30
  $allOk = (Expect "k-alive blocks o3 before failover (412 lease_held)" ($r.status -eq 412 -and $r.body.error -eq 'lease_held') $r.text) -and $allOk

  Write-Step "Wait for short TTLs to expire (leader still alive)"
  Info "sleeping 2600ms so k-expired/k-expired-regrab expire, k-alive/k-renew stay active"
  Start-Sleep -Milliseconds 2600
  Dump-ClusterState $ports 'before leader stop'

  Write-Step "Stop leader $oldLeaderPort ($oldLeaderId)"
  Stop-NodePort $oldLeaderPort
  $remaining = @($ports | Where-Object { $_ -ne $oldLeaderPort })
  Info "remaining ports: $($remaining -join ',')"

  Write-Step "Wait for new leader"
  $newLeader = Wait-Leader $remaining $StartupTimeoutSec @($oldLeaderPort)
  if (-not $newLeader) { Fail "no new leader elected after stopping $oldLeaderPort" }
  $newLeaderPort = [int]$newLeader.port
  $newLeaderId = [string]$newLeader.status.nodeId
  $newLeaderUri = "http://localhost:$newLeaderPort"
  if ($newLeaderId -eq $oldLeaderId) { Fail "new leader id must differ from stopped leader '$oldLeaderId'" }
  Write-Host "  new leader: $newLeaderId on port $newLeaderPort term=$($newLeader.status.currentTerm)" -ForegroundColor Green
  Dump-ClusterState $remaining 'after re-election'

  Write-Step "Check lock semantics on new leader"

  # k-expired: TTL elapsed -> o1 retired, key free.
  $r = Post-Lock $newLeaderUri 'k-expired' 'o1' 30
  $allOk = (Expect "k-expired old owner o1 retired (412 owner_retired)" ($r.status -eq 412 -and $r.body.error -eq 'owner_retired') $r.text) -and $allOk
  $r = Post-Lock $newLeaderUri 'k-expired' 'o2' 30
  $allOk = (Expect "k-expired acquired by o2" ($r.status -eq 200) $r.text) -and $allOk

  # k-alive: TTL still active -> blocks other owner, same owner renews/releases.
  $r = Post-Lock $newLeaderUri 'k-alive' 'o3' 30
  $allOk = (Expect "k-alive still held by o2 (412 lease_held)" ($r.status -eq 412 -and $r.body.error -eq 'lease_held') $r.text) -and $allOk
  $r = Post-Lock $newLeaderUri 'k-alive' 'o2' 60
  $allOk = (Expect "k-alive renew by o2 on new leader" ($r.status -eq 200) $r.text) -and $allOk
  $r = Post-Release $newLeaderUri 'k-alive' 'o3'
  $allOk = (Expect "k-alive wrong owner release (412 owner_retired)" ($r.status -eq 412 -and $r.body.error -eq 'owner_retired') $r.text) -and $allOk
  $r = Post-Release $newLeaderUri 'k-alive' 'o2'
  $allOk = (Expect "k-alive released by o2 on new leader" ($r.status -eq 200) $r.text) -and $allOk
  $r = Post-Lock $newLeaderUri 'k-alive' 'o3' 30
  $allOk = (Expect "k-alive acquired by o3 after release" ($r.status -eq 200) $r.text) -and $allOk

  # k-renew: active across failover, renewed on new leader.
  $r = Post-Lock $newLeaderUri 'k-renew' 'o1' 60
  $allOk = (Expect "k-renew renewed by o1 on new leader" ($r.status -eq 200) $r.text) -and $allOk
  $r = Post-Lock $newLeaderUri 'k-renew' 'o2' 30
  $allOk = (Expect "k-renew still blocks o2 (412 lease_held)" ($r.status -eq 412 -and $r.body.error -eq 'lease_held') $r.text) -and $allOk

  # k-rel: released before failover.
  $r = Post-Lock $newLeaderUri 'k-rel' 'o1' 30
  $allOk = (Expect "k-rel old owner o1 retired (412 owner_retired)" ($r.status -eq 412 -and $r.body.error -eq 'owner_retired') $r.text) -and $allOk
  $r = Post-Lock $newLeaderUri 'k-rel' 'o2' 30
  $allOk = (Expect "k-rel free for o2 after failover" ($r.status -eq 200) $r.text) -and $allOk

  # k-expired-regrab: expired before failover, re-acquired and renewed on new leader.
  $r = Post-Lock $newLeaderUri 'k-expired-regrab' 'o1' 30
  $allOk = (Expect "k-expired-regrab old owner o1 retired (412 owner_retired)" ($r.status -eq 412 -and $r.body.error -eq 'owner_retired') $r.text) -and $allOk
  $r = Post-Lock $newLeaderUri 'k-expired-regrab' 'o2' 60
  $allOk = (Expect "k-expired-regrab acquired by o2 on new leader" ($r.status -eq 200) $r.text) -and $allOk
  $r = Post-Lock $newLeaderUri 'k-expired-regrab' 'o2' 60
  $allOk = (Expect "k-expired-regrab renew by o2 on new leader" ($r.status -eq 200) $r.text) -and $allOk
  $r = Post-Lock $newLeaderUri 'k-expired-regrab' 'o1' 30
  $allOk = (Expect "k-expired-regrab blocks o1 after re-grab (412 lease_held)" ($r.status -eq 412 -and $r.body.error -eq 'lease_held') $r.text) -and $allOk

  # KV survives failover.
  $r = Invoke-Json 'GET' "$newLeaderUri/query?key=kv-before-failover"
  $allOk = (Expect "KV read after failover" ($r.status -eq 200 -and $r.body.value -eq 'ok') $r.text) -and $allOk
  $r = Post-Query $newLeaderUri 'after-failover' 'v2'
  $allOk = (Expect "new leader accepts write after failover" ($r.status -eq 200) $r.text) -and $allOk

  if (-not $allOk) { Fail "one or more checks failed" }
  Write-Host "`nALL CHECKS PASSED (lock semantics survive leader failover)." -ForegroundColor Green
  exit 0
}
finally {
  Write-Step "Cleanup"
  foreach ($p in $ports) { Stop-NodePort $p }
  Pop-Location
}
