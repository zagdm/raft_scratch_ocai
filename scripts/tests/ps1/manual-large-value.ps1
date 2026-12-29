param(
  [int]$BasePort = 18080,
  [int]$TotalNodes = 3,
  [int]$StartupTimeoutSec = 60,
  [int]$ValueSizeBytes = 2097152,
  [Alias('h','?')][switch]$Help
)

if ($Help) {
  Write-Host "manual-large-value.ps1 - self-contained live cluster test (starts/stops nodes)."
  Write-Host "Writes a large value to the leader and verifies it is replicated and readable on every node."
  Write-Host ""
  Write-Host "Params:"
  Write-Host "  -BasePort <int>          Base HTTP port (default: 18080; uses BasePort..BasePort+N-1)"
  Write-Host "  -TotalNodes <int>        Cluster size (default: 3)"
  Write-Host "  -StartupTimeoutSec <int> Leader wait timeout, seconds (default: 60)"
  Write-Host "  -ValueSizeBytes <int>    Size of generated string value in chars/bytes (default: 2097152 = 2 MiB)"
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
function Invoke-Json($method, $uri, $body=$null, $timeoutSec=30) {
  try {
    $params = @{ Method=$method; Uri=$uri; TimeoutSec=$timeoutSec }
    if ($null -ne $body) { $params.ContentType = 'application/json'; $params.Body = $body }
    $r = Invoke-RestMethod @params
    $json = $null
    try { $json = $r | ConvertTo-Json -Compress -Depth 10 } catch { $json = [string]$r }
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
function Wait-Ports($portsToWait, $minCount, $timeoutSec) {
  $deadline = (Get-Date).AddSeconds($timeoutSec)
  while ((Get-Date) -lt $deadline) {
    $listening = 0
    foreach ($p in $portsToWait) {
      if (Get-NetTCPConnection -LocalPort $p -State Listen -ErrorAction SilentlyContinue) { $listening++ }
    }
    if ($listening -ge $minCount) { return $listening }
    Start-Sleep -Milliseconds 500
  }
  return 0
}
function Wait-Leader($portsToCheck, $timeoutSec) {
  $deadline = (Get-Date).AddSeconds($timeoutSec)
  while ((Get-Date) -lt $deadline) {
    foreach ($p in $portsToCheck) {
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
function Sha256Hex($s) {
  $bytes = [System.Text.Encoding]::UTF8.GetBytes($s)
  $sha = [System.Security.Cryptography.SHA256]::Create()
  try {
    return ([System.BitConverter]::ToString($sha.ComputeHash($bytes))).Replace('-', '').ToLowerInvariant()
  } finally {
    $sha.Dispose()
  }
}

Push-Location $repo
try {
  Write-Step "Cleanup and start $TotalNodes nodes"
  foreach ($p in $ports) {
    Get-NetTCPConnection -LocalPort $p -State Listen -ErrorAction SilentlyContinue |
      Select-Object -ExpandProperty OwningProcess -Unique |
      ForEach-Object { Stop-Process -Id $_ -Force -ErrorAction SilentlyContinue }
  }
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

  Write-Step "1. Generate large value ($ValueSizeBytes chars)"
  $large = [string]::new('A', $ValueSizeBytes)
  $expectedLen = $large.Length
  $expectedHash = Sha256Hex $large
  Info "value length=$expectedLen sha256=$expectedHash"

  Write-Step "2. POST /query with large value to leader"
  $payload = (@{ key = 'big'; value = $large } | ConvertTo-Json -Compress -Depth 5)
  Info "request payload bytes (approx): $([System.Text.Encoding]::UTF8.GetByteCount($payload))"
  $write = Invoke-Json 'POST' "$base/query" $payload 60
  $allOk = (Expect "write status 200" ($write.status -eq 200) ("status=$($write.status) body=$($write.text)")) -and $allOk
  $allOk = (Expect "leader_log_index present" ($null -ne $write.body.leader_log_index) $write.text) -and $allOk

  Write-Step "3. POST second large value with different content"
  $large2 = [string]::new('B', $ValueSizeBytes)
  $expectedHash2 = Sha256Hex $large2
  $payload2 = (@{ key = 'big2'; value = $large2 } | ConvertTo-Json -Compress -Depth 5)
  $write2 = Invoke-Json 'POST' "$base/query" $payload2 60
  $allOk = (Expect "second write status 200" ($write2.status -eq 200) ("status=$($write2.status) body=$($write2.text)")) -and $allOk

  Write-Step "4. Read large values from every node (wait for catch-up)"
  foreach ($p in $ports) {
    foreach ($spec in @(
      @{ Key = 'big';  ExpectedLen = $expectedLen; ExpectedHash = $expectedHash;  Label = 'big' },
      @{ Key = 'big2'; ExpectedLen = $expectedLen; ExpectedHash = $expectedHash2; Label = 'big2' }
    )) {
      $deadline = (Get-Date).AddSeconds(30)
      $last = $null
      $actual = $null
      while ((Get-Date) -lt $deadline) {
        $r = Invoke-Json 'GET' "http://localhost:$p/query?key=$($spec.Key)" $null 30
        $last = $r
        if ($r.status -eq 200 -and $null -ne $r.body.value) {
          $actual = [string]$r.body.value
          if ($actual.Length -eq $spec.ExpectedLen) { break }
        }
        Start-Sleep -Milliseconds 300
      }
      if ($null -eq $actual) {
        $allOk = (Expect "node $p key=$($spec.Label) readable" $false ("status=$($last.status) body=$($last.text)")) -and $allOk
        continue
      }
      $lenOk = ($actual.Length -eq $spec.ExpectedLen)
      $hash = Sha256Hex $actual
      $hashOk = ($hash -eq $spec.ExpectedHash)
      $allOk = (Expect "node $p key=$($spec.Label) length=$($spec.ExpectedLen)" $lenOk "len=$($actual.Length)") -and $allOk
      $allOk = (Expect "node $p key=$($spec.Label) sha256 match" $hashOk "sha256=$hash expected=$($spec.ExpectedHash)") -and $allOk
    }
  }

  Write-Step "Cleanup"
  foreach ($p in $ports) {
    Get-NetTCPConnection -LocalPort $p -State Listen -ErrorAction SilentlyContinue |
      Select-Object -ExpandProperty OwningProcess -Unique |
      ForEach-Object { Stop-Process -Id $_ -Force -ErrorAction SilentlyContinue }
  }

  if ($allOk) { Write-Host "`nPASS: manual-large-value" -ForegroundColor Green; exit 0 }
  Write-Host "`nFAIL: manual-large-value" -ForegroundColor Red; exit 1
}
finally {
  try { Stop-TestPorts } catch {}
  Pop-Location
}
