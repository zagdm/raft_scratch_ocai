param(
  [int]$BasePort = 18080,
  [int]$StartupTimeoutSec = 60,
  [Alias('h','?')][switch]$Help
)

if ($Help) {
  Write-Host "manual-cas-mismatch.ps1 - self-contained live cluster test (starts/stops a single node)."
  Write-Host "Checks CAS failure and success: write x=1; CAS expected=2 -> 412 compare_failed with value unchanged; CAS expected=1 -> 200 with value 3."
  Write-Host ""
  Write-Host "Params:"
  Write-Host "  -BasePort <int>          HTTP port (default: 18080)"
  Write-Host "  -StartupTimeoutSec <int> Leader wait timeout, seconds (default: 60)"
  Write-Host "  -Help, -h                Show this help"
  exit 0
}

$ErrorActionPreference = 'Stop'
$repo = (Resolve-Path (Join-Path $PSScriptRoot '..\..\..')).Path
$port = $BasePort

$script:TestPorts = @($port)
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

Write-Step "Cleanup and start 1 node on port $port"
Stop-NodePort $port
Start-Sleep -Seconds 1
Start-Node 1 1 $port
if (-not (Wait-Leader $port $StartupTimeoutSec)) { Fail "node did not become leader" }
$base = "http://localhost:$port"
$allOk = $true

Write-Step "1. PUT x=1"
$r = Invoke-Json 'POST' "$base/query" '{"key":"x","value":1}'
$allOk = (Expect "status 200" ($r.status -eq 200) "status=$($r.status) body=$($r.text)") -and $allOk

Write-Step "2. CAS expected=2 -> 412 compare_failed"
$r = Invoke-Json 'POST' "$base/cas" '{"key":"x","expected":2,"new":3}'
$allOk = (Expect "status 412 compare_failed" ($r.status -eq 412 -and $r.body.error -eq 'compare_failed') "status=$($r.status) body=$($r.text)") -and $allOk

Write-Step "3. Value unchanged after failed CAS"
$r = Invoke-Json 'GET' "$base/query?key=x"
$allOk = (Expect "value still 1" ($r.status -eq 200 -and $r.body.value -eq 1) $r.text) -and $allOk

Write-Step "4. CAS expected=1 -> 200, value becomes 3"
$r = Invoke-Json 'POST' "$base/cas" '{"key":"x","expected":1,"new":3}'
$allOk = (Expect "status 200" ($r.status -eq 200) "status=$($r.status) body=$($r.text)") -and $allOk
$r = Invoke-Json 'GET' "$base/query?key=x"
$allOk = (Expect "value is 3" ($r.status -eq 200 -and $r.body.value -eq 3) $r.text) -and $allOk

Write-Step "Cleanup"
Stop-NodePort $port

if ($allOk) { Write-Host "`nPASS: manual-cas-mismatch" -ForegroundColor Green; exit 0 }
Write-Host "`nFAIL: manual-cas-mismatch" -ForegroundColor Red; exit 1
