param(
  [string]$LeaderUrl = 'http://localhost:18080',
  [string]$FollowerUrl = 'http://localhost:18081',
  [int]$Start = 32,
  [int]$End = 80,
  [int]$DelayMs = 100,
  [int]$PollCount = 40,
  [int]$PollIntervalSec = 1,
  [Alias('h','?')][switch]$Help
)

if ($Help) {
  Write-Host "adhoc-load-poll-follower.ps1 - load + follower poll against an already running cluster (no cluster startup)."
  Write-Host "Writes kStart..kEnd to leader in background and polls follower /status,/log to observe catch-up; prints summary."
  Write-Host ""
  Write-Host "Params:"
  Write-Host "  -LeaderUrl <url>        Leader/base node URL (default: http://localhost:18080)"
  Write-Host "  -FollowerUrl <url>      Follower node URL to poll (default: http://localhost:18081)"
  Write-Host "  -Start <int>            First key number (default: 32)"
  Write-Host "  -End <int>              Last key number (default: 80)"
  Write-Host "  -DelayMs <int>          Delay between writes, ms (default: 100)"
  Write-Host "  -PollCount <int>        Number of poll iterations (default: 40)"
  Write-Host "  -PollIntervalSec <int>  Seconds between polls (default: 1)"
  Write-Host "  -Help, -h               Show this help"
  exit 0
}

# background loader
$loader = Start-Job -ScriptBlock {
    param($leader, $start, $end, $delayMs)
    $out = @()
    for ($i = $start; $i -le $end; $i++) {
        $body = @{key=("k"+$i); value=$i} | ConvertTo-Json -Compress
        try {
            $r = Invoke-WebRequest -Uri "$leader/query" -Method Post -ContentType 'application/json' -Body $body -TimeoutSec 10 -UseBasicParsing
            $out += [pscustomobject]@{i=$i; status=$r.StatusCode; body=$r.Content}
        } catch {
            $resp=$_.Exception.Response
            if($resp){ $sr=New-Object System.IO.StreamReader($resp.GetResponseStream()); $b=$sr.ReadToEnd(); $out += [pscustomobject]@{i=$i; status=[int]$resp.StatusCode; body=$b} }
            else { $out += [pscustomobject]@{i=$i; status=-1; body=$_.Exception.Message} }
        }
        Start-Sleep -Milliseconds $delayMs
    }
    return $out
} -ArgumentList $LeaderUrl, $Start, $End, $DelayMs

# poll follower
for ($t=0; $t -lt $PollCount; $t++) {
    Start-Sleep -Seconds $PollIntervalSec
    $entry = [ordered]@{t=$t}
    try { $s = Invoke-RestMethod -Uri "$FollowerUrl/status" -TimeoutSec 2; $entry.status = $s.role; $entry.term=$s.currentTerm; $entry.leaderId=$s.leaderId } catch { $entry.status='down' }
    try {
        $lg = Invoke-RestMethod -Uri "$FollowerUrl/log" -TimeoutSec 2
        $arr = @($lg)
        $entry.logCount = $arr.Count
        $entry.hasK31 = [bool](@($arr | Where-Object {$_.key -eq 'k31'}).Count)
        $entry.hasK60 = [bool](@($arr | Where-Object {$_.key -eq 'k60'}).Count)
        $entry.last = if($arr.Count -gt 0){ $arr[-1].key } else { '' }
    } catch {
        $resp=$_.Exception.Response
        if($resp){ $sr=New-Object System.IO.StreamReader($resp.GetResponseStream()); $entry.logErr = ([int]$resp.StatusCode).ToString() + ' ' + $sr.ReadToEnd() }
        else { $entry.logErr='err' }
    }
    Write-Output ("t=$t status=$($entry.status) term=$($entry.term) leader=$($entry.leaderId) logCount=$($entry.logCount) hasK31=$($entry.hasK31) hasK60=$($entry.hasK60) last=$($entry.last) logErr=$($entry.logErr)")
}

$loadRes = @(Receive-Job -Job $loader -Wait)
$ok = @($loadRes | Where-Object {$_.status -eq 200}).Count
$timeout = @($loadRes | Where-Object {$_.status -eq 503}).Count
$other = @($loadRes | Where-Object {$_.status -ne 200 -and $_.status -ne 503}).Count
Write-Output "=== LOAD SUMMARY ==="
Write-Output ("ok=$ok timeout503=$timeout other=$other total=$(@($loadRes).Count)")
$loadRes | Select-Object -First 5 | ForEach-Object { Write-Output ("  first: k$($_.i) => $($_.status)") }
$loadRes | Select-Object -Last 5 | ForEach-Object { Write-Output ("  last:  k$($_.i) => $($_.status)") }
$loadRes | Where-Object {$_.status -ne 200} | Select-Object -First 3 | ForEach-Object { Write-Output ("  firstFail: k$($_.i) => $($_.status) $($_.body)") }
$loadRes | Where-Object {$_.status -eq 200} | Select-Object -Last 1 | ForEach-Object { Write-Output ("  lastOk: k$($_.i) => $($_.status)") }
Remove-Job -Job $loader -Force
