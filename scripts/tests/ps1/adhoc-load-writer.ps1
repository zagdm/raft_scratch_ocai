param(
  [string]$LeaderUrl = 'http://localhost:18080',
  [int]$Start = 11,
  [int]$End = 30,
  [int]$DelayMs = 200,
  [Alias('h','?')][switch]$Help
)

if ($Help) {
  Write-Host "adhoc-load-writer.ps1 - background load writer against an already running cluster (no cluster startup)."
  Write-Host "Starts a PowerShell Job that POSTs /query keys kStart..kEnd to the leader and prints job id."
  Write-Host ""
  Write-Host "Params:"
  Write-Host "  -LeaderUrl <url>  Leader/base node URL (default: http://localhost:18080)"
  Write-Host "  -Start <int>      First key number (default: 11)"
  Write-Host "  -End <int>        Last key number (default: 30)"
  Write-Host "  -DelayMs <int>    Delay between writes, ms (default: 200)"
  Write-Host "  -Help, -h         Show this help"
  exit 0
}

$loader = Start-Job -ScriptBlock {
    param($leader, $start, $end, $delayMs)
    $out = @()
    for ($i = $start; $i -le $end; $i++) {
        $body = @{key=("k"+$i); value=$i} | ConvertTo-Json -Compress
        $t0 = Get-Date
        try {
            $r = Invoke-WebRequest -Uri "$leader/query" -Method Post -ContentType 'application/json' -Body $body -TimeoutSec 15 -UseBasicParsing
            $ms = [int]((Get-Date)-$t0).TotalMilliseconds
            $out += "k$i => $($r.StatusCode) ${ms}ms"
        } catch {
            $ms = [int]((Get-Date)-$t0).TotalMilliseconds
            $resp=$_.Exception.Response
            if($resp){ $sr=New-Object System.IO.StreamReader($resp.GetResponseStream()); $b=$sr.ReadToEnd(); $out += "k$i => $([int]$resp.StatusCode) $b ${ms}ms" }
            else { $out += "k$i => err $($_.Exception.Message) ${ms}ms" }
        }
        Start-Sleep -Milliseconds $delayMs
    }
    return $out
} -ArgumentList $LeaderUrl, $Start, $End, $DelayMs
Write-Output ("job=" + $loader.Id)
