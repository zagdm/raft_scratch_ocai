param(
  [string]$BaseUrl = 'http://localhost:18080',
  [Alias('h','?')][switch]$Help
)

if ($Help) {
  Write-Host "adhoc-lock-query-cas.ps1 - quick smoke test against an already running cluster (no cluster startup)."
  Write-Host "Checks: PUT /query -> GET /query -> LOCK -> PUT+CAS while lock held -> GET -> RELEASE -> PUT+CAS after unlock -> GET."
  Write-Host ""
  Write-Host "Params:"
  Write-Host "  -BaseUrl <url>   Target node base URL (default: http://localhost:18080)"
  Write-Host "  -Help, -h        Show this help"
  exit 0
}

function Show($name, [scriptblock]$script) {
  try {
    $r = & $script
    $json = $r | ConvertTo-Json -Compress
    Write-Output "=== $name ==="
    Write-Output $json
  } catch {
    $resp = $_.Exception.Response
    if ($resp) {
      $sr = New-Object System.IO.StreamReader($resp.GetResponseStream())
      $body = $sr.ReadToEnd()
      Write-Output "=== $name ==="
      Write-Output ("HTTP " + [int]$resp.StatusCode + " " + $body)
    } else {
      Write-Output "=== $name ==="
      Write-Output ("ERR " + $_.Exception.Message)
    }
  }
}

Show '1) PUT /query key=res value=1' { Invoke-RestMethod -Method Post -Uri "$BaseUrl/query" -ContentType 'application/json' -Body '{"key":"res","value":1}' }
Show '2) GET /query key=res' { Invoke-RestMethod -Uri "$BaseUrl/query?key=res" }
Show '3) LOCK /lock key=res owner=o1 ttl=30' { Invoke-RestMethod -Method Post -Uri "$BaseUrl/lock" -ContentType 'application/json' -Body '{"key":"res","owner_id":"o1","ttl":30}' }
Show '4) PUT /query key=res value=2 (while locked)' { Invoke-RestMethod -Method Post -Uri "$BaseUrl/query" -ContentType 'application/json' -Body '{"key":"res","value":2}' }
Show '5) CAS /cas key=res expected=2 new=3 (while locked)' { Invoke-RestMethod -Method Post -Uri "$BaseUrl/cas" -ContentType 'application/json' -Body '{"key":"res","expected":2,"new":3}' }
Show '6) GET /query key=res (after writes while locked)' { Invoke-RestMethod -Uri "$BaseUrl/query?key=res" }
Show '7) RELEASE /release key=res owner=o1' { Invoke-RestMethod -Method Post -Uri "$BaseUrl/release" -ContentType 'application/json' -Body '{"key":"res","owner_id":"o1"}' }
Show '8) PUT /query key=res value=10 (after unlock)' { Invoke-RestMethod -Method Post -Uri "$BaseUrl/query" -ContentType 'application/json' -Body '{"key":"res","value":10}' }
Show '9) CAS /cas key=res expected=10 new=11 (after unlock)' { Invoke-RestMethod -Method Post -Uri "$BaseUrl/cas" -ContentType 'application/json' -Body '{"key":"res","expected":10,"new":11}' }
Show '10) GET /query key=res (final)' { Invoke-RestMethod -Uri "$BaseUrl/query?key=res" }
