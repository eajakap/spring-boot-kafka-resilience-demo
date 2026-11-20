param(
    [string] $AppUrl = "http://localhost:8080",
    [string] $MockUrl = "http://localhost:8081",
    [int] $OpenWaitSeconds = 31
)

$ErrorActionPreference = "Stop"
$AppUrl = $AppUrl.TrimEnd("/")
$MockUrl = $MockUrl.TrimEnd("/")

function Get-Response([string] $Url) {
    $output = & curl.exe -sS --max-time 15 -w "`n%{http_code}" $Url
    if ($LASTEXITCODE -ne 0) { throw "curl failed for $Url (exit $LASTEXITCODE)" }
    $lines = @($output)
    if ($lines.Count -lt 2) { throw "Unexpected curl response from $Url" }
    return @{
        Status = [int]$lines[-1]
        Body = ($lines[0..($lines.Count - 2)] -join "`n")
    }
}

function Set-Mode([string] $Mode) {
    $response = Get-Response "$MockUrl/__mode/$Mode"
    if ($response.Status -ne 200) { throw "Could not set mock mode to $Mode" }
}

function Get-CallCount {
    $response = Get-Response "$MockUrl/__stats"
    if ($response.Status -ne 200) { throw "Could not read mock statistics" }
    return [int](($response.Body | ConvertFrom-Json).calls)
}

function Assert-Price($Response, [string] $Cusip) {
    if ($Response.Status -ne 200) {
        throw "Expected HTTP 200 for $Cusip, got $($Response.Status): $($Response.Body)"
    }
    $price = $Response.Body | ConvertFrom-Json
    if ($price.cusip -ne $Cusip -or [decimal]$price.price -ne 101.25 -or -not $price.asOf) {
        throw "Unexpected price response: $($Response.Body)"
    }
}

if ($OpenWaitSeconds -lt 1) { throw "OpenWaitSeconds must be positive" }
$suffix = [guid]::NewGuid().ToString("N").Substring(0, 8)
$cached = "CACHE$suffix"
$uncached = "MISSING$suffix"
$retry = "RETRY$suffix"

Write-Host "Testing $AppUrl using mock $MockUrl"
Set-Mode "ok"
$response = Get-Response "$AppUrl/api/prices/$cached"
Assert-Price $response $cached
if ((Get-CallCount) -ne 1) { throw "The app did not call this mock. Check PRICING_BASE_URL." }
Write-Host "PASS: successful price cached"

Set-Mode "flaky"
$response = Get-Response "$AppUrl/api/prices/$retry"
Assert-Price $response $retry
if ((Get-CallCount) -ne 2) { throw "Expected two upstream calls for the transient failure" }
Write-Host "PASS: transient failure retried"

Set-Mode "notfound"
$response = Get-Response "$AppUrl/api/prices/$cached"
if ($response.Status -lt 400 -or (Get-CallCount) -ne 1) {
    throw "Expected an error and one upstream call for HTTP 404; got HTTP $($response.Status)"
}
Write-Host "PASS: upstream 404 was not retried or masked by the cache"

Set-Mode "down"
$response = Get-Response "$AppUrl/api/prices/$cached"
Assert-Price $response $cached
if ((Get-CallCount) -lt 1) { throw "Expected at least one failing upstream call" }
$response = Get-Response "$AppUrl/api/prices/$uncached"
if ($response.Status -ne 503) { throw "Expected HTTP 503 for uncached price, got $($response.Status)" }
Write-Host "PASS: cached fallback and uncached HTTP 503"

$opened = $false
for ($i = 0; $i -lt 15; $i++) {
    $before = Get-CallCount
    $response = Get-Response "$AppUrl/api/prices/$cached"
    Assert-Price $response $cached
    if ((Get-CallCount) -eq $before) {
        $opened = $true
        break
    }
}
if (-not $opened) { throw "Breaker did not open; check the app's pricing resilience configuration" }
Write-Host "PASS: open breaker rejected upstream calls"

Set-Mode "ok"
Write-Host "Waiting $OpenWaitSeconds seconds for the breaker open period..."
Start-Sleep -Seconds $OpenWaitSeconds
for ($i = 0; $i -lt 3; $i++) {
    $response = Get-Response "$AppUrl/api/prices/$cached"
    Assert-Price $response $cached
}
if ((Get-CallCount) -ne 3) {
    throw "Expected three upstream recovery probes; check the breaker open duration and half-open settings"
}
Write-Host "PASS: three half-open recovery calls reached the mock"
