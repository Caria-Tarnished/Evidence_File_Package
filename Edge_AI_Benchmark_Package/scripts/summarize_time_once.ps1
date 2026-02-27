param(
    [string]$BaseUrl = "http://127.0.0.1:8002",
    [string]$VideoId = "",
    [string]$OutDir = "artifacts_option_d",
    [int]$TimeoutSec = 30,
    [int]$JobTimeoutSec = 3600,
    [switch]$FromScratch
)

$ErrorActionPreference = "Stop"
$ProgressPreference = "SilentlyContinue"

$BaseUrl = $BaseUrl.TrimEnd('/')

if (-not $VideoId) {
    throw "Must provide -VideoId"
}

New-Item -ItemType Directory -Force -Path $OutDir | Out-Null
$ts = (Get-Date).ToString("yyyyMMdd_HHmmss")
$runRoot = Join-Path $OutDir "option_d_${ts}"
New-Item -ItemType Directory -Force -Path $runRoot | Out-Null

$iwrHasBasic = $false
try {
    $iwrHasBasic = (Get-Command Invoke-WebRequest).Parameters.ContainsKey("UseBasicParsing")
} catch {
    $iwrHasBasic = $false
}

function Save-Json($obj, $path) {
    $obj | ConvertTo-Json -Depth 80 | Set-Content -Encoding utf8 -Path $path
}

function Invoke-WebJson([string]$Method, [string]$Uri, [object]$Body, [int]$Timeout) {
    $args = @{ Method = $Method; Uri = $Uri; TimeoutSec = $Timeout }
    if ($Body -ne $null) {
        $args["ContentType"] = "application/json; charset=utf-8"
        $args["Body"] = ($Body | ConvertTo-Json -Compress)
    }
    if ($iwrHasBasic) {
        $args["UseBasicParsing"] = $true
    }

    $resp = Invoke-WebRequest @args
    $json = $null
    if ($resp.Content) {
        $json = $resp.Content | ConvertFrom-Json
    }

    return [PSCustomObject]@{
        StatusCode = [int]$resp.StatusCode
        Json = $json
        Content = $resp.Content
    }
}

function Wait-JobTerminal([string]$JobId, [int]$Timeout) {
    $deadline = (Get-Date).AddSeconds($Timeout)
    while ($true) {
        if ((Get-Date) -gt $deadline) {
            throw "Timeout waiting job_id=$JobId"
        }
        $j = Invoke-RestMethod -Method Get -Uri "$BaseUrl/jobs/$JobId" -TimeoutSec $TimeoutSec
        $status = "$($j.status)"
        if ($status -in @("completed", "failed", "cancelled")) {
            return $j
        }
        Start-Sleep -Milliseconds 500
    }
}

Write-Host "[D] GET /health..."
$health = Invoke-RestMethod -Method Get -Uri "$BaseUrl/health" -TimeoutSec $TimeoutSec
Save-Json $health (Join-Path $runRoot "health.json")

Write-Host "[D] POST /videos/{video_id}/summarize..."
$reqBody = @{ from_scratch = [bool]$FromScratch }

$sw = [System.Diagnostics.Stopwatch]::StartNew()
$createResp = Invoke-WebJson -Method "Post" -Uri "$BaseUrl/videos/$VideoId/summarize" -Body $reqBody -Timeout $TimeoutSec
Save-Json $createResp (Join-Path $runRoot "summarize_create_response.json")

$jobId = $null
if ($createResp.Json -and $createResp.Json.job_id) {
    $jobId = [string]$createResp.Json.job_id
}

$final = $null
$note = ""
if ($jobId) {
    Write-Host "[D] waiting summarize job: $jobId"
    $final = Wait-JobTerminal -JobId $jobId -Timeout $JobTimeoutSec
    Save-Json $final (Join-Path $runRoot "summarize_job_final.json")
} else {
    $note = "NO_JOB_ID"
}
$sw.Stop()

Write-Host "[D] GET /videos/{video_id}/summary..."
$summaryResp = Invoke-WebJson -Method "Get" -Uri "$BaseUrl/videos/$VideoId/summary" -Body $null -Timeout $TimeoutSec
Save-Json $summaryResp (Join-Path $runRoot "video_summary.json")

Write-Host "[D] GET /videos/{video_id}/outline..."
$outlineResp = Invoke-WebJson -Method "Get" -Uri "$BaseUrl/videos/$VideoId/outline" -Body $null -Timeout $TimeoutSec
Save-Json $outlineResp (Join-Path $runRoot "video_outline.json")

$outlineIsArray = $false
try {
    $outlineIsArray = ($outlineResp.Json -is [object[]])
} catch {
    $outlineIsArray = $false
}

$timings = [PSCustomObject]@{
    base_url = $BaseUrl
    video_id = $VideoId
    created_at = (Get-Date).ToString("s")
    from_scratch = [bool]$FromScratch
    create_status_code = $createResp.StatusCode
    job_id = $jobId
    job_status = if ($final) { [string]$final.status } else { "" }
    elapsed_ms_total = [double]$sw.Elapsed.TotalMilliseconds
    outline_is_array = [bool]$outlineIsArray
    note = $note
    out_dir = $runRoot
}
Save-Json $timings (Join-Path $runRoot "timings.json")

Write-Host "Saved: $runRoot"
Write-Host "OK"
