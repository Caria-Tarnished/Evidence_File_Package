param(
    [string]$BaseUrl = "http://127.0.0.1:8002",
    [string]$VideoId = "",
    [string]$OutDir = "artifacts_option_b",
    [int]$TimeoutSec = 30
)

$ErrorActionPreference = "Stop"
$ProgressPreference = "SilentlyContinue"

$BaseUrl = $BaseUrl.TrimEnd('/')

if (-not $VideoId) {
    throw "Must provide -VideoId"
}

New-Item -ItemType Directory -Force -Path $OutDir | Out-Null
$ts = (Get-Date).ToString("yyyyMMdd_HHmmss")
$runRoot = Join-Path $OutDir "option_b_${ts}"
New-Item -ItemType Directory -Force -Path $runRoot | Out-Null

$iwrHasBasic = $false
try {
    $iwrHasBasic = (Get-Command Invoke-WebRequest).Parameters.ContainsKey("UseBasicParsing")
} catch {
    $iwrHasBasic = $false
}

function Save-Json($obj, $path) {
    $obj | ConvertTo-Json -Depth 50 | Set-Content -Encoding utf8 -Path $path
}

function Save-Text($text, $path) {
    $text | Set-Content -Encoding utf8 -Path $path
}

function Get-Raw([string]$Uri) {
    $args = @{ Method = "Get"; Uri = $Uri; TimeoutSec = $TimeoutSec }
    if ($iwrHasBasic) {
        $args["UseBasicParsing"] = $true
    }
    $resp = Invoke-WebRequest @args
    return [PSCustomObject]@{ StatusCode = [int]$resp.StatusCode; Content = $resp.Content }
}

Write-Host "[B] GET /health..."
$health = Invoke-RestMethod -Method Get -Uri "$BaseUrl/health" -TimeoutSec $TimeoutSec
Save-Json $health (Join-Path $runRoot "health.json")

Write-Host "[B] GET /diagnostics..."
$diag = Invoke-RestMethod -Method Get -Uri "$BaseUrl/diagnostics" -TimeoutSec $TimeoutSec
Save-Json $diag (Join-Path $runRoot "diagnostics.json")

# 可选：检查摘要状态
$summaryStatus = $null
try {
    Write-Host "[B] GET /videos/{video_id}/summary..."
    $summary = Invoke-RestMethod -Method Get -Uri "$BaseUrl/videos/$VideoId/summary" -TimeoutSec $TimeoutSec
    $summaryStatus = [string]($summary.status)
    Save-Json $summary (Join-Path $runRoot "video_summary.json")
} catch {
    $summaryStatus = "SUMMARY_GET_FAILED"
}

Write-Host "[B] GET /videos/{video_id}/export/markdown..."
try {
    $md = Get-Raw -Uri "$BaseUrl/videos/$VideoId/export/markdown"
    if ($md.StatusCode -ne 200) {
        throw "Unexpected status: $($md.StatusCode)"
    }
    Save-Text $md.Content (Join-Path $runRoot "summary_export.md")
} catch {
    $err = [PSCustomObject]@{ error = $_.Exception.Message; summary_status = $summaryStatus }
    Save-Json $err (Join-Path $runRoot "export_markdown_error.json")
}

$meta = [PSCustomObject]@{
    base_url = $BaseUrl
    video_id = $VideoId
    created_at = (Get-Date).ToString("s")
    out_dir = $runRoot
    summary_status = $summaryStatus
}
Save-Json $meta (Join-Path $runRoot "meta.json")

Write-Host "Saved: $runRoot"
Write-Host "OK"
