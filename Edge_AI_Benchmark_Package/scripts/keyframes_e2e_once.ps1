param(
    [string]$BaseUrl = "http://127.0.0.1:8002",
    [string]$VideoId = "",
    [string]$OutDir = "artifacts_option_c",
    [int]$TimeoutSec = 30,
    [int]$JobTimeoutSec = 1800,
    [string]$Method = "interval",
    [int]$IntervalSeconds = 10,
    [int]$ListLimit = 20
)

$ErrorActionPreference = "Stop"
$ProgressPreference = "SilentlyContinue"

$BaseUrl = $BaseUrl.TrimEnd('/')

if (-not $VideoId) {
    throw "Must provide -VideoId"
}

New-Item -ItemType Directory -Force -Path $OutDir | Out-Null
$ts = (Get-Date).ToString("yyyyMMdd_HHmmss")
$runRoot = Join-Path $OutDir "option_c_${ts}"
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

function Invoke-Json([string]$Method, [string]$Uri, [object]$Body, [int]$Timeout) {
    $args = @{ Method = $Method; Uri = $Uri; TimeoutSec = $Timeout }
    if ($Body -ne $null) {
        $args["ContentType"] = "application/json; charset=utf-8"
        $args["Body"] = ($Body | ConvertTo-Json -Compress)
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

function Download-File([string]$Uri, [string]$OutPath, [int]$Timeout) {
    $args = @{ Method = "Get"; Uri = $Uri; TimeoutSec = $Timeout; OutFile = $OutPath }
    if ($iwrHasBasic) {
        $args["UseBasicParsing"] = $true
    }
    Invoke-WebRequest @args | Out-Null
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

Write-Host "[C] GET /health..."
$health = Invoke-RestMethod -Method Get -Uri "$BaseUrl/health" -TimeoutSec $TimeoutSec
Save-Json $health (Join-Path $runRoot "health.json")

Write-Host "[C] POST /videos/{video_id}/keyframes ..."
$reqBody = @{ from_scratch = $false; mode = $Method }
if ($Method -eq "interval") {
    $reqBody["interval_seconds"] = $IntervalSeconds
}

$createResp = Invoke-Json -Method "Post" -Uri "$BaseUrl/videos/$VideoId/keyframes" -Body $reqBody -Timeout $TimeoutSec
Save-Json $createResp (Join-Path $runRoot "keyframes_create_response.json")

$jobId = $null
if ($createResp.Json -and $createResp.Json.job_id) {
    $jobId = [string]$createResp.Json.job_id
}

if ($jobId) {
    Write-Host "[C] waiting keyframes job: $jobId"
    $final = Wait-JobTerminal -JobId $jobId -Timeout $JobTimeoutSec
    Save-Json $final (Join-Path $runRoot "keyframes_job_final.json")
}

Write-Host "[C] GET /videos/{video_id}/keyframes/index ..."
$idx = Invoke-RestMethod -Method Get -Uri "$BaseUrl/videos/$VideoId/keyframes/index" -TimeoutSec $TimeoutSec
Save-Json $idx (Join-Path $runRoot "keyframes_index.json")

Write-Host "[C] GET /videos/{video_id}/keyframes?limit=..."
$list = Invoke-RestMethod -Method Get -Uri "$BaseUrl/videos/$VideoId/keyframes?limit=$ListLimit&method=$Method" -TimeoutSec $TimeoutSec
Save-Json $list (Join-Path $runRoot "keyframes_list.json")

# 下载一张关键帧图片作为证据
$items = $list.items
if ($items -and $items.Count -gt 0) {
    $first = $items[0]
    $kid = [string]$first.id
    $imgUrl = "http://127.0.0.1:8002" + [string]$first.image_url
    $imgPath = Join-Path $runRoot ("keyframe_{0}.jpg" -f $kid)

    Write-Host "[C] Download image: $imgUrl"
    Download-File -Uri $imgUrl -OutPath $imgPath -Timeout $TimeoutSec
}

$meta = [PSCustomObject]@{
    base_url = $BaseUrl
    video_id = $VideoId
    created_at = (Get-Date).ToString("s")
    method = $Method
    interval_seconds = $IntervalSeconds
    out_dir = $runRoot
}
Save-Json $meta (Join-Path $runRoot "meta.json")

Write-Host "Saved: $runRoot"
Write-Host "OK"
