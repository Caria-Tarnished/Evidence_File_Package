param(
    [string]$BaseUrl = "http://127.0.0.1:8002",
    [string]$VideoId = "",
    [string]$OutDir = "artifacts_rag_citations_sample",
    [int]$Runs = 5,
    [int]$TimeoutSec = 600,
    [double]$Temperature = 0.2,
    [int]$MaxTokens = 96
)

$ErrorActionPreference = "Stop"
$ProgressPreference = "SilentlyContinue"

$BaseUrl = $BaseUrl.TrimEnd('/')

if (-not $VideoId) {
    throw "Must provide -VideoId"
}

New-Item -ItemType Directory -Force -Path $OutDir | Out-Null
$ts = (Get-Date).ToString("yyyyMMdd_HHmmss")
$runRoot = Join-Path $OutDir "rag_citations_${ts}"
New-Item -ItemType Directory -Force -Path $runRoot | Out-Null

function Save-Json($obj, $path) {
    $obj | ConvertTo-Json -Depth 50 | Set-Content -Encoding utf8 -Path $path
}

function Invoke-Json([string]$Method, [string]$Uri, [object]$Body, [int]$TimeoutSec) {
    $bodyText = $null
    if ($Body -ne $null) {
        $bodyText = ($Body | ConvertTo-Json -Compress)
    }

    $args = @{
        Method = $Method
        Uri = $Uri
        TimeoutSec = $TimeoutSec
    }
    if ($bodyText -ne $null) {
        $args["Body"] = $bodyText
        $args["ContentType"] = "application/json; charset=utf-8"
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

function Get-CitationsCount($json) {
    try {
        if ($json -and $json.citations) {
            return [int]$json.citations.Count
        }
    } catch {
    }
    return 0
}

function Set-BackendPrefs() {
    # 说明：仅设置通用偏好，避免依赖 local_base_url 等实现细节
    Write-Host "Setting backend LLM preferences (max_tokens/temperature)..."
    $body = @{ provider = "openai_local"; model = "llama"; temperature = $Temperature; max_tokens = $MaxTokens }
    $resp = Invoke-Json -Method "Put" -Uri "$BaseUrl/llm/preferences/default" -Body $body -TimeoutSec 20
    if ($resp.StatusCode -ne 200) {
        throw "Failed to set backend preferences. status=$($resp.StatusCode)"
    }
}

# 说明：这里的 query 使用英文，避免本机编码/转义问题
$queries = @(
    "What is the main topic of this video? Provide citations.",
    "List 3 key points discussed in the video. Provide citations.",
    "What is mentioned about timeline or dates? Provide citations.",
    "Who are the people or roles mentioned? Provide citations.",
    "Give a short summary in 2 sentences and include citations."
)

# 若 Runs > 5，则循环复用 query
$results = @()

Set-BackendPrefs

for ($i = 1; $i -le $Runs; $i++) {
    $q = $queries[($i - 1) % $queries.Count]
    Write-Host "[RAG] run $i/$Runs..."

    $sw = [System.Diagnostics.Stopwatch]::StartNew()
    $resp = Invoke-Json -Method "Post" -Uri "$BaseUrl/chat" -Body @{ video_id = $VideoId; query = $q; mode = "rag"; top_k = 5; stream = $false } -TimeoutSec $TimeoutSec
    $sw.Stop()

    $citCount = Get-CitationsCount $resp.Json

    $item = [PSCustomObject]@{
        run_index = $i
        query = $q
        elapsed_ms = [double]$sw.Elapsed.TotalMilliseconds
        status_code = $resp.StatusCode
        citations_count = $citCount
    }

    $results += $item

    $outPath = Join-Path $runRoot ("chat_run_{0}.json" -f $i)
    Save-Json ([PSCustomObject]@{ meta = $item; response = $resp.Json }) $outPath

    Start-Sleep -Milliseconds 300
}

$nonZero = @($results | Where-Object { $_.citations_count -gt 0 }).Count
$coverageRate = 0.0
if ($Runs -gt 0) {
    $coverageRate = [double]$nonZero / [double]$Runs
}

$summary = [PSCustomObject]@{
    meta = [PSCustomObject]@{
        base_url = $BaseUrl
        video_id = $VideoId
        runs = $Runs
        created_at = (Get-Date).ToString("s")
    }
    results = $results
    citations_nonzero_runs = $nonZero
    citations_coverage_rate = $coverageRate
}

$summaryPath = Join-Path $runRoot "summary.json"
Save-Json $summary $summaryPath

Write-Host "Saved: $summaryPath"
Write-Host "OK"
