param(
    [string]$BaseUrl = "http://127.0.0.1:8002",
    [string]$VideoId = "",
    [string]$OutDir = "artifacts_q4_q5_compare",
    [int]$Port = 8080,
    [string]$Q4ModelPath = "F:\\LLAMA\\models\\Qwen2.5-7B-Instruct\\Qwen2.5-7B-Instruct-Q4_K_M.gguf",
    [string]$Q5ModelPath = "",
    [string]$LlamaServerExe = "F:\\LLAMA\\bin\\llama-server.exe",
    [int]$Runs = 5,
    [double]$Temperature = 0.2,
    [int]$MaxTokens = 128,
    [string]$Provider = "openai_local",
    [string]$Model = "llama",
    [string]$Query = "Summarize the video in 3 sentences and include key timestamps.",
    [switch]$ForceSummarize
)

$ErrorActionPreference = "Stop"
$ProgressPreference = "SilentlyContinue"

$BaseUrl = $BaseUrl.TrimEnd('/')

if (-not $VideoId) {
    throw "Must provide -VideoId"
}
if (-not $Q5ModelPath) {
    throw "Must provide -Q5ModelPath (q5_k_m-00001-of-00002.gguf)"
}

New-Item -ItemType Directory -Force -Path $OutDir | Out-Null
$ts = (Get-Date).ToString("yyyyMMdd_HHmmss")
$runRoot = Join-Path $OutDir "q4_q5_${ts}"
New-Item -ItemType Directory -Force -Path $runRoot | Out-Null

function Save-Text($text, $path) {
    $text | Set-Content -Encoding utf8 -Path $path
}

function Save-Json($obj, $path) {
    $obj | ConvertTo-Json -Depth 50 | Set-Content -Encoding utf8 -Path $path
}

$iwrHasBasic = $false
try {
    $iwrHasBasic = (Get-Command Invoke-WebRequest).Parameters.ContainsKey("UseBasicParsing")
} catch {
    $iwrHasBasic = $false
}

function Invoke-WebRaw {
    param(
        [Parameter(Mandatory = $true)][string]$Method,
        [Parameter(Mandatory = $true)][string]$Uri,
        [object]$Body = $null,
        [string]$ContentType = "",
        [int]$TimeoutSec = 60
    )

    $args = @{ Method = $Method; Uri = $Uri; TimeoutSec = $TimeoutSec }
    if ($iwrHasBasic) {
        $args["UseBasicParsing"] = $true
    }

    if ($Body -ne $null) {
        $args["Body"] = ($Body | ConvertTo-Json -Compress)
        $args["ContentType"] = $ContentType
    }

    $resp = Invoke-WebRequest @args
    return [PSCustomObject]@{
        StatusCode = [int]$resp.StatusCode
        Content = $resp.Content
        Raw = $resp
    }
}

function Invoke-WebJson {
    param(
        [Parameter(Mandatory = $true)][string]$Method,
        [Parameter(Mandatory = $true)][string]$Uri,
        [object]$Body = $null,
        [int]$TimeoutSec = 60
    )

    $resp = Invoke-WebRaw -Method $Method -Uri $Uri -Body $Body -ContentType "application/json; charset=utf-8" -TimeoutSec $TimeoutSec
    $json = $null
    if ($resp.Content) {
        $json = $resp.Content | ConvertFrom-Json
    }

    return [PSCustomObject]@{
        StatusCode = $resp.StatusCode
        Json = $json
        Raw = $resp.Raw
        Content = $resp.Content
    }
}

function Wait-Health($timeoutSeconds) {
    $deadline = (Get-Date).AddSeconds($timeoutSeconds)
    while ($true) {
        try {
            $h = Invoke-RestMethod -Method Get -Uri "$BaseUrl/health"
            if ($h -and "$($h.status)" -eq "ok") {
                return $h
            }
        } catch {
        }
        if ((Get-Date) -gt $deadline) {
            throw "Backend not healthy at $BaseUrl (timeout ${timeoutSeconds}s)"
        }
        Start-Sleep -Milliseconds 500
    }
}

function Get-Job($jobId) {
    return Invoke-RestMethod -Method Get -Uri "$BaseUrl/jobs/$jobId"
}

function Wait-JobTerminal($jobId, $timeoutSeconds) {
    $deadline = (Get-Date).AddSeconds($timeoutSeconds)
    while ($true) {
        if ((Get-Date) -gt $deadline) {
            throw "Timeout waiting for terminal status (job_id=$jobId)"
        }
        $j = Get-Job $jobId
        $status = "$($j.status)"
        if ($status -in @("completed", "failed", "cancelled")) {
            return $j
        }
        Start-Sleep -Milliseconds 500
    }
}

function Get-Percentile([double[]]$values, [double]$p) {
    if (-not $values -or $values.Count -le 0) {
        return $null
    }
    $sorted = $values | Sort-Object
    if ($sorted.Count -eq 1) {
        return [double]$sorted[0]
    }

    $pos = $p * ($sorted.Count - 1)
    $idx = [int][math]::Floor($pos)
    $frac = $pos - $idx

    if ($idx -ge ($sorted.Count - 1)) {
        return [double]$sorted[$sorted.Count - 1]
    }
    return [double]$sorted[$idx] + ([double]$sorted[$idx + 1] - [double]$sorted[$idx]) * $frac
}

function Ensure-Port-Free([int]$port) {
    try {
        $conns = Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction Stop
        foreach ($c in $conns) {
            $pid = $c.OwningProcess
            if ($pid -and $pid -gt 0) {
                try {
                    Stop-Process -Id $pid -Force -ErrorAction SilentlyContinue
                } catch {
                }
            }
        }
    } catch {
    }
}

function Start-Llama([string]$label, [string]$modelPath) {
    Ensure-Port-Free $Port

    $subOutDir = Join-Path $runRoot "llama_${label}"
    New-Item -ItemType Directory -Force -Path $subOutDir | Out-Null

    $script = Join-Path $PSScriptRoot "run_llama_server.ps1"
    if (-not (Test-Path -LiteralPath $script)) {
        throw "run_llama_server.ps1 not found at: $script"
    }

    Write-Host "Starting llama-server ($label) ..."
    $resp = & $script -LlamaServerExe $LlamaServerExe -ModelPath $modelPath -Port $Port -CtxSize 4096 -OutDir $subOutDir

    $pidPath = Join-Path $subOutDir "llama_server.pid"
    $llamaPid = $null
    if (Test-Path -LiteralPath $pidPath) {
        try {
            $llamaPid = (Get-Content -LiteralPath $pidPath -ErrorAction Stop | Select-Object -First 1)
        } catch {
            $llamaPid = $null
        }
    }

    return [PSCustomObject]@{
        label = $label
        model_path = $modelPath
        out_dir = $subOutDir
        pid = $llamaPid
        api_base_url = "http://127.0.0.1:$Port/v1"
    }
}

function Stop-Llama([object]$llamaInfo) {
    if (-not $llamaInfo) {
        return
    }

    $llamaPid = $llamaInfo.pid
    if ($llamaPid) {
        try {
            Stop-Process -Id ([int]$llamaPid) -Force -ErrorAction SilentlyContinue
        } catch {
        }
    }

    Ensure-Port-Free $Port
}

function Set-BackendLlmPrefs([string]$localBaseUrl) {
    Write-Host "Setting backend LLM preferences..."
    $prefsBody = @{ provider = $Provider; model = $Model; temperature = $Temperature; max_tokens = $MaxTokens }
    $resp = Invoke-WebJson -Method Put -Uri "$BaseUrl/llm/preferences/default" -Body $prefsBody -TimeoutSec 30
    if ($resp.StatusCode -ne 200) {
        throw "Failed to set LLM preferences. status=$($resp.StatusCode)"
    }
    return $resp.Json
}

function Run-ChatLatency([string]$label, [string]$localBaseUrl) {
    $results = @()

    for ($i = 1; $i -le $Runs; $i++) {
        Write-Host ("[$label] chat run $i/$Runs...")
        $sw = [System.Diagnostics.Stopwatch]::StartNew()
        $resp = Invoke-WebJson -Method Post -Uri "$BaseUrl/chat" -Body @{ video_id = $VideoId; query = $Query; mode = "rag"; top_k = 5; stream = $false } -TimeoutSec 180
        $sw.Stop()

        $ms = [double]$sw.Elapsed.TotalMilliseconds

        $item = [PSCustomObject]@{
            run_index = $i
            elapsed_ms = $ms
            status_code = $resp.StatusCode
            citations_count = if ($resp.Json -and $resp.Json.citations) { $resp.Json.citations.Count } else { 0 }
        }
        $results += $item

        $outPath = Join-Path $runRoot "${label}_chat_run_${i}.json"
        Save-Json ([PSCustomObject]@{ meta = $item; response = $resp.Json }) $outPath

        Start-Sleep -Milliseconds 300
    }

    $values = @($results | ForEach-Object { [double]$_.elapsed_ms })

    return [PSCustomObject]@{
        runs = $results
        p50_ms = Get-Percentile $values 0.5
        p90_ms = Get-Percentile $values 0.9
    }
}

function Parse-OutlineResult($outlineJson) {
    if ($null -eq $outlineJson) {
        return [PSCustomObject]@{ ok = $false; failure_type = "NULL" }
    }

    # 期望：outline 是数组
    $isArray = $false
    try {
        $isArray = ($outlineJson -is [object[]])
    } catch {
        $isArray = $false
    }
    if ($isArray) {
        return [PSCustomObject]@{ ok = $true; failure_type = "" }
    }

    # 兼容：有时服务端可能返回 {raw: ...}
    try {
        if ($outlineJson.PSObject.Properties.Name -contains "raw") {
            return [PSCustomObject]@{ ok = $false; failure_type = "RAW_WRAPPED" }
        }
    } catch {
    }

    return [PSCustomObject]@{ ok = $false; failure_type = "NOT_ARRAY" }
}

function Run-OutlineStability([string]$label) {
    $runs = @()

    for ($i = 1; $i -le $Runs; $i++) {
        Write-Host ("[$label] outline run $i/${Runs}: POST /summarize...")
        # summarize 是异步 job
        $req = Invoke-WebJson -Method Post -Uri "$BaseUrl/videos/$VideoId/summarize" -Body @{ from_scratch = $true } -TimeoutSec 30
        if ($req.StatusCode -ne 202) {
            throw "Expected 202 from /videos/{video_id}/summarize, got $($req.StatusCode)"
        }

        $jobId = $req.Json.job_id
        $final = Wait-JobTerminal $jobId 1800

        Write-Host ("[$label] outline run $i/${Runs}: GET /outline...")
        $outlineResp = Invoke-WebJson -Method Get -Uri "$BaseUrl/videos/$VideoId/outline" -Body $null -TimeoutSec 30
        if ($outlineResp.StatusCode -ne 200) {
            throw "Failed to get outline. status=$($outlineResp.StatusCode)"
        }

        $parse = Parse-OutlineResult $outlineResp.Json

        $item = [PSCustomObject]@{
            run_index = $i
            job_id = $jobId
            job_status = "$($final.status)"
            parse_ok = [bool]$parse.ok
            failure_type = [string]$parse.failure_type
        }
        $runs += $item

        $outPath = Join-Path $runRoot "${label}_outline_run_${i}.json"
        Save-Json ([PSCustomObject]@{ meta = $item; outline = $outlineResp.Json }) $outPath

        Start-Sleep -Milliseconds 300
    }

    $okCount = @($runs | Where-Object { $_.parse_ok }).Count
    $rate = 0.0
    if ($Runs -gt 0) {
        $rate = [double]$okCount / [double]$Runs
    }

    $failureDist = @{}
    foreach ($r in $runs) {
        if (-not $r.parse_ok) {
            $k = [string]$r.failure_type
            if (-not $failureDist.ContainsKey($k)) {
                $failureDist[$k] = 0
            }
            $failureDist[$k] += 1
        }
    }

    return [PSCustomObject]@{
        runs = $runs
        parse_success_rate = $rate
        failure_type_dist = $failureDist
    }
}

Write-Host "BaseUrl: $BaseUrl"
Write-Host "VideoId: $VideoId"

$health = Wait-Health 60
Save-Json $health (Join-Path $runRoot "backend_health.json")

$compare = [PSCustomObject]@{
    meta = [PSCustomObject]@{
        created_at = (Get-Date).ToString("s")
        runs = $Runs
        temperature = $Temperature
        max_tokens = $MaxTokens
        query = $Query
        port = $Port
    }
    q4 = $null
    q5 = $null
}

$llamaQ4 = $null
$llamaQ5 = $null

try {
    $llamaQ4 = Start-Llama -label "q4" -modelPath $Q4ModelPath
    Save-Json $llamaQ4 (Join-Path $runRoot "llama_q4_info.json")

    $prefsQ4 = Set-BackendLlmPrefs -localBaseUrl $llamaQ4.api_base_url
    Save-Json $prefsQ4 (Join-Path $runRoot "prefs_q4_set.json")

    $chatQ4 = Run-ChatLatency -label "q4" -localBaseUrl $llamaQ4.api_base_url
    $outlineQ4 = Run-OutlineStability -label "q4"

    $compare.q4 = [PSCustomObject]@{
        llama = $llamaQ4
        chat_latency = $chatQ4
        outline_stability = $outlineQ4
    }
} finally {
    Stop-Llama $llamaQ4
}

try {
    $llamaQ5 = Start-Llama -label "q5" -modelPath $Q5ModelPath
    Save-Json $llamaQ5 (Join-Path $runRoot "llama_q5_info.json")

    $prefsQ5 = Set-BackendLlmPrefs -localBaseUrl $llamaQ5.api_base_url
    Save-Json $prefsQ5 (Join-Path $runRoot "prefs_q5_set.json")

    $chatQ5 = Run-ChatLatency -label "q5" -localBaseUrl $llamaQ5.api_base_url
    $outlineQ5 = Run-OutlineStability -label "q5"

    $compare.q5 = [PSCustomObject]@{
        llama = $llamaQ5
        chat_latency = $chatQ5
        outline_stability = $outlineQ5
    }
} finally {
    Stop-Llama $llamaQ5
}

$outPath = Join-Path $runRoot "compare_results.json"
Save-Json $compare $outPath

Write-Host "Saved: $outPath"
Write-Host "OK"
