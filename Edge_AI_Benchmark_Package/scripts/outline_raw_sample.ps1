param(
    [string]$BaseUrl = "http://127.0.0.1:8002",
    [string]$VideoId = "e336730b-3697-47d6-982f-b7b851c2ff51",
    [string]$OutDir = "artifacts_option_outline",
    [int]$TimeoutSec = 30,
    [int]$Runs = 1,
    [int]$SleepMsBetweenRuns = 300
)

$ErrorActionPreference = "Stop"
$ProgressPreference = "SilentlyContinue"

$BaseUrl = $BaseUrl.TrimEnd('/')

New-Item -ItemType Directory -Force -Path $OutDir | Out-Null
$ts = (Get-Date).ToString("yyyyMMdd_HHmmss")
$runRoot = Join-Path $OutDir "outline_${ts}"
if ($Runs -gt 1) {
    $runRoot = Join-Path $OutDir "outline_batch_${ts}"
}
New-Item -ItemType Directory -Force -Path $runRoot | Out-Null

$iwrHasBasic = $false
try {
    $iwrHasBasic = (Get-Command Invoke-WebRequest).Parameters.ContainsKey("UseBasicParsing")
} catch {
    $iwrHasBasic = $false
}

function Save-Text([string]$text, [string]$path) {
    $text | Set-Content -Encoding utf8 -Path $path
}

function Save-Json($obj, [string]$path) {
    $obj | ConvertTo-Json -Depth 80 | Set-Content -Encoding utf8 -Path $path
}

function Try-ParseJson([string]$raw) {
    try {
        $obj = $raw | ConvertFrom-Json -ErrorAction Stop
        return [PSCustomObject]@{ ok = $true; obj = $obj; mode = "direct"; error = "" }
    } catch {
        return [PSCustomObject]@{ ok = $false; obj = $null; mode = "direct"; error = ($_.Exception.Message) }
    }
}

function Strip-CodeFence([string]$s) {
    $t = $s.Trim()
    $fence = ([string]([char]96) + [string]([char]96) + [string]([char]96))

    if (-not $t.StartsWith($fence)) {
        return $t
    }

    $t = $t.Substring($fence.Length)
    $t = $t.TrimStart()

    $newlinePos = $t.IndexOf("`n")
    if ($newlinePos -ge 0) {
        $firstLine = $t.Substring(0, $newlinePos).Trim()
        if ($firstLine -match '^[a-zA-Z0-9_-]+$') {
            $t = $t.Substring($newlinePos + 1)
        }
    }

    $t = $t.Trim()
    if ($t.EndsWith($fence)) {
        $t = $t.Substring(0, $t.Length - $fence.Length)
    }
    return $t.Trim()
}

function Extract-JsonSubstring([string]$s) {
    $t = $s

    $firstObj = $t.IndexOf('{')
    $firstArr = $t.IndexOf('[')

    if ($firstObj -lt 0 -and $firstArr -lt 0) {
        return ""
    }

    if ($firstArr -ge 0 -and ($firstObj -lt 0 -or $firstArr -lt $firstObj)) {
        $start = $firstArr
        $end = $t.LastIndexOf(']')
        if ($end -gt $start) {
            return $t.Substring($start, $end - $start + 1)
        }
        return ""
    }

    $start2 = $firstObj
    $end2 = $t.LastIndexOf('}')
    if ($end2 -gt $start2) {
        return $t.Substring($start2, $end2 - $start2 + 1)
    }

    return ""
}

if ($Runs -lt 1) { $Runs = 1 }

Write-Host "[OUTLINE] GET /health..."
$health = Invoke-RestMethod -Uri "$BaseUrl/health" -TimeoutSec $TimeoutSec
Save-Json $health (Join-Path $runRoot "health.json")

$outlineUrl = "$BaseUrl/videos/$VideoId/outline"

$batch = @()
for ($i = 1; $i -le $Runs; $i++) {
    $idx = $i.ToString("00")
    $oneDir = $runRoot
    if ($Runs -gt 1) {
        $oneDir = Join-Path $runRoot ("run_" + $idx)
        New-Item -ItemType Directory -Force -Path $oneDir | Out-Null
    }

    Write-Host "[OUTLINE] ($i/$Runs) GET $outlineUrl"

    $args = @{ Uri = $outlineUrl; Method = "Get"; TimeoutSec = $TimeoutSec }
    if ($iwrHasBasic) { $args["UseBasicParsing"] = $true }
    $resp = Invoke-WebRequest @args

    $raw = [string]$resp.Content
    Save-Text $raw (Join-Path $oneDir "outline_raw.txt")

    $direct = Try-ParseJson $raw
    $recoveredParse = $null
    $recoverMode = ""

    if (-not $direct.ok) {
        $t1 = Strip-CodeFence $raw
        $recoveredParse = Try-ParseJson $t1
        $recoverMode = "strip_code_fence"

        if (-not $recoveredParse.ok) {
            $sub = Extract-JsonSubstring $t1
            if ($sub) {
                $recoveredParse = Try-ParseJson $sub
                $recoverMode = "extract_substring"
            }
        }
    }

    $directType = ""
    if ($direct.ok -and $direct.obj -ne $null) {
        if ($direct.obj -is [object[]]) { $directType = "array" } else { $directType = "object" }
    }

    $recoverOk = $false
    $recoverType = ""
    $recoverErr = ""
    if ($recoveredParse -ne $null) {
        $recoverOk = [bool]$recoveredParse.ok
        if ($recoverOk -and $recoveredParse.obj -ne $null) {
            if ($recoveredParse.obj -is [object[]]) { $recoverType = "array" } else { $recoverType = "object" }
        }
        $recoverErr = [string]$recoveredParse.error
    }

    $summary = [PSCustomObject]@{
        run_index = [int]$i
        base_url = $BaseUrl
        video_id = $VideoId
        created_at = (Get-Date).ToString("s")
        outline_url = $outlineUrl
        http_status_code = [int]$resp.StatusCode
        raw_len_chars = $raw.Length
        direct_parse_ok = [bool]$direct.ok
        direct_type = $directType
        direct_error = [string]$direct.error
        recover_attempted = [bool](-not $direct.ok)
        recover_mode = $recoverMode
        recover_parse_ok = [bool]$recoverOk
        recover_type = $recoverType
        recover_error = $recoverErr
        out_dir = $oneDir
    }

    Save-Json $summary (Join-Path $oneDir "outline_parse_summary.json")
    $batch += $summary

    if ($i -lt $Runs -and $SleepMsBetweenRuns -gt 0) {
        Start-Sleep -Milliseconds $SleepMsBetweenRuns
    }
}

$directOkCount = @($batch | Where-Object { $_.direct_parse_ok }).Count
$directArrayCount = @($batch | Where-Object { $_.direct_type -eq "array" }).Count
$directObjectCount = @($batch | Where-Object { $_.direct_type -eq "object" }).Count
$recoverOkCount = @($batch | Where-Object { $_.recover_parse_ok }).Count

$batchSummary = [PSCustomObject]@{
    base_url = $BaseUrl
    video_id = $VideoId
    created_at = (Get-Date).ToString("s")
    runs = [int]$Runs
    outline_url = $outlineUrl
    direct_parse_ok_count = [int]$directOkCount
    direct_type_array_count = [int]$directArrayCount
    direct_type_object_count = [int]$directObjectCount
    recover_parse_ok_count = [int]$recoverOkCount
    items = $batch
    out_dir = $runRoot
}
Save-Json $batchSummary (Join-Path $runRoot "summary.json")

Write-Host "[OUTLINE] Saved: $runRoot"
Write-Host "[OUTLINE] runs=$Runs direct_parse_ok=$directOkCount direct_type_array=$directArrayCount direct_type_object=$directObjectCount recover_parse_ok=$recoverOkCount"
Write-Host "OK"

