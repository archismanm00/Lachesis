
[CmdletBinding()]
param(
    [string]$ApiBaseUrl = "http://localhost:8000",
    [string]$ComposeProject = "ece516-final-proj",
    [string]$DataRoot = ".\experiments\data",
    [string]$ResultsDirectory = ".\experiments\results",
    [int]$MeasuredRuns = 5,
    [int]$WarmupRuns = 1,
    [int]$PollSeconds = 5,
    [int]$JobTimeoutMinutes = 360,
    [string]$SparkMaster = "local[2]",
    [string]$MapReduceRunner = "inline"
)

$ErrorActionPreference = "Stop"

# ------------------------------------------------------------
# Project paths and configuration
# ------------------------------------------------------------

$ProjectRoot = (Get-Location).Path
$DataRoot = Join-Path $ProjectRoot $DataRoot
$ResultsDirectory = Join-Path $ProjectRoot $ResultsDirectory
$ApiBaseUrl = $ApiBaseUrl.TrimEnd("/")

$CacheDirectory = Join-Path $DataRoot "cache"
$HourlyDirectory = Join-Path $DataRoot "hourly"
$DailyDirectory = Join-Path $DataRoot "daily"
$WeeklyDirectory = Join-Path $DataRoot "weekly"

$Engines = @("mapreduce", "spark_rdd", "spark_sql")
$Queries = @("event_type_counts", "top_repos", "star_fork_ratio")

$DatasetSpecs = @(
    @{
        Name          = "GHArchive-hourly-2015-01-01-15"
        Granularity   = "hourly"
        Directory     = $HourlyDirectory
        ExpectedFiles = 1
        Files         = @("2015-01-01-15.json.gz")
    },
    @{
        Name          = "GHArchive-daily-2015-01-01"
        Granularity   = "daily"
        Directory     = $DailyDirectory
        ExpectedFiles = 24
        Files         = @()
    },
    @{
        Name          = "GHArchive-weekly-2015-01-01-to-2015-01-07"
        Granularity   = "weekly"
        Directory     = $WeeklyDirectory
        ExpectedFiles = 168
        Files         = @()
    }
)

# ------------------------------------------------------------
# General helpers
# ------------------------------------------------------------

function Write-Section {
    param([string]$Message)

    Write-Host ""
    Write-Host "==================================================" -ForegroundColor Cyan
    Write-Host " $Message" -ForegroundColor Cyan
    Write-Host "==================================================" -ForegroundColor Cyan
}

function Invoke-Api {
    param(
        [string]$Method,
        [string]$Path,
        [object]$Body = $null
    )

    $params = @{
        Method      = $Method
        Uri         = "$ApiBaseUrl$Path"
        TimeoutSec  = 3600
        ErrorAction = "Stop"
    }

    if ($null -ne $Body) {
        $params.ContentType = "application/json"
        $params.Body = ConvertTo-Json -InputObject $Body -Depth 20
    }

    return Invoke-RestMethod @params
}

function Get-JobId {
    param([object]$Job)

    foreach ($field in @("id", "job_id")) {
        $property = $Job.PSObject.Properties[$field]

        if ($null -ne $property -and $property.Value) {
            return [string]$property.Value
        }
    }

    throw "Job submission response did not contain an ID."
}

function Get-PropertyValue {
    param(
        [object]$Object,
        [string[]]$Names
    )

    if ($null -eq $Object) {
        return $null
    }

    foreach ($name in $Names) {
        $property = $Object.PSObject.Properties[$name]

        if ($null -ne $property -and $null -ne $property.Value) {
            return $property.Value
        }
    }

    return $null
}

function Get-ResponseRecords {
    param([object]$Response)

    # Normalize API responses that may be wrapped in one or
    # more single-element arrays.
    $current = $Response

    while (
        $null -ne $current -and
        $current -is [array] -and
        $current.Count -eq 1 -and
        $current[0] -is [array]
    ) {
        $current = $current[0]
    }

    $records = [System.Collections.Generic.List[object]]::new()

    if ($null -eq $current) {
        return , $records.ToArray()
    }

    if ($current -is [array]) {
        foreach ($item in $current) {
            if ($null -ne $item) {
                $records.Add($item)
            }
        }
    }
    else {
        $records.Add($current)
    }

    return , $records.ToArray()
}

# ------------------------------------------------------------
# Create dataset file lists
# ------------------------------------------------------------

foreach ($hour in 0..23) {
    $DatasetSpecs[1].Files += "2015-01-01-$hour.json.gz"
}

foreach ($day in 1..7) {
    $date = "2015-01-{0:D2}" -f $day

    foreach ($hour in 0..23) {
        $DatasetSpecs[2].Files += "$date-$hour.json.gz"
    }
}

# ------------------------------------------------------------
# Check Docker
# ------------------------------------------------------------

Write-Section "CHECKING DOCKER"

if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    throw "Docker CLI is not installed or is not on PATH."
}

cmd.exe /d /c "docker info >NUL 2>&1"
$dockerExitCode = $LASTEXITCODE

if ($dockerExitCode -ne 0) {
    throw "Docker Desktop is not running. Start Docker Desktop and run this script again."
}

Write-Host "Docker daemon is available." -ForegroundColor Green

docker compose version

if ($LASTEXITCODE -ne 0) {
    throw "Docker Compose is unavailable."
}

$composeFiles = @(
    "docker-compose.yml",
    "compose.yml",
    "compose.yaml",
    "docker-compose.yaml"
)

$composeFound = $false

foreach ($file in $composeFiles) {
    if (Test-Path (Join-Path $ProjectRoot $file)) {
        $composeFound = $true
        break
    }
}

if (-not $composeFound) {
    throw "No Docker Compose file was found in the current project root."
}

# ------------------------------------------------------------
# Start existing Compose project
# ------------------------------------------------------------

Write-Section "STARTING LACHESIS DOCKER STACK"

Write-Host "Compose project: $ComposeProject"
Write-Host "Building and starting existing services..."

docker compose -p $ComposeProject up -d --build

if ($LASTEXITCODE -ne 0) {
    throw "Docker Compose failed to start the LACHESIS stack."
}

docker compose -p $ComposeProject ps

# ------------------------------------------------------------
# Download GH Archive data
# ------------------------------------------------------------

Write-Section "DOWNLOADING GH ARCHIVE DATA"

New-Item -ItemType Directory -Force -Path $CacheDirectory | Out-Null
New-Item -ItemType Directory -Force -Path $HourlyDirectory | Out-Null
New-Item -ItemType Directory -Force -Path $DailyDirectory | Out-Null
New-Item -ItemType Directory -Force -Path $WeeklyDirectory | Out-Null
New-Item -ItemType Directory -Force -Path $ResultsDirectory | Out-Null

function Download-GHArchiveFile {
    param([string]$FileName)

    $destination = Join-Path $CacheDirectory $FileName

    if (
        (Test-Path $destination) -and
        (Get-Item $destination).Length -gt 0
    ) {
        return $destination
    }

    $url = "https://data.gharchive.org/$FileName"

    for ($attempt = 1; $attempt -le 3; $attempt++) {
        try {
            Write-Host "Downloading $FileName (attempt $attempt/3)"

            Invoke-WebRequest `
                -Uri $url `
                -OutFile $destination `
                -TimeoutSec 300

            if (
                (Test-Path $destination) -and
                (Get-Item $destination).Length -gt 0
            ) {
                return $destination
            }

            throw "Downloaded file is empty."
        }
        catch {
            if (Test-Path $destination) {
                Remove-Item $destination -Force
            }

            if ($attempt -eq 3) {
                throw "Failed to download $FileName. $($_.Exception.Message)"
            }

            Start-Sleep -Seconds (5 * $attempt)
        }
    }
}

# Download each unique file only once.
$uniqueFiles = @(
    $DatasetSpecs |
    ForEach-Object { $_.Files } |
    Sort-Object -Unique
)

Write-Host "Unique GH Archive files to download: $($uniqueFiles.Count)"

$downloadNumber = 0

foreach ($fileName in $uniqueFiles) {
    $downloadNumber++

    Write-Progress `
        -Activity "Downloading GH Archive" `
        -Status "$downloadNumber of $($uniqueFiles.Count): $fileName" `
        -PercentComplete (($downloadNumber / $uniqueFiles.Count) * 100)

    $null = Download-GHArchiveFile -FileName $fileName
}

Write-Progress -Activity "Downloading GH Archive" -Completed

# Arrange files into the three dataset directories.
foreach ($spec in $DatasetSpecs) {
    foreach ($fileName in $spec.Files) {
        $source = Join-Path $CacheDirectory $fileName
        $destination = Join-Path $spec.Directory $fileName

        Copy-Item -Path $source -Destination $destination -Force
    }

    $actualCount = @(
        Get-ChildItem -Path $spec.Directory -Filter "*.json.gz" -File
    ).Count

    if ($actualCount -ne $spec.ExpectedFiles) {
        throw "Incorrect file count for $($spec.Name): expected $($spec.ExpectedFiles), found $actualCount."
    }

    Write-Host "$($spec.Name): $actualCount files ready." -ForegroundColor Green
}

# ------------------------------------------------------------
# Wait for API
# ------------------------------------------------------------

Write-Section "WAITING FOR FASTAPI"

$apiReady = $false

for ($attempt = 1; $attempt -le 60; $attempt++) {
    try {
        $null = Invoke-Api -Method GET -Path "/api/v1/health"
        $apiReady = $true
        break
    }
    catch {
        Write-Host "Waiting for API... ($attempt/60)"
        Start-Sleep -Seconds 5
    }
}

if (-not $apiReady) {
    docker compose -p $ComposeProject logs --tail 100 api
    throw "API did not become available at $ApiBaseUrl. Check the API container and port mapping."
}

Write-Host "FastAPI is ready." -ForegroundColor Green

# Discover supported engines and queries.
$engineResponse = Invoke-Api -Method GET -Path "/api/v1/engines"
$queryResponse = Invoke-Api -Method GET -Path "/api/v1/queries"

Write-Host "Engine and query definitions retrieved."

# ------------------------------------------------------------
# Multipart dataset upload
# ------------------------------------------------------------

function Upload-Dataset {
    param(
        [hashtable]$Spec
    )

    $multipart = [System.Net.Http.MultipartFormDataContent]::new()
    $client = [System.Net.Http.HttpClient]::new()

    try {
        $nameContent = [System.Net.Http.StringContent]::new($Spec.Name)
        $granularityContent = [System.Net.Http.StringContent]::new($Spec.Granularity)

        $multipart.Add($nameContent, "name")
        $multipart.Add($granularityContent, "granularity")

        $files = @(
            Get-ChildItem -Path $Spec.Directory -Filter "*.json.gz" -File
        )

        foreach ($file in $files) {
            $stream = [System.IO.File]::OpenRead($file.FullName)

            $fileContent = [System.Net.Http.StreamContent]::new($stream)

            $fileContent.Headers.ContentType =
            [System.Net.Http.Headers.MediaTypeHeaderValue]::Parse(
                "application/gzip"
            )

            $multipart.Add($fileContent, "files", $file.Name)
        }

        $response = $client.PostAsync(
            "$ApiBaseUrl/api/v1/datasets",
            $multipart
        ).GetAwaiter().GetResult()

        $responseText = $response.Content.ReadAsStringAsync().
        GetAwaiter().GetResult()

        if (-not $response.IsSuccessStatusCode) {
            throw "Dataset upload failed ($([int]$response.StatusCode)): $responseText"
        }

        return ($responseText | ConvertFrom-Json)
    }
    finally {
        $multipart.Dispose()
        $client.Dispose()
    }
}

# ------------------------------------------------------------
# Register or reuse datasets
# ------------------------------------------------------------

Write-Section "REGISTERING DATASETS"

$datasetResponse = Invoke-Api -Method GET -Path "/api/v1/datasets"

#$registeredDatasets = @(Get-ResponseRecords -Response $datasetResponse)
$registeredDatasets = Get-ResponseRecords -Response $datasetResponse

Write-Host "Existing datasets returned by API: $($registeredDatasets.Count)"

$DatasetMap = @{}

foreach ($spec in $DatasetSpecs) {
    $existing = $null

    # Explicit iteration avoids pipeline selection and
    # accidental array-property expansion.
    foreach ($datasetRecord in $registeredDatasets) {
        if (
            $datasetRecord.name -eq $spec.Name -and
            $datasetRecord.granularity -eq $spec.Granularity
        ) {
            $existing = $datasetRecord
            break
        }
    }

    if ($null -ne $existing) {
        $fileCountValue = Get-PropertyValue `
            -Object $existing `
            -Names @("file_count")

        if ($null -eq $fileCountValue) {
            throw "Dataset '$($spec.Name)' has no file_count field."
        }

        if ($fileCountValue -is [array]) {
            if ($fileCountValue.Count -ne 1) {
                throw "Dataset '$($spec.Name)' returned multiple file_count values."
            }

            $fileCountValue = $fileCountValue[0]
        }

        try {
            $actualFileCount = [int]$fileCountValue
            $expectedFileCount = [int]$spec.ExpectedFiles
        }
        catch {
            throw "Invalid file_count for '$($spec.Name)'. Value: $fileCountValue"
        }

        if ($actualFileCount -ne $expectedFileCount) {
            throw "Existing dataset '$($spec.Name)' has $actualFileCount files; expected $expectedFileCount. Stopping without modifying it."
        }

        if (-not $existing.id) {
            throw "Existing dataset '$($spec.Name)' does not have an ID."
        }

        Write-Host "Reusing $($spec.Name) ($actualFileCount files)" -ForegroundColor Green
        $DatasetMap[$spec.Name] = $existing
        continue
    }

    Write-Host "Uploading $($spec.Name)..."

    $uploaded = Upload-Dataset -Spec $spec

    if (-not $uploaded.id) {
        throw "Upload response for '$($spec.Name)' did not contain a dataset ID."
    }

    Write-Host "Registered dataset ID: $($uploaded.id)" -ForegroundColor Green
    $DatasetMap[$spec.Name] = $uploaded
}

if ($DatasetMap.Count -ne 3) {
    throw "Dataset registration verification failed. Expected 3 datasets, found $($DatasetMap.Count)."
}

Write-Host ""
Write-Host "All three benchmark datasets are registered and verified." -ForegroundColor Green

# ------------------------------------------------------------
# Validate engine and query definitions
# ------------------------------------------------------------

Write-Section "VALIDATING BENCHMARK CONFIGURATION"

function Get-DefinitionNames {
    param([object]$Response)

    $items = @(Get-ResponseRecords -Response $Response)
    $names = [System.Collections.Generic.List[string]]::new()

    foreach ($item in $items) {
        if ($item -is [string]) {
            $names.Add($item)
            continue
        }

        foreach ($field in @("name", "id", "engine", "query")) {
            $value = Get-PropertyValue -Object $item -Names @($field)

            if ($null -ne $value -and "$value".Length -gt 0) {
                $names.Add([string]$value)
                break
            }
        }
    }

    return , $names.ToArray()
}

$availableEngines = @(Get-DefinitionNames -Response $engineResponse)
$availableQueries = @(Get-DefinitionNames -Response $queryResponse)

if ($availableEngines.Count -gt 0) {
    foreach ($engine in $Engines) {
        if ($availableEngines -notcontains $engine) {
            throw "Engine '$engine' was not returned by the API. Available engines: $($availableEngines -join ', ')"
        }
    }
}

if ($availableQueries.Count -gt 0) {
    foreach ($query in $Queries) {
        if ($availableQueries -notcontains $query) {
            throw "Query '$query' was not returned by the API. Available queries: $($availableQueries -join ', ')"
        }
    }
}

Write-Host "Configured engines and queries validated." -ForegroundColor Green

# ------------------------------------------------------------
# Benchmark job helpers
# ------------------------------------------------------------

function Get-JobOptions {
    param(
        [string]$Engine,
        [string]$Query
    )

    $options = @{}

    if ($Query -eq "top_repos") {
        $options.top_k = 10
    }

    if ($Query -eq "star_fork_ratio") {
        $options.top_k = 10
        $options.min_activity = 3
    }

    if ($Engine -eq "mapreduce") {
        $options.runner = $MapReduceRunner
    }
    else {
        $options.master = $SparkMaster
    }

    return $options
}

function Wait-ForJob {
    param([string]$JobId)

    $deadline = (Get-Date).AddMinutes($JobTimeoutMinutes)

    while ((Get-Date) -lt $deadline) {
        $job = Invoke-Api -Method GET -Path "/api/v1/jobs/$JobId"

        Write-Host "  $JobId : $($job.status)"

        if ($job.status -in @("completed", "failed", "cancelled")) {
            return $job
        }

        Start-Sleep -Seconds $PollSeconds
    }

    throw "Job $JobId exceeded its timeout. Campaign stopped to avoid overlapping jobs."
}

# ------------------------------------------------------------
# Create campaign
# ------------------------------------------------------------

Write-Section "EXPERIMENT CAMPAIGN"

$campaign = @()

foreach ($spec in $DatasetSpecs) {
    foreach ($query in $Queries) {
        foreach ($engine in $Engines) {
            for ($i = 1; $i -le $WarmupRuns; $i++) {
                $campaign += @{
                    Dataset    = $spec
                    Engine     = $engine
                    Query      = $query
                    RunType    = "warmup"
                    Repetition = $i
                }
            }

            for ($i = 1; $i -le $MeasuredRuns; $i++) {
                $campaign += @{
                    Dataset    = $spec
                    Engine     = $engine
                    Query      = $query
                    RunType    = "measured"
                    Repetition = $i
                }
            }
        }
    }
}

$totalJobs = $campaign.Count
$expectedJobs = $DatasetSpecs.Count * $Queries.Count * $Engines.Count * ($WarmupRuns + $MeasuredRuns)

if ($totalJobs -ne $expectedJobs) {
    throw "Campaign construction error: expected $expectedJobs jobs, generated $totalJobs."
}

Write-Host "Datasets: $($DatasetSpecs.Count)"
Write-Host "Engines: $($Engines.Count)"
Write-Host "Queries: $($Queries.Count)"
Write-Host "Warm-up runs per configuration: $WarmupRuns"
Write-Host "Measured runs per configuration: $MeasuredRuns"
Write-Host ""
Write-Host "Total jobs: $totalJobs" -ForegroundColor Green
Write-Host ""

$confirmation = Read-Host "Type YES to submit the campaign"

if ($confirmation -cne "YES") {
    Write-Host "Campaign cancelled. Existing datasets remain registered." -ForegroundColor Yellow
    return
}

# ------------------------------------------------------------
# Execute jobs through existing API
# ------------------------------------------------------------

$results = [System.Collections.Generic.List[object]]::new()

$timestamp = Get-Date -Format "yyyyMMdd-HHmmss"
$summaryPath = Join-Path $ResultsDirectory "campaign-$timestamp.csv"

$jobNumber = 0

foreach ($experiment in $campaign) {
    $jobNumber++

    $spec = $experiment.Dataset
    $dataset = $DatasetMap[$spec.Name]

    $engine = $experiment.Engine
    $query = $experiment.Query
    $runType = $experiment.RunType
    $repetition = $experiment.Repetition

    Write-Section "JOB $jobNumber OF $totalJobs"

    Write-Host "Dataset: $($spec.Name)"
    Write-Host "Engine: $engine"
    Write-Host "Query: $query"
    Write-Host "Run: $runType #$repetition"

    $startedAt = Get-Date
    $jobId = $null
    $finalStatus = "submission_failed"
    $errorMessage = $null
    $workerRuntime = $null

    try {
        $payload = @{
            dataset_id = $dataset.id
            engine     = $engine
            query      = $query
            options    = (Get-JobOptions -Engine $engine -Query $query)
        }

        $submitted = Invoke-Api `
            -Method POST `
            -Path "/api/v1/jobs" `
            -Body $payload

        $jobId = Get-JobId -Job $submitted

        Write-Host "Submitted: $jobId" -ForegroundColor Green

        $finished = Wait-ForJob -JobId $jobId

        $finalStatus = [string]$finished.status

        $workerRuntime = Get-PropertyValue `
            -Object $finished `
            -Names @(
            "runtime_seconds",
            "execution_time_seconds",
            "duration_seconds"
        )

        if ($finalStatus -ne "completed") {
            $errorMessage = Get-PropertyValue `
                -Object $finished `
                -Names @("error_message", "error", "message")
        }
    }
    catch {
        $finalStatus = "failed"
        $errorMessage = $_.Exception.Message

        Write-Host "Job failed: $errorMessage" -ForegroundColor Red
    }

    $completedAt = Get-Date

    $row = [PSCustomObject]@{
        Dataset              = $spec.Name
        Granularity          = $spec.Granularity
        Engine               = $engine
        Query                = $query
        RunType              = $runType
        Repetition           = $repetition
        JobId                = $jobId
        Status               = $finalStatus
        StartedAt            = $startedAt.ToString("o")
        CompletedAt          = $completedAt.ToString("o")
        WallClockSeconds     = [math]::Round(
            ($completedAt - $startedAt).TotalSeconds,
            3
        )
        WorkerRuntimeSeconds = $workerRuntime
        Error                = $errorMessage
    }

    $results.Add($row)

    # Persist campaign progress after every job.
    $results | Export-Csv `
        -Path $summaryPath `
        -NoTypeInformation `
        -Encoding UTF8

    Write-Host "Status: $finalStatus"
    Write-Host "Progress saved: $summaryPath"
}

# ------------------------------------------------------------
# Final report
# ------------------------------------------------------------

Write-Section "CAMPAIGN COMPLETE"

$completedCount = @(
    $results | Where-Object { $_.Status -eq "completed" }
).Count

$failedCount = $results.Count - $completedCount

Write-Host "Total jobs: $($results.Count)"
Write-Host "Completed: $completedCount" -ForegroundColor Green
Write-Host "Failed/cancelled: $failedCount" -ForegroundColor Red
Write-Host ""
Write-Host "CSV results: $summaryPath"
Write-Host ""
Write-Host "Your benchmark runs, logs, and metrics are stored"
Write-Host "by the existing LACHESIS backend and database."
Write-Host "Open the LACHESIS frontend to inspect the runs."
