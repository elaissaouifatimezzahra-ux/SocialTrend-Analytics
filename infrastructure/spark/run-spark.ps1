param(
    [ValidateSet('basic', 'hdfs', 'kafka-initial', 'kafka-resume', 'combined')]
    [string]$Mode = 'basic',
    [ValidatePattern('^[a-zA-Z0-9-]{1,40}$')]
    [string]$RunId = ('technical-' + (Get-Date -Format 'yyyyMMdd-HHmmss')),
    [ValidateRange(0, 180)]
    [int]$DemoSeconds = 0,
    [string]$StartingOffsets = 'earliest'
)
$ErrorActionPreference = 'Stop'
$repoRoot = [IO.Path]::GetFullPath((Join-Path $PSScriptRoot '../..'))
$compose = @('compose', '-f', (Join-Path $repoRoot 'infrastructure/compose.yaml'), '--profile', 'spark', '--profile', 'spark-admin')
$running = @(docker ps -q --filter label=com.docker.compose.project=socialtrend-a)
$existingMiB = 0
if ($running.Count) {
    $containers = docker inspect $running | ConvertFrom-Json
    foreach ($container in $containers) {
        if ($container.Config.Labels.'com.docker.compose.service' -eq 'spark-local') {
            throw 'Another Spark application is already running; only one application is allowed'
        }
        $existingMiB += $container.HostConfig.Memory / 1MB
    }
}
$newMiB = 1792
$proxyRunning = @(docker ps -q --filter label=com.docker.compose.project=socialtrend-a --filter label=com.docker.compose.service=spark-ui-proxy).Count -gt 0
if ($DemoSeconds -gt 0 -and -not $proxyRunning) { $newMiB += 64 }
$thresholdGiB = ($existingMiB + $newMiB + 1024) / 1024
$freeGiB = (Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory / 1MB
Write-Output "Windows free: $freeGiB GiB; required: $thresholdGiB GiB"
if ($freeGiB -lt $thresholdGiB) { throw 'Memory guard refuses Spark; no existing service will be stopped automatically' }
$linuxMemory = & wsl.exe -d docker-desktop --exec cat /proc/meminfo
if ($LASTEXITCODE -ne 0) { throw 'Docker MemAvailable cannot be measured' }
$availableMatch = [regex]::Match(($linuxMemory -join "`n"), 'MemAvailable:\s+(\d+)')
if (-not $availableMatch.Success -or [long]$availableMatch.Groups[1].Value -lt (($existingMiB + $newMiB + 1024) * 1024)) {
    throw 'Docker memory guard refuses Spark'
}
if ([IO.DriveInfo]::new('C').AvailableFreeSpace -lt 12GB) { throw 'Disk reserve below 12 GiB' }
$budgetBaseline = Join-Path $repoRoot 'infrastructure/runtime/spark/baseline.json'
if (Test-Path -LiteralPath $budgetBaseline) {
    $budget = Get-Content -LiteralPath $budgetBaseline -Raw | ConvertFrom-Json
    if ($budget.DiskFreeBytes - [IO.DriveInfo]::new('C').AvailableFreeSpace -gt 2.9GB) {
        throw 'Session disk growth exceeds 2.9 GiB safety guard; no cleanup will be performed'
    }
}
if ($DemoSeconds -gt 0) {
    & docker @compose up -d --no-deps --pull never spark-ui-proxy
    if ($LASTEXITCODE -ne 0) { throw 'Spark UI proxy failed to start' }
}
$containerName = "socialtrend-a-spark-$RunId-$Mode".ToLowerInvariant()
Write-Output "Technical container: $containerName (retained after exit)"
& docker @compose run --no-deps --use-aliases --name $containerName spark-local `
    $Mode --run-id $RunId --hold-seconds $DemoSeconds --starting-offsets $StartingOffsets
if ($LASTEXITCODE -ne 0) { throw "Spark application failed ($LASTEXITCODE): $containerName" }
Write-Output "Proof: /work/results/$RunId-$Mode.json in volume socialtrend-a_spark-work"
