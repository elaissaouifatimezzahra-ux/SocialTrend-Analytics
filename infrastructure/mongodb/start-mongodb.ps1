param([switch]$Admin)
$ErrorActionPreference = 'Stop'
$repo = [IO.Path]::GetFullPath((Join-Path $PSScriptRoot '../..'))
$running = @(docker ps -q --filter label=com.docker.compose.project=socialtrend-a)
$existingMiB = 0
$mongodbRunning = $false
$proxyRunning = $false
if ($running.Count) {
    foreach ($container in (docker inspect $running | ConvertFrom-Json)) {
        $existingMiB += $container.HostConfig.Memory / 1MB
        if ($container.Config.Labels.'com.docker.compose.service' -eq 'mongodb') { $mongodbRunning = $true }
        if ($container.Config.Labels.'com.docker.compose.service' -eq 'mongodb-proxy') { $proxyRunning = $true }
    }
}
$newMiB = 0
if (-not $mongodbRunning) { $newMiB += 640 }
if ($Admin -and -not $proxyRunning) { $newMiB += 64 }
$requiredMiB = $existingMiB + $newMiB + 1024
$windowsRequiredMiB = $requiredMiB
if ($Admin) { $windowsRequiredMiB += 512 } # Host-side Compass allowance, in addition to the system margin.
$freeGiB = (Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory / 1MB
Write-Output "Windows free $freeGiB GiB; required $($windowsRequiredMiB / 1024) GiB"
if ($freeGiB -lt ($windowsRequiredMiB / 1024)) { throw 'Windows memory guard refuses MongoDB' }
$memory = wsl.exe -d docker-desktop --exec cat /proc/meminfo
$available = [regex]::Match(($memory -join "`n"), 'MemAvailable:\s+(\d+)')
if ($LASTEXITCODE -ne 0 -or -not $available.Success -or [long]$available.Groups[1].Value -lt $requiredMiB * 1024) {
    throw 'Docker memory guard refuses MongoDB'
}
$baselinePath = Join-Path $repo 'infrastructure/runtime/mongodb/baseline.json'
if (-not (Test-Path -LiteralPath $baselinePath)) { throw 'Artifact budget baseline required; do not reset an existing baseline' }
$baseline = Get-Content -LiteralPath $baselinePath -Raw | ConvertFrom-Json
$disk = [IO.DriveInfo]::new('C').AvailableFreeSpace
. (Join-Path $PSScriptRoot 'disk-guard.ps1')
$diskBudget = Test-MongoDBDiskBudget -BaselineFreeBytes $baseline.DiskFreeBytes -CurrentFreeBytes $disk
Write-Output "MongoDB disk growth $($diskBudget.GlobalGrowthBytes / 1GB) GiB; safety 2.9 GiB; budget 3 GiB; reserve 12 GiB"
if (-not $diskBudget.Allowed) { throw 'MongoDB disk guard refuses startup' }
& (Join-Path $PSScriptRoot 'prepare-secrets.ps1')
$compose = @('compose', '-f', (Join-Path $repo 'infrastructure/compose.yaml'), '--profile', 'mongodb')
if ($Admin) { $compose += @('--profile', 'mongodb-admin') }
$services = @('mongodb')
if ($Admin) { $services += 'mongodb-proxy' }
& docker @compose up -d --no-deps --pull never @services
if ($LASTEXITCODE -ne 0) { throw 'MongoDB startup failed; do not reset persistent storage' }
