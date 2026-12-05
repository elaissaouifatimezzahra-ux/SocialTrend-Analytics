$ErrorActionPreference = 'Stop'
$artifactRoot = [IO.Path]::GetFullPath((Join-Path $PSScriptRoot '../runtime/spark'))
$baseline = Get-Content (Join-Path $artifactRoot 'baseline.json') -Raw | ConvertFrom-Json

function Assert-DiskBudget([long]$NextBytes = 0) {
    $free = [IO.DriveInfo]::new('C').AvailableFreeSpace
    $growth = [math]::Max(0, $baseline.DiskFreeBytes - $free)
    if ($free -lt 12GB -or $growth + $NextBytes -gt 3GB) {
        throw "Disk guard: observed growth $growth, next $NextBytes, free $free"
    }
    Write-Output ('Disk growth: {0:N3} GiB; free: {1:N3} GiB' -f ($growth / 1GB), ($free / 1GB))
}

function Get-VerifiedArtifact([string]$Name, [string]$Url, [string]$Algorithm, [string]$Hash, [long]$Bytes) {
    $destination = Join-Path $artifactRoot $Name
    if (-not (Test-Path -LiteralPath $destination)) {
        Assert-DiskBudget $Bytes
        & curl.exe --fail --location --retry 2 --max-time 600 --output "$destination.part" $Url
        if ($LASTEXITCODE -ne 0) { throw "Download failed: $Name" }
        $actual = (Get-FileHash -LiteralPath "$destination.part" -Algorithm $Algorithm).Hash.ToLowerInvariant()
        if ($actual -cne $Hash) { throw "Checksum mismatch: $Name; partial file retained for investigation" }
        Move-Item -LiteralPath "$destination.part" -Destination $destination
    }
    $actual = (Get-FileHash -LiteralPath $destination -Algorithm $Algorithm).Hash.ToLowerInvariant()
    if ($actual -cne $Hash) { throw "Existing artifact checksum mismatch: $Name" }
    Write-Output "Verified $Algorithm $Name $actual"
    Assert-DiskBudget
}

Get-VerifiedArtifact 'spark-3.5.10-bin-hadoop3.tgz' `
    'https://archive.apache.org/dist/spark/spark-3.5.10/spark-3.5.10-bin-hadoop3.tgz' 'SHA512' `
    '45b47b81e28e78ec9604f42615e9dd751f5bfad83cce7e5400d11409bd5425a86748e996496981284312c5f75697606c85c75bca7c7aa09a692b6d4594353e88' 401381421
Get-VerifiedArtifact 'OpenJDK17U-jre_x64_linux_hotspot_17.0.21.1_2.tar.gz' `
    'https://github.com/adoptium/temurin17-binaries/releases/download/jdk-17.0.21.1%2B2/OpenJDK17U-jre_x64_linux_hotspot_17.0.21.1_2.tar.gz' 'SHA256' `
    '5a092a0bc21de4c3d855480edd7945be9cfe157b38cdb84dac280511893bb009' 46737725
foreach ($dependency in (Get-Content (Join-Path $PSScriptRoot 'dependencies.lock.json') -Raw | ConvertFrom-Json)) {
    Get-VerifiedArtifact $dependency.name $dependency.url 'SHA512' $dependency.sha512 $dependency.bytes
}
