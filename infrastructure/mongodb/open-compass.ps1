$ErrorActionPreference = 'Stop'
& (Join-Path $PSScriptRoot 'start-mongodb.ps1') -Admin
. (Join-Path $PSScriptRoot 'prepare-secrets.ps1')
$exe = Join-Path $env:LOCALAPPDATA 'MongoDBCompass/MongoDBCompass.exe'
if (-not (Test-Path -LiteralPath $exe)) { throw 'Compass not found; use the separate documented installation procedure' }
$profile = [IO.Path]::GetFullPath((Join-Path $directory 'compass-reader.json'))
if (-not (Test-Path -LiteralPath $profile)) {
    $password = [IO.File]::ReadAllText((Join-Path $directory 'mongodb_reader_password')).Trim()
    $connection = [ordered]@{
        type = 'Compass Connections'
        version = @{'$numberInt' = '1'}
        connections = @([ordered]@{
            id = [guid]::NewGuid().ToString()
            connectionOptions = @{
                connectionString = "mongodb://socialtrend_reader:$password@127.0.0.1:27018/socialtrend_technical?authSource=admin&authMechanism=SCRAM-SHA-256&directConnection=true&retryWrites=false"
            }
            favorite = @{name = 'SocialTrend technical - read only'; color = 'color5'}
        })
    }
    [IO.File]::WriteAllText($profile, ($connection | ConvertTo-Json -Depth 8), [Text.UTF8Encoding]::new($false))
    Protect-LocalSecretFile -Path $profile -NewFile
} else {
    Protect-LocalSecretFile -Path $profile
}
$identifier = (Get-Content -LiteralPath $profile -Raw | ConvertFrom-Json).connections[0].id
# CLI arguments contain only a protected file path and a non-sensitive connection ID.
$electronNodeMode = $env:ELECTRON_RUN_AS_NODE
try {
    # Codex may run under Electron's Node mode; do not inherit it into Compass.
    # This changes only this launcher process and its child, never Windows settings.
    [Environment]::SetEnvironmentVariable('ELECTRON_RUN_AS_NODE', $null, 'Process')
    Start-Process -FilePath $exe -ArgumentList @("--file=`"$profile`"", $identifier)
} finally {
    [Environment]::SetEnvironmentVariable('ELECTRON_RUN_AS_NODE', $electronNodeMode, 'Process')
}
Write-Output 'Compass launched using the protected local read-only connection file; no credentials printed.'
