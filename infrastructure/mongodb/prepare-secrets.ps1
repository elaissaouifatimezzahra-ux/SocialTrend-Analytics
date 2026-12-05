$ErrorActionPreference = 'Stop'
$directory = Join-Path $PSScriptRoot '../runtime/mongodb/secrets'
New-Item -ItemType Directory -Force -Path $directory | Out-Null
$identity = [Security.Principal.WindowsIdentity]::GetCurrent().User
function Protect-LocalSecretFile([string]$Path, [switch]$NewFile) {
    $ownerSid = [Security.Principal.WindowsIdentity]::GetCurrent().User.Value
    $allowed = @($ownerSid, 'S-1-5-18')
    $acl = Get-Acl -LiteralPath $Path
    $unexpected = @($acl.Access | Where-Object {
        $_.IdentityReference.Translate([Security.Principal.SecurityIdentifier]).Value -notin $allowed -or $_.IsInherited
    })
    if ($acl.AreAccessRulesProtected -and $unexpected.Count -eq 0) { return }
    if (-not $NewFile) { throw 'Unexpected existing secret ACL; manual review required, no overwrite' }
    & icacls.exe $Path /inheritance:r /grant:r ("*${ownerSid}:(F)") '*S-1-5-18:(F)' | Out-Null
    if ($LASTEXITCODE -ne 0) { throw 'Cannot restrict new local secret permissions' }
}
foreach ($role in @('admin', 'writer', 'reader')) {
    $path = Join-Path $directory "mongodb_$($role)_password"
    $created = $false
    if (-not (Test-Path -LiteralPath $path)) {
        $bytes = New-Object byte[] 32
        $random = [Security.Cryptography.RandomNumberGenerator]::Create()
        try { $random.GetBytes($bytes) } finally { $random.Dispose() }
        $secret = [Convert]::ToBase64String($bytes).TrimEnd('=').Replace('+', '-').Replace('/', '_')
        [IO.File]::WriteAllText($path, $secret, [Text.UTF8Encoding]::new($false))
        $created = $true
    }
    if ([IO.File]::ReadAllText($path) -notmatch '^[A-Za-z0-9_-]{43}$') {
        throw 'Unexpected secret format; existing credentials will not be replaced'
    }
    Protect-LocalSecretFile -Path $path -NewFile:$created
}
Write-Output 'Local credentials ready; existing secrets preserved; no values printed.'
