$ErrorActionPreference='Stop'
Push-Location (Split-Path $PSScriptRoot -Parent)
try {
  python scripts/web.py stop
  if ($LASTEXITCODE -ne 0) { throw 'Targeted stop not confirmed; inspect web status.' }
} finally { Pop-Location }
