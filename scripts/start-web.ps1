$ErrorActionPreference='Stop'
Push-Location (Split-Path $PSScriptRoot -Parent)
try {
  python scripts/web.py start
  if ($LASTEXITCODE -ne 0) { throw 'Web startup failed; inspect infrastructure/runtime/web.' }
} finally { Pop-Location }
