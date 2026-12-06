param(
  [ValidateSet('collect','stream','batch','publish','nlp-export','nlp-infer','nlp-topics','nlp-enrich','nlp-publish','show','start-web','stop-web','status')][string]$Action='show',
  [ValidatePattern('^[A-Za-z0-9-]{1,40}$')][string]$RunId='bluesky-20261205-b',
  [ValidateRange(1,1000)][int]$Maximum=1000,
  [ValidateRange(1,300)][int]$Seconds=300
)
$ErrorActionPreference='Stop'
Push-Location (Split-Path $PSScriptRoot -Parent)
try {
  if ($Action -in @('start-web','stop-web','status')) {
    $Verb=@{'start-web'='start';'stop-web'='stop';'status'='status'}[$Action]
    python scripts/web.py $Verb
  } elseif ($Action -eq 'show') {
    python scripts/show-business.py --run-id $RunId
  } elseif ($Action -eq 'nlp-infer') {
    $NlpPython=Join-Path $env:LOCALAPPDATA 'SocialTrend-Analytics/nlp/venv/Scripts/python.exe'
    & $NlpPython scripts/analyze-sentiments.py --run-id $RunId
  } elseif ($Action.StartsWith('nlp-')) {
    python scripts/intelligence.py --mode $Action.Substring(4) --run-id $RunId
  } else {
    python scripts/run-business-final.py --group $Action --run-id $RunId --maximum $Maximum --seconds $Seconds
  }
  if ($LASTEXITCODE -ne 0) { throw 'Operation failed or guard refused; inspect private runtime evidence.' }
} finally { Pop-Location }
