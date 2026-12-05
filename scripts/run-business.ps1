param(
  [ValidateSet('all','collect','stream','batch','publish','retention','hdfs-view')][string]$Group='all',
  [string]$RunId=('business-'+(Get-Date -Format 'yyyyMMdd-HHmmss')),
  [ValidateRange(1,1000)][int]$Maximum=1000,
  [ValidateRange(1,300)][int]$Seconds=300,
  [ValidateSet(3,4)][int]$SparkDiskBudgetGib=3,
  [ValidateSet(4,5)][int]$MongoDBDiskBudgetGib=4
)
$ErrorActionPreference='Stop'
Push-Location (Split-Path $PSScriptRoot -Parent)
try {
  python scripts/business.py --group $Group --run-id $RunId --maximum $Maximum --seconds $Seconds --spark-disk-budget-gib $SparkDiskBudgetGib --mongodb-disk-budget-gib $MongoDBDiskBudgetGib
  if ($LASTEXITCODE -ne 0) { throw 'Business group failed; inspect private runtime evidence.' }
} finally { Pop-Location }
