param(
    [Parameter(Mandatory=$true)]
    [ValidatePattern('^[a-zA-Z0-9-]{1,40}$')]
    [string]$RunId,
    [switch]$Resume
)
$ErrorActionPreference = 'Stop'
$runtime = [IO.Path]::GetFullPath((Join-Path $PSScriptRoot '../runtime/spark'))
$phase = if ($Resume) { 'resume' } else { 'initial' }
$marker = Join-Path $runtime "$RunId-$phase-producer.sent"
if (Test-Path -LiteralPath $marker) { throw 'Technical messages already produced; do not duplicate them' }
$environment = @('-e', 'KAFKA_HEAP_OPTS=-Xms16m -Xmx64m', '-e', 'KAFKA_LOG4J_OPTS=-Dlog4j2.configurationFile=file:/opt/socialtrend-kafka/log4j2-cli.properties')
$topic = 'socialtrend.test.spark23'
$configuration = @('retention.ms=3600000', 'retention.bytes=16777216', 'cleanup.policy=delete', 'segment.bytes=1048576', 'segment.ms=600000', 'max.message.bytes=32768')
$arguments = @()
foreach ($setting in $configuration) { $arguments += @('--config', $setting) }
& docker exec @environment socialtrend-a-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 `
    --create --if-not-exists --topic $topic --partitions 2 --replication-factor 1 @arguments
if ($LASTEXITCODE -ne 0) { throw 'Technical topic creation failed' }
$description = & docker exec @environment socialtrend-a-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic $topic
if ($LASTEXITCODE -ne 0 -or ($description -join "`n") -notmatch 'PartitionCount: 2\s+ReplicationFactor: 1') {
    throw 'Unexpected technical topic; no automatic alteration'
}
$configs = & docker exec @environment socialtrend-a-kafka-1 /opt/kafka/bin/kafka-configs.sh --bootstrap-server kafka:9092 --entity-type topics --entity-name $topic --describe
if ($LASTEXITCODE -ne 0) { throw 'Cannot verify technical topic settings' }
foreach ($setting in $configuration) {
    if (($configs -join "`n") -notmatch [regex]::Escape($setting)) { throw "Unexpected topic setting: $setting" }
}
$ids = if ($Resume) { @(3) } else { @(0, 1, 2) }
$messages = foreach ($number in $ids) { @{run_id=$RunId;id=$number} | ConvertTo-Json -Compress }
($messages -join "`n") | & docker exec -i @environment socialtrend-a-kafka-1 /opt/kafka/bin/kafka-console-producer.sh `
    --bootstrap-server kafka:9092 --topic $topic --sync --command-property acks=all --command-property max.request.size=32768
if ($LASTEXITCODE -ne 0) { throw 'Technical production failed; inspect before any retry' }
New-Item -ItemType Directory -Force -Path $runtime | Out-Null
Set-Content -LiteralPath $marker -Value 'Technical producer acknowledged; do not repeat.' -Encoding UTF8
Write-Output "Produced $($ids.Count) synthetic messages for $RunId ($phase)"
