"""Guarded Windows orchestration for the isolated task-2.5 technical scenario."""
import argparse
import json
from pathlib import Path
import re
import subprocess

from install_dependencies import disk_guard, RUNTIME
from technical_pipeline import events, TOPIC, validate_run_id

ROOT = Path(__file__).resolve().parents[2]
COMPOSE = ['docker', 'compose', '-f', str(ROOT / 'infrastructure/compose.yaml'), '--profile', '*']
CORE = {'namenode': 512, 'datanode-1': 384, 'kafka': 768, 'spark-local': 1792, 'mongodb': 640}
CLI = ['docker', 'exec', '-e', 'KAFKA_HEAP_OPTS=-Xms16m -Xmx64m', '-e',
       'KAFKA_LOG4J_OPTS=-Dlog4j2.configurationFile=file:/opt/socialtrend-kafka/log4j2-cli.properties',
       'socialtrend-a-kafka-1']
SETTINGS = ['retention.ms=3600000', 'retention.bytes=16777216', 'cleanup.policy=delete',
            'segment.bytes=1048576', 'segment.ms=600000', 'max.message.bytes=32768']


def output(args, **kwargs):
    return subprocess.check_output(args, text=True, encoding='utf-8', **kwargs).strip()


def required_mib(existing, compass):
    # Full scenario caps, never replace caps by sampled usage or reduce old margins.
    extras = sum(c['HostConfig']['Memory'] // 1024**2 for c in existing
                 if c['Config']['Labels'].get('com.docker.compose.service') not in CORE)
    docker = sum(CORE.values()) + extras + 1024
    return docker, docker + (512 if compass else 0)


def guard():
    disk_guard()
    ids = output(['docker', 'ps', '-q', '--filter', 'label=com.docker.compose.project=socialtrend-a']).splitlines()
    existing = json.loads(output(['docker', 'inspect', *ids])) if ids else []
    facts = json.loads(output(['powershell', '-NoProfile', '-Command',
        "$o=Get-CimInstance Win32_OperatingSystem; "
        "@{freeKiB=$o.FreePhysicalMemory;compass=(@(Get-Process -Name '*Compass*' -ErrorAction SilentlyContinue).Count -gt 0)}|ConvertTo-Json -Compress"]))
    docker_mib, windows_mib = required_mib(existing, facts['compass'])
    linux = output(['wsl.exe', '-d', 'docker-desktop', '--exec', 'cat', '/proc/meminfo'])
    available = int(re.search(r'MemAvailable:\s+(\d+)', linux).group(1))
    result = dict(windows_free_gib=facts['freeKiB']/1024**2,
                  windows_required_gib=windows_mib/1024,
                  docker_available_gib=available/1024**2, docker_required_gib=docker_mib/1024,
                  compass_running=facts['compass'])
    print(json.dumps(result), flush=True)
    if facts['freeKiB'] < windows_mib * 1024 or available < docker_mib * 1024:
        raise RuntimeError('Memory guard refuses integration; no service mutation performed')
    return existing


def metadata(run_id):
    return RUNTIME / 'runs' / validate_run_id(run_id) / 'producer.json'


def offsets():
    lines = output(CLI + ['/opt/kafka/bin/kafka-get-offsets.sh', '--bootstrap-server', 'kafka:9092',
                          '--topic', TOPIC, '--time', '-1']).splitlines()
    result = {}
    for line in lines:
        if not line.startswith(TOPIC+':'):
            continue  # CLI diagnostics are not partition offsets; exit codes remain checked.
        topic, partition, offset = line.split(':')
        assert topic == TOPIC
        result[partition] = int(offset)
    assert set(result) == {'0', '1'}
    return result


def assert_core(existing, include_spark=False):
    running = {c['Config']['Labels'].get('com.docker.compose.service'): c for c in existing}
    for service in CORE:
        if service == 'spark-local' and not include_spark:
            continue
        if service not in running or running[service]['State'].get('Health', {}).get('Status') not in (None, 'healthy'):
            raise RuntimeError(f'Required service not healthy: {service}')
    if 'spark-local' in running:
        raise RuntimeError('Another Spark application is active; no concurrent integration allowed')


def produce(run_id, command_runner=None):
    destination = metadata(run_id)
    if destination.exists():
        raise RuntimeError('Production was already attempted; inspect existing offsets, never resend automatically')
    config_args = [arg for value in SETTINGS for arg in ('--config', value)]
    print(output(CLI + ['/opt/kafka/bin/kafka-topics.sh', '--bootstrap-server', 'kafka:9092',
                       '--create', '--if-not-exists', '--topic', TOPIC, '--partitions', '2',
                       '--replication-factor', '1', *config_args]))
    description = output(CLI + ['/opt/kafka/bin/kafka-topics.sh', '--bootstrap-server', 'kafka:9092',
                                '--describe', '--topic', TOPIC])
    if not re.search(r'PartitionCount:\s*2\s+ReplicationFactor:\s*1', description):
        raise RuntimeError('Unexpected topic topology; no automatic alteration')
    config = output(CLI + ['/opt/kafka/bin/kafka-configs.sh', '--bootstrap-server', 'kafka:9092',
                           '--entity-type', 'topics', '--entity-name', TOPIC, '--describe'])
    assert all(re.search(re.escape(setting) + r'(?=[,\s]|$)', config) for setting in SETTINGS), 'Unexpected topic retention; no alteration'
    start = offsets()
    state = dict(run_id=run_id, topic=TOPIC, starting_offsets={TOPIC: start}, status='production-intent')
    destination.parent.mkdir(parents=True)
    destination.write_text(json.dumps(state, indent=2) + '\n')
    messages = '\n'.join(f'{row["run_id"]}:{row["event_id"]}\t{json.dumps(row)}' for row in events(run_id)) + '\n'
    execute = command_runner or subprocess.run
    execute(CLI[:2] + ['-i'] + CLI[2:] + ['/opt/kafka/bin/kafka-console-producer.sh',
                   '--bootstrap-server', 'kafka:9092', '--topic', TOPIC, '--sync',
                   '--command-property', 'acks=all', '--command-property', 'max.request.size=32768',
                   '--property', 'parse.key=true', '--property', 'key.separator=\t'],
                   input=messages, text=True, encoding='utf-8', check=True)
    end = offsets()
    assert sum(end[p] - start[p] for p in start) == 6, 'Concurrent production or unexpected offsets'
    state.update(status='acknowledged', end_offsets=end, produced=6)
    destination.write_text(json.dumps(state, indent=2) + '\n')
    print(json.dumps(state, indent=2))


def submit(run_id, mode):
    producer = json.loads(metadata(run_id).read_text())
    assert producer['status'] == 'acknowledged' and producer['produced'] == 6
    # Require the recorded installation; vendor is a trusted local, read-only mount.
    installed = json.loads((RUNTIME / 'dependencies-installed.json').read_text())
    assert installed['wheel_and_vendor_bytes'] <= 32 * 1024**2
    name = f'socialtrend-a-integration25-{run_id}-{mode}'.lower()
    mounts = []
    for source, target in [(ROOT/'infrastructure/integration', '/opt/integration'),
                           (RUNTIME/'vendor', '/opt/integration-vendor')]:
        mounts += ['--volume', f'{source}:{target}:ro']
    for role in ('reader', 'writer'):
        source = ROOT / f'infrastructure/runtime/mongodb/secrets/mongodb_{role}_password'
        mounts += ['--volume', f'{source}:/run/secrets/mongodb_{role}_password:ro']
    command = COMPOSE + ['run', '--no-deps', '--use-aliases', '--name', name, *mounts,
              '--env', 'PYTHONPATH=/opt/integration-vendor:/opt/integration',
              '--entrypoint', '/usr/bin/timeout', 'spark-local', '--signal=TERM', '--kill-after=30s',
              '300s', '/opt/spark/bin/spark-submit', '--master', 'local[2]', '--driver-memory', '768m',
              '/opt/integration/technical_pipeline.py', '--run-id', run_id, '--mode', mode,
              '--starting-offsets', json.dumps(producer['starting_offsets'], separators=(',', ':'))]
    subprocess.run(command, check=True)
    print('Retained container:', name)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('action', choices=['check', 'start', 'produce', 'observe', 'run', 'resume', 'results'])
    parser.add_argument('--run-id', default='integration25-check')
    args = parser.parse_args()
    validate_run_id(args.run_id)
    existing = guard()  # Mandatory before all resource-consuming actions, including CLI observation.
    if args.action == 'check':
        return
    if args.action == 'start':
        subprocess.run(COMPOSE + ['start', 'namenode', 'datanode-1', 'kafka', 'mongodb'], check=True)
        print('Existing containers started; wait for their healthchecks, then rerun check before producing.')
        return
    assert_core(existing)
    if args.action == 'produce':
        produce(args.run_id)
    elif args.action in ('run', 'resume'):
        submit(args.run_id, 'initial' if args.action == 'run' else 'resume')
    elif args.action == 'observe':
        state = json.loads(metadata(args.run_id).read_text())
        assert state['status'] == 'acknowledged'
        for part, begin in state['starting_offsets'][TOPIC].items():
            count = state['end_offsets'][part] - begin
            if count:
                print(output(CLI + ['/opt/kafka/bin/kafka-console-consumer.sh', '--bootstrap-server',
                      'kafka:9092', '--topic', TOPIC, '--partition', part, '--offset', str(begin),
                      '--max-messages', str(count), '--timeout-ms', '10000']))
    elif args.action == 'results':
        location = f'/socialtrend/checkpoints/technical-integration-2-5/{args.run_id}'
        print(output(COMPOSE + ['exec', '-T', '-u', 'hadoop', 'namenode', 'hdfs', 'dfs', '-ls', '-R', location]))
        name = f'socialtrend-a-integration25-{args.run_id}-initial'.lower()
        logs = output(['docker', 'logs', name])
        print('\n'.join(line for line in logs.splitlines() if line.startswith('SOCIALTREND_INTEGRATION ')))


if __name__ == '__main__':
    main()
