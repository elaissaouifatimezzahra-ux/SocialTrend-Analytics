"""Bounded MongoDB checks; no dependencies, image pull, reset or volume deletion."""
import json
import os
from pathlib import Path
import re
import socket
import struct
import subprocess
import tempfile
import time
import unittest

ROOT = Path(__file__).resolve().parents[2]
RUNTIME = ROOT / 'infrastructure/runtime/mongodb'
CONTAINER = 'socialtrend-a-mongodb-1'
COMPOSE = ['docker', 'compose', '-f', str(ROOT / 'infrastructure/compose.yaml'), '--profile', 'mongodb']


def command(args, timeout=90):
    result = subprocess.run(args, capture_output=True, text=True, encoding='utf-8', errors='replace',
                            cwd=ROOT, timeout=timeout)
    if result.returncode:
        # Commands carry no password. Server errors are deliberately not expanded here.
        raise AssertionError(f'Command failed ({result.returncode}); inspect local server evidence: {args}')
    return result.stdout


def inspect():
    return json.loads(command(['docker', 'inspect', CONTAINER]))[0]


def script(name, run_id, prefix):
    output = command(['docker', 'exec', '-e', f'SOCIALTREND_MONGO_TEST_RUN={run_id}', CONTAINER,
                      'mongosh', '--quiet', '--nodb', f'/opt/socialtrend-mongodb/{name}.js'])
    lines = [line[len(prefix):] for line in output.splitlines() if line.startswith(prefix)]
    if len(lines) != 1:
        raise AssertionError('Expected one MongoDB evidence document')
    return json.loads(lines[0])


class MongoDBDiskGuardTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        path = str(ROOT / 'infrastructure/mongodb/disk-guard.ps1').replace("'", "''")
        code = f". '{path}'; " + """
            $boundary = [long][Math]::Floor(2.9GB)
            $cases = @(
                (Test-MongoDBDiskBudget -BaselineFreeBytes 20GB -CurrentFreeBytes (20GB - 2.5GB)),
                (Test-MongoDBDiskBudget -BaselineFreeBytes 20GB -CurrentFreeBytes (20GB - $boundary)),
                (Test-MongoDBDiskBudget -BaselineFreeBytes 20GB -CurrentFreeBytes (20GB - $boundary - 1)),
                (Test-MongoDBDiskBudget -BaselineFreeBytes 13GB -CurrentFreeBytes 12GB),
                (Test-MongoDBDiskBudget -BaselineFreeBytes 13GB -CurrentFreeBytes (12GB - 1)),
                (Test-MongoDBDiskBudget -BaselineFreeBytes 20GB -CurrentFreeBytes 17GB),
                (Test-MongoDBDiskBudget -BaselineFreeBytes 20GB -CurrentFreeBytes (17GB - 1)),
                (Test-MongoDBDiskBudget -BaselineFreeBytes 20GB -CurrentFreeBytes 21GB)
            )
            ConvertTo-Json -InputObject $cases -Compress
        """
        cls.cases = json.loads(command(['powershell', '-NoProfile', '-Command', code]))

    def test_authorized_extension_accepts_growth_above_old_budget(self):
        self.assertTrue(self.cases[0]['Allowed'])
        self.assertEqual(self.cases[0]['BudgetBytes'], 3 * 1024**3)

    def test_safety_boundary_is_checked_to_the_byte(self):
        self.assertTrue(self.cases[1]['Allowed'])
        self.assertFalse(self.cases[2]['Allowed'])

    def test_host_reserve_remains_twelve_gib(self):
        self.assertTrue(self.cases[3]['Allowed'])
        self.assertFalse(self.cases[4]['Allowed'])
        self.assertEqual(self.cases[4]['MinimumReserveBytes'], 12 * 1024**3)

    def test_hard_budget_does_not_bypass_earlier_safety_guard(self):
        self.assertTrue(self.cases[5]['BudgetSatisfied'])
        self.assertFalse(self.cases[5]['Allowed'])
        self.assertFalse(self.cases[6]['BudgetSatisfied'])
        self.assertFalse(self.cases[6]['Allowed'])

    def test_recovered_disk_space_keeps_original_baseline(self):
        self.assertLess(self.cases[7]['GlobalGrowthBytes'], 0)
        self.assertTrue(self.cases[7]['Allowed'])


class MongoDBStaticTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.config = json.loads(command([*COMPOSE, '--profile', 'mongodb-admin', 'config', '--format', 'json']))

    def test_database_is_private_authenticated_and_bounded(self):
        service = self.config['services']['mongodb']
        self.assertIn('@sha256:872223afd9b2', service['image'])
        self.assertRegex(service['image'], r'@sha256:[0-9a-f]{64}$')
        self.assertEqual(service['user'], '999:999')
        self.assertFalse(service.get('ports'))
        self.assertEqual(set(service['networks']), {'backend'})
        self.assertTrue(self.config['networks']['backend']['internal'])
        self.assertEqual(int(service['mem_limit']), 640 * 1024**2)
        self.assertTrue(service['read_only'])
        self.assertEqual(service['cap_drop'], ['ALL'])
        self.assertTrue(service['environment']['MONGO_INITDB_ROOT_PASSWORD_FILE'].startswith('/run/secrets/'))
        self.assertNotIn('MONGO_INITDB_ROOT_PASSWORD', service['environment'])
        config = (ROOT / 'infrastructure/mongodb/mongod.conf').read_text()
        self.assertIn('authorization: enabled', config)
        self.assertIn('cacheSizeGB: 0.256', config)

    def test_optional_relay_keeps_fixed_local_endpoint(self):
        service = self.config['services']['mongodb-proxy']
        self.assertTrue(service['image'].startswith('python:3.11.18-slim-bookworm@sha256:'))
        self.assertRegex(service['image'], r'@sha256:[0-9a-f]{64}$')
        self.assertEqual(len(service['ports']), 1)
        self.assertEqual(service['ports'][0]['host_ip'], '127.0.0.1')
        self.assertEqual(str(service['ports'][0]['published']), '27018')
        self.assertEqual(service['user'], '65534:65534')
        self.assertFalse(service.get('secrets'))
        self.assertEqual(int(service['mem_limit']), 64 * 1024**2)
        self.assertEqual(set(service['networks']), {'backend', 'edge'})


class MongoDBStorageGuardTests(unittest.TestCase):
    def setUp(self):
        RUNTIME.mkdir(parents=True, exist_ok=True)
        self.directory = Path(tempfile.mkdtemp(prefix='guard-', dir=RUNTIME))
        self.bash = Path(os.environ.get('ProgramFiles', r'C:\Program Files')) / 'Git/bin/bash.exe'
        if not self.bash.is_file():
            self.skipTest('Existing Git Bash is required; no installation performed')

    def guard(self):
        return subprocess.run([str(self.bash), str(ROOT / 'infrastructure/mongodb/storage-guard.sh'),
                               str(self.directory)], capture_output=True, text=True)

    def test_new_storage_is_marked_once_and_partial_retry_is_refused(self):
        self.assertEqual(self.guard().returncode, 0)
        self.assertTrue((self.directory / '.socialtrend-bootstrap-started').exists())
        self.assertNotEqual(self.guard().returncode, 0)

    def test_existing_valid_storage_is_not_modified(self):
        marker = self.directory / '.socialtrend-storage-ready'
        marker.write_text('socialtrend-a-mongodb-v1\n')
        state = self.directory / 'WiredTiger'
        state.write_text('technical fixture preserved')
        self.assertEqual(self.guard().returncode, 0)
        self.assertEqual(self.guard().returncode, 0)
        self.assertEqual(state.read_text(), 'technical fixture preserved')

    def test_unknown_and_foreign_storage_are_rejected(self):
        state = self.directory / 'existing-data'
        state.write_text('untouched')
        self.assertNotEqual(self.guard().returncode, 0)
        (self.directory / '.socialtrend-storage-ready').write_text('foreign-project\n')
        (self.directory / 'WiredTiger').write_text('untouched')
        self.assertNotEqual(self.guard().returncode, 0)
        self.assertEqual(state.read_text(), 'untouched')


@unittest.skipUnless(os.environ.get('SOCIALTREND_MONGODB_INTEGRATION') == '1', 'Running MongoDB opt-in required')
class MongoDBIntegrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.run_id = os.environ['SOCIALTREND_MONGO_TEST_RUN']
        if not re.fullmatch(r'[a-zA-Z0-9-]{1,50}', cls.run_id):
            raise ValueError('Invalid technical run ID')
        previous = os.environ.get('SOCIALTREND_MONGODB_RESUME_EVIDENCE')
        cls.evidence = json.loads(Path(previous).read_text(encoding='utf-8')) if previous else {}

    @classmethod
    def tearDownClass(cls):
        RUNTIME.mkdir(parents=True, exist_ok=True)
        (RUNTIME / f'integration-proof-{cls.run_id}.json').write_text(json.dumps(cls.evidence, indent=2), encoding='utf-8')

    def test_01_runtime_and_volume_isolation(self):
        actual = inspect()
        self.assertEqual(actual['State']['Health']['Status'], 'healthy')
        self.assertFalse(actual['HostConfig'].get('PortBindings'))
        self.assertEqual(set(actual['NetworkSettings']['Networks']), {'socialtrend-a_backend'})
        self.assertEqual(actual['Config']['User'], '999:999')
        self.assertFalse(actual['HostConfig']['Privileged'])
        self.assertEqual(actual['HostConfig']['Memory'], 640 * 1024**2)
        self.assertEqual([m['Name'] for m in actual['Mounts'] if m['Type'] == 'volume'], ['socialtrend-a_mongo-data'])
        status = command(['docker', 'exec', CONTAINER, 'cat', '/proc/1/status'])
        self.assertRegex(status, r'Uid:\s+999\s+999\s+999\s+999')
        self.assertRegex(status, r'CapEff:\s+0+\s')
        self.assertRegex(status, r'NoNewPrivs:\s+1')
        self.evidence['runtime'] = 'PASS'

    def test_02_authentication_roles_crud_indexes_and_schema(self):
        proof = script('validate', self.run_id, 'SOCIALTREND_MONGODB_RESULT ')
        self.assertEqual(proof['status'], 'PASS')
        self.assertEqual(proof['version'], '8.0.38')
        self.assertEqual(proof['engine'], 'wiredTiger')
        self.assertEqual(proof['configured_cache_gb'], 0.256)
        self.assertEqual(proof['unauthorized_rejections'], 9)
        self.assertEqual(len(proof['records']), 4)
        self.assertEqual(len(proof['users']), 3)
        self.evidence['operations'] = proof

    @unittest.skipUnless(os.environ.get('SOCIALTREND_MONGODB_LIFECYCLE') == '1', 'Targeted stop/start opt-in required')
    def test_03_graceful_restart_and_persistence(self):
        if 'operations' not in self.evidence:
            self.skipTest('Lifecycle not executed because CRUD validation did not complete')
        before = script('snapshot', self.run_id, 'SOCIALTREND_MONGODB_SNAPSHOT ')
        self.evidence['before_stop_snapshot'] = before
        running = json.loads(command(['docker', 'inspect', *command(['docker', 'ps', '-q', '--filter',
                               'label=com.docker.compose.project=socialtrend-a']).split()]))
        required_mib = 1024 + sum(c['HostConfig']['Memory'] // 1024**2 for c in running)
        free = float(command(['powershell', '-NoProfile', '-Command',
                              '(Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory / 1MB']).strip())
        self.assertGreaterEqual(free, required_mib / 1024, 'Do not stop if restart memory guard fails')
        memory = command(['docker', 'exec', CONTAINER, 'cat', '/proc/meminfo'])
        self.assertGreaterEqual(int(re.search(r'MemAvailable:\s+(\d+)', memory)[1]), required_mib * 1024)
        command([*COMPOSE, 'stop', '--timeout', '60', 'mongodb'], timeout=75)
        stopped = inspect()['State']
        self.assertIn(stopped['ExitCode'], (0, 143))
        self.assertFalse(stopped['OOMKilled'])
        logs = command(['docker', 'logs', CONTAINER])
        self.assertIn('mongod shutdown complete', logs.lower())
        command([*COMPOSE, 'start', 'mongodb'])
        deadline = time.monotonic() + 150
        while time.monotonic() < deadline:
            state = inspect()['State']
            self.assertTrue(state['Running'])
            if state.get('Health', {}).get('Status') == 'healthy':
                break
            time.sleep(2)
        else:
            self.fail('MongoDB not healthy after targeted restart')
        after = script('snapshot', self.run_id, 'SOCIALTREND_MONGODB_SNAPSHOT ')
        self.assertEqual(before, after, 'Existing documents, indexes, users and identity must remain unchanged')
        self.evidence['persistence'] = {'status': 'PASS', 'before': before, 'after': after, 'stop': stopped}

    def test_04_no_password_in_logs_or_container_configuration(self):
        logs = command(['docker', 'logs', CONTAINER])
        config = json.dumps(inspect()['Config'])
        secrets = [(RUNTIME / 'secrets' / f'mongodb_{role}_password').read_text().strip()
                   for role in ('admin', 'writer', 'reader')]
        self.assertTrue(all(secret not in logs and secret not in config for secret in secrets),
                        'Credential material detected; do not print raw evidence')
        self.evidence['credential_hygiene'] = 'PASS'


@unittest.skipUnless(os.environ.get('SOCIALTREND_MONGODB_ADMIN_TESTS') == '1', 'Optional local relay required')
class MongoDBAdminAccessTests(unittest.TestCase):
    def test_local_relay_is_private_and_does_not_bypass_authentication(self):
        proxy = json.loads(command(['docker', 'inspect', 'socialtrend-a-mongodb-proxy-1']))[0]
        self.assertEqual(proxy['HostConfig']['PortBindings'],
                         {'27018/tcp': [{'HostIp': '127.0.0.1', 'HostPort': '27018'}]})
        self.assertEqual(set(proxy['NetworkSettings']['Networks']), {'socialtrend-a_backend', 'socialtrend-a_edge'})
        self.assertEqual(proxy['Config']['User'], '65534:65534')
        self.assertTrue(proxy['HostConfig']['ReadonlyRootfs'])
        self.assertFalse(proxy['HostConfig']['Privileged'])
        self.assertEqual(proxy['HostConfig']['Memory'], 64 * 1024**2)

        # Minimal fixed BSON/OP_MSG probe: no driver installation, no credential or write.
        def bson(document):
            body = b''
            for key, value in document.items():
                name = key.encode() + b'\0'
                if isinstance(value, str):
                    raw = value.encode() + b'\0'
                    body += b'\x02' + name + struct.pack('<i', len(raw)) + raw
                elif isinstance(value, dict):
                    body += b'\x03' + name + bson(value)
                else:
                    body += b'\x10' + name + struct.pack('<i', value)
            return struct.pack('<i', len(body) + 5) + body + b'\0'

        def receive(connection, size):
            result = b''
            while len(result) < size:
                chunk = connection.recv(size - len(result))
                if not chunk:
                    raise AssertionError('Local MongoDB relay closed the reply')
                result += chunk
            return result

        def request(connection, document, request_id):
            body = b'\0' * 5 + bson(document)
            connection.sendall(struct.pack('<iiii', len(body) + 16, request_id, 0, 2013) + body)
            length, _, response_to, opcode = struct.unpack('<iiii', receive(connection, 16))
            self.assertEqual(response_to, request_id)
            self.assertEqual(opcode, 2013)
            self.assertTrue(16 <= length <= 1024**2)
            return receive(connection, length - 16)

        with socket.create_connection(('127.0.0.1', 27018), timeout=10) as connection:
            request(connection, {'hello': 1, '$db': 'admin'}, 1)
            reply = request(connection, {'find': 'records', 'filter': {}, 'limit': 1,
                                         '$db': 'socialtrend_technical'}, 2)
            self.assertIn(b'Unauthorized', reply)
            self.assertIn(b'\x10code\0' + struct.pack('<i', 13), reply)


if __name__ == '__main__':
    unittest.main()
