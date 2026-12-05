"""Read-only checks on the existing four-component integration configuration.

These checks do not start services, install dependencies or validate a data pipeline.
"""
import json
from pathlib import Path
import subprocess
import unittest

ROOT = Path(__file__).resolve().parents[2]
CORE = ('namenode', 'datanode-1', 'kafka', 'spark-local', 'mongodb')
PROXIES = ('hdfs-proxy', 'spark-ui-proxy', 'mongodb-proxy')


class IntegrationPreflightTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.compose = json.loads(subprocess.check_output(
            ['docker', 'compose', '-f', str(ROOT / 'infrastructure/compose.yaml'),
             '--profile', '*', 'config', '--format', 'json'], text=True))

    def test_core_requires_full_caps_plus_unchanged_system_margin(self):
        services = self.compose['services']
        total = sum(int(services[name]['mem_limit']) for name in CORE)
        self.assertEqual(total, 4096 * 1024**2)
        self.assertEqual(total + 1024**3, 5 * 1024**3)
        missing = total - int(services['mongodb']['mem_limit'])
        self.assertEqual(missing, 3456 * 1024**2)
        self.assertEqual(missing + 1024**3, 4480 * 1024**2)
        self.assertEqual(sum(float(services[name]['cpus']) for name in CORE), 4.5)
        self.assertEqual(sum(int(services[name]['mem_limit']) for name in PROXIES), 192 * 1024**2)

    def test_core_is_private_and_optional_interfaces_are_local_only(self):
        self.assertTrue(self.compose['networks']['backend']['internal'])
        for name in CORE:
            with self.subTest(service=name):
                service = self.compose['services'][name]
                self.assertEqual(set(service['networks']), {'backend'})
                self.assertFalse(service.get('ports'))
                self.assertEqual(service['pull_policy'], 'never')
                self.assertRegex(service['image'], r'@sha256:[0-9a-f]{64}$')
        for name in PROXIES:
            with self.subTest(service=name):
                service = self.compose['services'][name]
                self.assertEqual(set(service['networks']), {'backend', 'edge'})
                self.assertEqual(len(service['ports']), 1)
                self.assertEqual(service['ports'][0]['host_ip'], '127.0.0.1')


if __name__ == '__main__':
    unittest.main()
