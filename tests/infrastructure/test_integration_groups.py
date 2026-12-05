"""Group admissions and compatibility with the unchanged original lite policy."""
import json
from pathlib import Path
import subprocess
import sys
import unittest
import tempfile
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'infrastructure/integration'))
from run_groups import GROUPS,COMPOSE,compose_for
from monitor_memory import admission_reason,violation,CAPS,MIB
import run_integration
import install_dependencies


class GroupTests(unittest.TestCase):
    def test_exact_group_thresholds_and_no_four_component_group(self):
        self.assertEqual({g:sum(c.values())+1024 for g,c in GROUPS.items()},
                         {'mongo':2048,'a':1792,'b':3712,'c':3840})
        for caps in GROUPS.values():
            self.assertFalse('kafka-lite' in caps and 'mongodb-lite' in caps)

    def test_mongo_exception_does_not_change_original_lite(self):
        self.assertEqual(CAPS['mongodb-lite'],640)
        self.assertEqual(GROUPS['c']['mongodb-lite'],1024)
        self.assertIsNone(admission_reason(2048,5000,caps=GROUPS['mongo']))
        self.assertIsNotNone(admission_reason(2047,5000,caps=GROUPS['mongo']))
        metric={'peak':842*MIB,'events':{}}
        self.assertIsNone(violation(3000,5000,{'mongodb-lite':metric},caps=GROUPS['mongo']))
        self.assertIsNotNone(violation(3000,5000,{'mongodb-lite':metric}))

    def test_group_config_security_and_exact_limits(self):
        for group,caps in GROUPS.items():
            config=json.loads(subprocess.check_output(compose_for(group)+['config','--format','json'],text=True))
            self.assertEqual(set(config['services']),set(caps))
            for name,limit in caps.items():
                service=config['services'][name]
                self.assertEqual(int(service['mem_limit']),limit*MIB)
                self.assertEqual(int(service['memswap_limit']),limit*MIB)
                self.assertFalse(service.get('ports'))
                self.assertTrue(service['read_only'])
                self.assertEqual(service['pull_policy'],'never')
                self.assertIn('no-new-privileges:true',service['security_opt'])
        self.assertEqual(config['services']['mongodb-lite']['environment']['MONGO_INITDB_ROOT_PASSWORD_FILE'],
                         '/run/secrets/mongodb_admin_password')

    def test_offset_parser_ignores_gc_diagnostics_but_requires_both_partitions(self):
        text='[2026-12-05T18:00:24] GC(0) Pause Young\nsocialtrend.test.integration25:0:4\nsocialtrend.test.integration25:1:2'
        with patch('run_integration.output',return_value=text):
            self.assertEqual(run_integration.offsets(),{'0':4,'1':2})
        with patch('run_integration.output',return_value='socialtrend.test.integration25:0:4'):
            with self.assertRaises(AssertionError): run_integration.offsets()

    def test_authorized_disk_exception_keeps_baselines_and_spark_guard(self):
        gib=1024**3
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            paths=[]
            for component,baseline in [('spark',99*gib),('mongodb',100*gib)]:
                p=root/'infrastructure/runtime'/component/'baseline.json'
                p.parent.mkdir(parents=True)
                p.write_text(json.dumps({'DiskFreeBytes':baseline}))
                paths.append(p)
            before=[p.read_bytes() for p in paths]
            with patch('install_dependencies.ROOT',root),patch('install_dependencies.shutil.disk_usage',return_value=SimpleNamespace(free=97*gib)):
                with self.assertRaisesRegex(RuntimeError,'mongodb'): install_dependencies.disk_guard()
                self.assertEqual(install_dependencies.disk_guard(3.9),97*gib)
            with patch('install_dependencies.ROOT',root),patch('install_dependencies.shutil.disk_usage',return_value=SimpleNamespace(free=96*gib)):
                with self.assertRaisesRegex(RuntimeError,'spark'): install_dependencies.disk_guard(3.9)
            self.assertEqual(before,[p.read_bytes() for p in paths])


if __name__=='__main__': unittest.main()
