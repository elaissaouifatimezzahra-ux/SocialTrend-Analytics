"""Boundary and refusal tests for the experimental lite policy. No service startup."""
import json
import math
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'infrastructure/integration'))
from monitor_memory import ADMISSION,CAPS,MIB,STOP_FREE,admission_reason,violation,container_memory,docker_memory,diagnostics
from run_lite import assert_exclusive


class LitePolicyTests(unittest.TestCase):
    def metric(self,ratio=0,**events):
        return {'peak':math.ceil(CAPS['kafka-lite']*MIB*ratio),'events':events}

    def test_admission_boundary_and_both_memory_domains(self):
        self.assertEqual(ADMISSION,3840)
        self.assertIsNone(admission_reason(3840,3840))
        self.assertIsNotNone(admission_reason(3839,6000))
        self.assertIsNotNone(admission_reason(6000,3839))
        self.assertIsNotNone(admission_reason(6000,6000,True))

    def test_margin_and_abort_are_compatible_with_qualification_envelope(self):
        self.assertEqual(ADMISSION-sum(CAPS.values()),1024)
        self.assertGreater(ADMISSION-.90*sum(CAPS.values()),STOP_FREE)
        self.assertGreater(ADMISSION-.85*sum(CAPS.values()),1280)

    def test_only_remaining_caps_are_charged_again_after_cold_admission(self):
        remaining=sum(CAPS.values())
        expected=[3840,3456,3200,2688,2048,1024]
        values=[remaining+1024]
        for service in ('namenode-lite','datanode-lite','kafka-lite','mongodb-lite','spark-integration-lite'):
            remaining-=CAPS[service]
            values.append(remaining+1024)
        self.assertEqual(values,expected)

    def test_exact_peak_qualification_and_preventive_boundaries(self):
        self.assertIsNone(violation(3000,5000,{'kafka-lite':self.metric(.849)}))
        self.assertIn('85%',violation(3000,5000,{'kafka-lite':self.metric(.85)}))
        self.assertIn('90%',violation(3000,5000,{'kafka-lite':self.metric(.90)}))

    def test_host_pressure_swap_and_kernel_events_refuse_progression(self):
        self.assertIsNotNone(violation(1152,6000,{}))
        self.assertIsNotNone(violation(6000,1152,{}))
        self.assertIsNotNone(violation(6000,6000,{},swap_growth=1))
        self.assertIsNotNone(violation(6000,6000,{'kafka-lite':self.metric(0,oom_kill=1)}))
        self.assertIsNotNone(violation(6000,6000,{'kafka-lite':self.metric(0,max=1)}))

    def test_effective_compose_keeps_security_and_exact_budget(self):
        root=Path(__file__).resolve().parents[2]
        config=json.loads(subprocess.check_output(['docker','compose','-f',str(root/'infrastructure/compose.integration-lite.yaml'),
                          '--profile','integration-lite','config','--format','json'],text=True))
        self.assertEqual(set(config['services']),set(CAPS))
        self.assertTrue(config['networks']['backend']['external'])
        for name,service in config['services'].items():
            self.assertEqual(int(service['mem_limit']),CAPS[name]*MIB)
            self.assertEqual(service['mem_limit'],service['memswap_limit'])
            self.assertTrue(service['read_only'])
            self.assertFalse(service.get('ports'))
            self.assertEqual(service['pull_policy'],'never')
            self.assertEqual(set(service['networks']),{'backend'})
            self.assertIn('no-new-privileges:true',service['security_opt'])
        spark=config['services']['spark-integration-lite']
        self.assertEqual(set(spark['secrets'][i]['source'] for i in range(len(spark['secrets']))),
                         {'mongodb_writer_password','mongodb_reader_password'})
        self.assertTrue(all(v['external'] for v in config['volumes'].values()))

    def test_shared_volume_owner_is_refused_even_outside_project(self):
        c={'Name':'other-project','State':{'Running':True},'Mounts':[{'Name':'socialtrend-a_mongo-data'}],
           'Config':{'Labels':{'com.docker.compose.project':'other'}}}
        with self.assertRaises(RuntimeError): assert_exclusive([c])
        c['State']['Running']=False
        assert_exclusive([c])

    def test_cgroup_measurements_include_peak_events_cpu_and_swap(self):
        raw='100\n200\nlow 0\nhigh 0\nmax 0\noom 0\noom_kill 0\nsome avg10=0.00 avg60=0.00\nfull avg10=0.00 avg60=0.00\n0\nusage_usec 321\nuser_usec 123\n42'
        with patch('monitor_memory.output',return_value=raw): result=container_memory('test')
        self.assertEqual((result['current'],result['peak'],result['cpu_usage_usec'],result['swap_bytes']),(100,200,321,0))
        self.assertEqual(result['pids_current'],42)

    def test_missing_vm_pressure_is_not_accepted(self):
        with patch('monitor_memory.output',return_value='MemAvailable: 7000000 kB\nSwapTotal: 0 kB\nSwapFree: 0 kB'):
            with self.assertRaises(RuntimeError): docker_memory()

    def test_process_listing_keeps_pid_column_required_by_docker(self):
        with patch('monitor_memory.output',return_value='PID COMMAND\n1 java -Xmx192m') as listing:
            with patch('monitor_memory.subprocess.check_output',return_value=''):
                result=diagnostics('technical','namenode-lite')
        self.assertEqual(listing.call_args.args[0],['docker','top','technical','-eo','pid,args'])
        self.assertEqual(result['heap_flags'],['-Xmx192m'])


if __name__=='__main__':
    unittest.main()
