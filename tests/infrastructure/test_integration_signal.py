"""Exercise the actual Bash supervisor in the pinned local image, with sleep instead of Spark."""
import json
import subprocess
import sys
from pathlib import Path
import time
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'infrastructure/integration'))
from run_lite import SPARK_SHELL
from monitor_memory import host_available_mib,docker_memory


class SignalTests(unittest.TestCase):
    def test_supervisor_normal_exit_and_sigterm_forwarding(self):
        active=subprocess.check_output(['docker','ps','-q','--filter','label=com.docker.compose.project=socialtrend-a'],text=True).strip()
        if active: self.skipTest('Signal test requires no active SocialTrend service')
        if min(host_available_mib(),docker_memory()['available_mib'])<1344:
            self.skipTest('Memory safety admission unavailable')
        image='sha256:4cebc72a1717f64e1d02f0279e7ec584f171b905e82ba457660b72487de35891'
        shell=SPARK_SHELL.replace('/opt/spark/bin/spark-submit','/bin/sleep')
        for mode,seconds in [('normal','0'),('term','30')]:
            name=f'socialtrend-a-signal-{mode}-{time.time_ns()}'
            subprocess.check_output(['docker','run','-d','--pull','never','--name',name,
              '--label','com.docker.compose.project=socialtrend-a',
              '--label','com.docker.compose.service=integration-signal-check',
              '--network','none','--read-only','--user','1000:100','--memory','64m','--memory-swap','64m',
              '--cpus','0.1','--pids-limit','16','--cap-drop','ALL','--security-opt','no-new-privileges:true',
              '--entrypoint','/bin/bash',image,'-c',shell,'--',seconds],text=True)
            if mode=='term':
                time.sleep(.5)
                subprocess.check_output(['docker','stop','--timeout','5',name],text=True)
            subprocess.check_output(['docker','wait',name],text=True,timeout=12)
            state=json.loads(subprocess.check_output(['docker','inspect','--format','{{json .State}}',name],text=True))
            self.assertFalse(state['OOMKilled'])
            self.assertEqual(state['ExitCode'],0 if mode=='normal' else 143)


if __name__=='__main__': unittest.main()
