"""One admitted, continuously monitored lite trial. Keeps all containers and data."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import time

import run_integration as normal
from install_dependencies import disk_guard, RUNTIME
from monitor_memory import CAPS, MIB, Monitor, admission_reason, docker_memory, host_available_mib
from technical_pipeline import validate_run_id

ROOT = Path(__file__).resolve().parents[2]
COMPOSE = ['docker', 'compose', '-f', str(ROOT/'infrastructure/compose.integration-lite.yaml'),
           '--profile', 'integration-lite']
VOLUMES = {'socialtrend-a_'+v for v in ('hdfs-nn','hdfs-dn1','kafka-data','mongo-data','spark-work')}
SPARK_SHELL=('umask 077; [ "$(id -u)" = 1000 ] && [ "$(id -gn)" = users ] || exit 1; '
             '[ "$(du -sk /work | cut -f1)" -lt 262144 ] || exit 1; '
             'child=""; stop(){ if [ -n "$child" ]; then '
             'kill -TERM "$child" 2>/dev/null || true; wait "$child" || true; fi; exit 143; }; '
             'trap stop TERM INT; /opt/spark/bin/spark-submit "$@" & child=$!; '
             'wait "$child"; result=$?; sleep 5 & child=$!; wait "$child"; exit "$result"')


def assert_exclusive(containers):
    for c in containers:
        if c['State']['Running'] and any(m.get('Name') in VOLUMES for m in c['Mounts']):
            raise RuntimeError('A running container already owns a shared technical volume: '+c['Name'])
        if c['State']['Running'] and c['Config']['Labels'].get('com.docker.compose.project')=='socialtrend-a':
            raise RuntimeError('Cold admission requires SocialTrend containers stopped')


class Trial:
    def __init__(self, run_id, caps=None, compose=None, category='lite'):
        self.run_id = validate_run_id(run_id)
        self.session_id=self.run_id
        self.caps=dict(caps or CAPS)
        self.compose=compose or COMPOSE
        self.directory = RUNTIME/category/run_id
        self.directory.mkdir(parents=True, exist_ok=False)
        self.monitor = Monitor(self.directory,self.caps)
        self.names = {}
        self.number = 0

    def command(self, args, input=None, **kwargs):
        self.monitor.check()
        self.number += 1
        logfile = self.directory/f'command-{self.number:03d}.log'
        with logfile.open('w', encoding='utf-8') as stream:
            process = subprocess.Popen(args, stdin=subprocess.PIPE if input is not None else subprocess.DEVNULL,
                                       stdout=stream, stderr=subprocess.STDOUT, text=True, encoding='utf-8')
            if input is not None:
                process.stdin.write(input)
                process.stdin.close()
            deadline = time.monotonic()+330
            try:
                while process.poll() is None:
                    self.monitor.check()
                    if time.monotonic() > deadline:
                        raise RuntimeError('Bounded command timed out')
                    time.sleep(.2)
                self.monitor.check()
                if process.returncode:
                    raise RuntimeError(f'Command failed ({process.returncode}); see {logfile.name}')
            except BaseException:
                if process.poll() is None:
                    process.terminate()  # Host Docker client only; service shutdown occurs in finally.
                raise
        return logfile.read_text(encoding='utf-8').strip()

    def baseline(self):
        ids = normal.output(['docker','ps','-aq']).splitlines()
        containers = json.loads(normal.output(['docker','inspect',*ids])) if ids else []
        # Raw environments are not published; keep only preservation-relevant hashes and state.
        snapshot = {c['Id']: dict(name=c['Name'], image=c['Image'],
                    config_sha256=hashlib.sha256(json.dumps([c['Config'],c['HostConfig'],c['Mounts']],sort_keys=True).encode()).hexdigest(),
                    running=c['State']['Running'],started=c['State']['StartedAt']) for c in containers}
        (self.directory/'containers-before.json').write_text(json.dumps(snapshot,indent=2)+'\n')
        assert_exclusive(containers)
        config = json.loads(normal.output(self.compose+['config','--format','json']))
        assert set(self.caps)==set(config['services']),'Unexpected services in selected profile'
        for service in self.caps:
            s=config['services'][service]
            assert int(s['mem_limit'])==int(s['memswap_limit'])==self.caps[service]*MIB
            assert not s.get('ports') and s['pull_policy']=='never'
            assert set(s['networks'])=={'backend'}
            assert normal.output(['docker','image','inspect',s['image'],'--format','{{.Id}}'])==s['image'].split('@')[1]
        (self.directory/'effective-compose.json').write_text(json.dumps(config,indent=2)+'\n')
        self.before = snapshot
        for name, args in [('images',['docker','image','ls','-q','--no-trunc']),
                           ('volumes',['docker','volume','ls','-q']),
                           ('networks',['docker','network','ls','-q','--no-trunc'])]:
            (self.directory/(name+'-before.txt')).write_text(normal.output(args)+'\n')

    def admit(self):
        compass = int(normal.output(['powershell','-NoProfile','-Command',
                      "@(Get-Process -Name '*Compass*' -ErrorAction SilentlyContinue).Count"]))
        samples=[]
        for index in range(3):
            disk_guard()
            host=host_available_mib()
            vm=docker_memory()
            reason=admission_reason(host,vm['available_mib'],compass>0,self.caps)
            sample=dict(windows_mib=host,docker=vm,reason=reason)
            samples.append(sample)
            (self.directory/'admission.json').write_text(json.dumps(samples,indent=2)+'\n')
            print('LITE ADMISSION '+json.dumps(sample),flush=True)
            if reason or vm['swap_kib']:
                raise RuntimeError(reason or 'Cold admission refuses VM swap usage')
            if index < 2:
                time.sleep(7.5)

    def stage(self, service):
        self.monitor.check()
        disk_guard()
        remaining=sum(cap for s,cap in self.caps.items() if s not in self.names)
        if self.monitor.latest:
            if time.monotonic()-self.monitor.epoch-self.monitor.latest['elapsed_seconds']>5:
                raise RuntimeError('Progression refuses stale memory telemetry')
            if any(m['current'] >= .80*self.caps[s]*MIB for s,m in self.monitor.latest['containers'].items()):
                raise RuntimeError('Progression paused: an active container is at >=80%')
            minimum=1024+remaining
            if min(self.monitor.latest['windows_available_mib'],self.monitor.latest['docker']['available_mib']) < minimum:
                raise RuntimeError('Progressive guard refuses next stage; remaining caps + 1024 MiB not available')
        name=f'socialtrend-a-l25-{self.session_id}-{service}'
        self.names[service]=name
        self.command(self.compose+['run','--no-deps','--use-aliases','--name',name,'-d',service])
        self.monitor.expected.add(service)
        print('LITE STARTED '+service,flush=True)
        self.wait_healthy(service)

    def wait_healthy(self,service):
        name=self.names[service]
        deadline=time.monotonic()+160
        healthy_since=None
        while time.monotonic()<deadline:
            self.monitor.check()
            state=json.loads(self.command(['docker','inspect','--format','{{json .State}}',name]))
            if not state['Running'] or state['OOMKilled']:
                raise RuntimeError(service+' exited during qualification')
            if state.get('Health',{}).get('Status')=='healthy':
                healthy_since=healthy_since or time.monotonic()
                if time.monotonic()-healthy_since>=30:
                    print('LITE HEALTHY/STABLE '+service,flush=True)
                    return
            else:
                healthy_since=None
            time.sleep(1)
        raise RuntimeError(service+' health/stability timeout')

    def spark(self,mode):
        disk_guard()
        self.monitor.check()
        if min(self.monitor.latest['windows_available_mib'], self.monitor.latest['docker']['available_mib']) < 2048:
            raise RuntimeError('Spark incremental admission requires 1024 MiB new cap + 1024 MiB margin')
        producer=json.loads(normal.metadata(self.run_id).read_text())
        name=f'socialtrend-a-l25-{self.run_id}-spark-{mode}'
        self.names['spark-integration-lite']=name
        shell=SPARK_SHELL
        result=self.command(COMPOSE+['run','--no-deps','--use-aliases','--name',name,
                '--entrypoint','/bin/bash','spark-integration-lite','-c',shell,'--',
                '--master','local[1]','--driver-memory','512m','/opt/integration/technical_pipeline.py',
                '--mode',mode,'--run-id',self.run_id,'--starting-offsets',json.dumps(producer['starting_offsets'],separators=(',',':'))])
        reports=[line[len('SOCIALTREND_INTEGRATION '):] for line in result.splitlines() if line.startswith('SOCIALTREND_INTEGRATION ')]
        assert len(reports)==1
        (self.directory/(mode+'-proof.json')).write_text(json.dumps(json.loads(reports[0]),indent=2)+'\n')
        print('LITE SPARK '+mode+' PASS',flush=True)

    def shutdown(self):
        # Explicit names, reverse service order. Never stop normal services or delete resources.
        for service in ('spark-integration-lite','kafka-lite','mongodb-lite','datanode-lite','namenode-lite'):
            name=self.names.get(service)
            if not name:
                continue
            self.monitor.expected.discard(service)
            self.monitor.stopping.add(service)
            try:
                state=json.loads(normal.output(['docker','inspect','--format','{{json .State}}',name]))
                if state['Running']:
                    subprocess.run(['docker','stop','--timeout','60' if service in ('kafka-lite','mongodb-lite') else '45',name],check=True)
            except subprocess.CalledProcessError:
                print('Shutdown inspection/stop failed for '+name,flush=True)

    def run(self):
        status='FAIL'
        error=None
        try:
            self.baseline()
            self.admit()
            self.monitor.start()
            while self.monitor.latest is None:
                self.monitor.check()
                time.sleep(.1)
            for service in ('namenode-lite','datanode-lite','kafka-lite','mongodb-lite'):
                self.stage(service)
            # All administrative commands now execute under the same continuous monitor.
            normal.CLI[-1]=self.names['kafka-lite']
            normal.output=self.command
            normal.produce(self.run_id,command_runner=self.command)
            self.spark('initial')
            self.spark('resume')
            self.monitor.check()
            status='PASS'
        except Exception as exc:
            error=str(exc)
            print('LITE RESULT FAIL: '+error,flush=True)
        finally:
            # Restore the unmonitored read-only utility for cleanup after a monitor refusal.
            normal.output=lambda args,**kwargs: subprocess.check_output(args,text=True,encoding='utf-8').strip()
            self.shutdown()
            summary=self.monitor.stop()
            if summary['reason']:
                status='FAIL'
                error=error or summary['reason']
            result=dict(status=status,error=error,memory=summary,containers=self.names,run_id=self.run_id)
            (self.directory/'result.json').write_text(json.dumps(result,indent=2)+'\n')
            print(json.dumps(result,indent=2),flush=True)
        return status=='PASS'


if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--run-id',required=True)
    args=parser.parse_args()
    raise SystemExit(0 if Trial(args.run_id).run() else 1)
