"""Functional acceptance in explicitly authorized service groups, one traceable run ID."""
import argparse
import json
import subprocess
import time

import run_integration as normal
from run_lite import Trial, ROOT, SPARK_SHELL
from monitor_memory import Monitor,admission_reason,host_available_mib,docker_memory
from technical_pipeline import events
from install_dependencies import disk_guard
import install_dependencies
import run_lite

COMPOSE=['docker','compose','-f',str(ROOT/'infrastructure/compose.integration-groups.yaml')]
GROUPS={
    'mongo':{'mongodb-lite':1024},
    'a':{'kafka-lite':768},
    'b':{'namenode-lite':512,'datanode-lite':384,'kafka-lite':768,'spark-integration-lite':1024},
    'c':{'namenode-lite':512,'datanode-lite':256,'mongodb-lite':1024,'spark-integration-lite':1024},
}


def compose_for(group):
    command=list(COMPOSE)
    if group=='c':
        command+=['-f',str(ROOT/'infrastructure/compose.integration-c.yaml')]
    return command+['--profile','integration-'+group]


class GroupTrial(Trial):
    def __init__(self,run_id,group,attempt=None,mongodb_disk_budget_gib=3):
        session=run_id+'-'+group+('-'+attempt if attempt else '')
        super().__init__(session,caps=GROUPS[group],compose=compose_for(group),category='groups')
        self.run_id=run_id
        self.group=group
        self.mongodb_disk_budget_gib=mongodb_disk_budget_gib

    def admit(self):
        compass=int(normal.output(['powershell','-NoProfile','-Command',
                 "@(Get-Process -Name '*Compass*' -ErrorAction SilentlyContinue).Count"]))
        samples=[]
        stable=0
        deadline=time.monotonic()+180
        while time.monotonic()<deadline:
            disk_guard()
            host=host_available_mib(); vm=docker_memory()
            reason=admission_reason(host,vm['available_mib'],compass>0,self.caps)
            sample=dict(windows_mib=host,docker=vm,reason=reason)
            samples.append(sample)
            (self.directory/'admission.json').write_text(json.dumps(samples,indent=2)+'\n')
            print('GROUP '+self.group+' ADMISSION '+json.dumps(sample),flush=True)
            stable=stable+1 if reason is None and vm['swap_kib']==0 else 0
            if stable==3: return
            if compass: raise RuntimeError(reason)
            time.sleep(7.5)
        raise RuntimeError('Stable group admission unavailable within 180 seconds; no services started')

    def consume(self):
        producer=json.loads(normal.metadata(self.run_id).read_text())
        received=[]
        for partition,start in producer['starting_offsets'][normal.TOPIC].items():
            count=producer['end_offsets'][partition]-start
            if count:
                text=self.command(normal.CLI+['/opt/kafka/bin/kafka-console-consumer.sh',
                    '--bootstrap-server','kafka:9092','--topic',normal.TOPIC,'--partition',partition,
                    '--offset',str(start),'--max-messages',str(count),'--timeout-ms','10000'])
                received.extend(json.loads(line) for line in text.splitlines() if line.startswith('{'))
        assert sorted(received,key=lambda x:x['event_id'])==sorted(events(self.run_id),key=lambda x:x['event_id'])
        assert normal.offsets()==producer['end_offsets']
        return received

    def spark(self,mode):
        disk_guard()
        self.monitor.check()
        if min(self.monitor.latest['windows_available_mib'],self.monitor.latest['docker']['available_mib'])<2048:
            raise RuntimeError('Spark incremental admission refuses less than 2048 MiB')
        producer=json.loads(normal.metadata(self.run_id).read_text())
        assert producer['status']=='acknowledged' and producer['produced']==6
        name=f'socialtrend-a-g25-{self.session_id}-spark-{mode}'
        self.names['spark-integration-lite']=name
        shell=SPARK_SHELL
        output=self.command(self.compose+['run','--no-deps','--use-aliases','--name',name,
             '--entrypoint','/bin/bash','spark-integration-lite','-c',shell,'--',
             '--master','local[1]','--driver-memory','512m','/opt/integration/technical_pipeline.py',
             '--mode',mode,'--run-id',self.run_id,'--sink','hdfs-only' if self.group=='b' else 'dual',
             '--starting-offsets',json.dumps(producer['starting_offsets'],separators=(',',':'))])
        reports=[line[len('SOCIALTREND_INTEGRATION '):] for line in output.splitlines() if line.startswith('SOCIALTREND_INTEGRATION ')]
        assert len(reports)==1,'Missing Spark result; inspect command log'
        result=json.loads(reports[0])
        (self.directory/(mode+'-proof.json')).write_text(json.dumps(result,indent=2)+'\n')
        print('GROUP '+self.group+' SPARK '+mode+' PASS',flush=True)
        return result

    def action(self):
        if self.group=='mongo':
            code="load('/opt/socialtrend-mongodb/connection.js'); const c=connectRole('reader'); const v=c.getDB('socialtrend_technical').records.find({run_id:'mongo-20261205-b'},{_id:0,value:1}).toArray().map(x=>x.value).sort((a,b)=>a-b); if(JSON.stringify(v)!=='[3,5,7,11]') throw Error('Persistence mismatch'); print(JSON.stringify({values:v,status:'PASS'}));"
            result=self.command(['docker','exec',self.names['mongodb-lite'],'mongosh','--quiet','--nodb','--eval',code])
            (self.directory/'mongo-qualification.json').write_text(result+'\n')
        else:
            if 'kafka-lite' in self.names:
                normal.CLI[-1]=self.names['kafka-lite']
                if not any('KAFKA_GC_LOG_OPTS=' in arg for arg in normal.CLI):
                    normal.CLI[-1:-1]=['-e','KAFKA_GC_LOG_OPTS=-Xlog:gc=warning:stderr:time']
                normal.output=self.command
            if self.group=='a':
                normal.produce(self.run_id,command_runner=self.command)
                before=self.consume()
                self.monitor.expected.discard('kafka-lite')
                self.monitor.stopping.add('kafka-lite')
                self.command(['docker','restart','--timeout','60',self.names['kafka-lite']])
                self.monitor.stopping.discard('kafka-lite')
                self.monitor.expected.add('kafka-lite')
                self.wait_healthy('kafka-lite')
                after=self.consume()
                assert before==after
                (self.directory/'kafka-persistence.json').write_text(json.dumps(dict(received=6,before=before,after=after),indent=2)+'\n')
            elif self.group=='b':
                self.spark('initial')
                self.spark('resume')
                assert normal.offsets()==json.loads(normal.metadata(self.run_id).read_text())['end_offsets']
            elif self.group=='c':
                self.spark('mongo')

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
            for service in self.caps:
                if service!='spark-integration-lite': self.stage(service)
            self.action()
            self.monitor.check()
            status='PASS'
        except Exception as exc:
            error=str(exc) or type(exc).__name__
            print('GROUP '+self.group+' FAIL: '+error,flush=True)
        finally:
            normal.output=lambda args,**kwargs: subprocess.check_output(args,text=True,encoding='utf-8').strip()
            self.shutdown()
            summary=self.monitor.stop()
            if summary['reason']:
                status='FAIL'; error=error or summary['reason']
            result=dict(group=self.group,run_id=self.run_id,status=status,error=error,
                        memory=summary,containers=self.names,admission_mib=sum(self.caps.values())+1024,
                        mongodb_disk_budget_gib=self.mongodb_disk_budget_gib)
            (self.directory/'result.json').write_text(json.dumps(result,indent=2)+'\n')
            print(json.dumps(result,indent=2),flush=True)
        return status=='PASS'


if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--run-id',required=True)
    parser.add_argument('--group',choices=['all',*GROUPS],default='all')
    parser.add_argument('--attempt')
    parser.add_argument('--mongodb-disk-budget-gib',type=int,choices=[3,4],default=3,
                        help='4 requires explicit user approval; historical baseline and Spark guard stay unchanged')
    args=parser.parse_args()
    if args.mongodb_disk_budget_gib==4:
        disk_guard=lambda: install_dependencies.disk_guard(mongodb_safety_gib=3.9)
        run_lite.disk_guard=disk_guard
    for group in GROUPS if args.group=='all' else [args.group]:
        if not GroupTrial(args.run_id,group,args.attempt,args.mongodb_disk_budget_gib).run(): raise SystemExit(1)
