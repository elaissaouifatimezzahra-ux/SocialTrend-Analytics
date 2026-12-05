"""Guarded business groups; reuses qualified images, caps, volumes and memory monitor."""
import argparse
from datetime import datetime,timezone
import json
import re
from pathlib import Path
import subprocess
import sys
import time

ROOT=Path(__file__).resolve().parents[1]
sys.path[:0]=[str(ROOT/'infrastructure/integration'),str(ROOT/'services')]
import run_groups
import run_lite
import run_integration as normal
import install_dependencies
from run_groups import GroupTrial
from run_lite import Trial, SPARK_SHELL
from monitor_memory import Monitor
from technical_pipeline import validate_run_id
from socialtrend.collector import atomic_json
from socialtrend.contracts import TOPIC

RUNTIME=ROOT/'data/business'
SPARK_IMAGE='sha256:4cebc72a1717f64e1d02f0279e7ec584f171b905e82ba457660b72487de35891'


class BusinessMonitor(Monitor):
    def sample(self):
        result=super().sample()
        for service,metric in result['containers'].items():
            diagnostic=metric.get('diagnostics') or {}
            if any(re.search(r'\bOutOfMemoryError\b|Direct buffer memory',line) for line in diagnostic.get('heap_gc_lines',[])):
                self.fail(service+': JVM memory error observed')
        result['failure']=self.reason
        return result


class BusinessTrial(GroupTrial):
    def __init__(self,run_id,group,maximum=1000,seconds=300,analysis=None,spark_disk_budget_gib=3,mongodb_disk_budget_gib=4):
        category={'collect':'a','reference':'a','stream':'b','batch':'c','retention':'c','publish':'c','hdfs-view':'b'}[group]
        Trial.__init__(self,'biz-'+str(time.time_ns()),caps=run_groups.GROUPS[category],
                       compose=run_groups.compose_for(category),category='business')
        self.run_id=run_id;self.group=category;self.mongodb_disk_budget_gib=mongodb_disk_budget_gib
        self.business_group=group; self.maximum=maximum; self.seconds=seconds
        self.analysis=analysis or dict(baseline_minutes=5,minimum=10,ratio=3.0)
        self.spark_disk_budget_gib=spark_disk_budget_gib
        # Compose override inserted before --profile; no original configuration rewritten.
        index=self.compose.index('--profile')
        self.compose[index:index]=['-f',str(ROOT/'infrastructure/compose.business.yaml')]
        if group in ('batch','retention'):
            # Reuse the qualified HDFS/Spark subset of C, without MongoDB.
            self.compose[-1]='business-batch'; self.caps.pop('mongodb-lite')
        if group=='hdfs-view':
            self.compose[-1]='business-hdfs';self.caps.pop('kafka-lite');self.caps.pop('spark-integration-lite')
        if group in ('collect','reference'): self.caps['collector']=256
        self.monitor=BusinessMonitor(self.directory,self.caps)
        RUNTIME.mkdir(parents=True,exist_ok=True)
        self.business_dir=RUNTIME/run_id
        self.business_dir.mkdir(exist_ok=True)

    def baseline(self):
        prerequisites={'stream':['collector.json','kafka-persistence.json'],
                       'batch':['stream.json'],'publish':['batch.json'],
                       'reference':['collector.json'],'retention':[],'collect':[],'hdfs-view':['stream.json']}
        if any(not (self.business_dir/name).exists() for name in prerequisites[self.business_group]):
            raise RuntimeError('Missing prerequisite proof; no service started')
        if self.business_group in ('collect','reference'):
            # Collector is created separately, with its own fully specified security/cap below.
            caps=self.caps; self.caps={k:v for k,v in caps.items() if k!='collector'}
            try: Trial.baseline(self)
            finally: self.caps=caps
        else: Trial.baseline(self)

    def python_container(self,module,args,egress=False):
        name='socialtrend-a-business-'+self.run_id+'-'+str(time.time_ns())
        self.names['collector']=name
        command=['docker','create','--pull','never','--name',name,'--network','socialtrend-a_backend',
            '--label','com.docker.compose.project=socialtrend-a','--label','com.docker.compose.service=collector',
            '--read-only','--user','1000:100','--memory','256m','--memory-swap','256m','--cpus','0.5',
            '--pids-limit','64','--cap-drop','ALL','--security-opt','no-new-privileges:true',
            '--log-driver','local','--log-opt','max-size=1m','--log-opt','max-file=2',
            '--tmpfs','/tmp:rw,noexec,nosuid,nodev,size=8m,uid=1000,gid=100,mode=0700',
            '--mount',f'type=bind,src={ROOT / "services"},dst=/opt/business,readonly',
            '--mount',f'type=bind,src={ROOT / "infrastructure/runtime/business/vendor"},dst=/opt/vendor,readonly',
            '--mount',f'type=bind,src={RUNTIME},dst=/runtime',
            '--env','PYTHONPATH=/opt/business:/opt/vendor','--entrypoint','/usr/local/bin/python3.11',
            SPARK_IMAGE,'-B','-m',module,*args]
        self.command(command)
        if egress: self.command(['docker','network','connect','socialtrend-a_edge',name])
        # No published ports; egress enabled only for the fixed TLS Jetstream destination.
        self.command(['docker','start','-a',name])
        state=json.loads(self.command(['docker','inspect','--format','{{json .State}}',name]))
        if state['ExitCode']!=0 or state['OOMKilled']: raise RuntimeError('Collector/verification failed')
        self.names.pop('collector',None)

    def submit(self,mode):
        install_dependencies.disk_guard(4.9 if self.mongodb_disk_budget_gib==5 else 3.9,
                                        3.9 if self.spark_disk_budget_gib==4 else 2.9); self.monitor.check()
        if min(self.monitor.latest['windows_available_mib'],self.monitor.latest['docker']['available_mib'])<2048:
            raise RuntimeError('Spark incremental cap + 1 GiB margin unavailable')
        name='socialtrend-a-business-'+self.run_id+'-'+mode+'-'+str(time.time_ns())
        self.names['spark-integration-lite']=name
        output=self.command(self.compose+['run','--no-deps','--use-aliases','--name',name,
            '--entrypoint','/bin/bash','spark-integration-lite','-c',SPARK_SHELL,'--',
            '--master','local[1]','--driver-memory','512m','/opt/business/stream-processing/pipeline.py',
            '--run-id',self.run_id,'--mode',mode])
        if re.search(r'\bOutOfMemoryError\b|Failed to start the native thread|A fatal error has been detected',output):
            raise RuntimeError('JVM resource error in business command log; result not qualified')
        reports=[x.removeprefix('SOCIALTREND_BUSINESS ') for x in output.splitlines() if x.startswith('SOCIALTREND_BUSINESS ')]
        if len(reports)!=1: raise RuntimeError('Missing business proof; inspect private command log')
        proof=json.loads(reports[0])
        atomic_json(self.directory/(mode+'-proof.json'),proof)
        print('BUSINESS '+mode+' PASS',flush=True)

    def action(self):
        if self.business_group=='hdfs-view':
            paths=['/socialtrend/bronze/posts/run_id='+self.run_id,
                   '/socialtrend/silver/cleaned_posts/run_id='+self.run_id]
            if (self.business_dir/'batch.json').exists():
                paths+=['/socialtrend/gold/hashtags/run_id='+self.run_id,'/socialtrend/gold/trends/run_id='+self.run_id]
            listings={}
            for path in paths:
                url='http://127.0.0.1:9870/webhdfs/v1'+path+'?op=LISTSTATUS&user.name=hadoop'
                listings[path]=json.loads(self.command(['docker','exec','-u','hadoop',self.names['namenode-lite'],
                    'curl','--fail','--silent','--show-error',url]))
            permissions={}
            roots=['bronze/posts','silver/cleaned_posts','silver/enriched_posts','gold/trends','gold/hashtags',
                   'gold/sentiments','gold/topics','checkpoints','rejected']
            for root in roots:
                url='http://127.0.0.1:9870/webhdfs/v1/socialtrend/'+root+'?op=GETFILESTATUS&user.name=hadoop'
                status=json.loads(self.command(['docker','exec','-u','hadoop',self.names['namenode-lite'],
                    'curl','--fail','--silent','--show-error',url]))['FileStatus']
                expected='700' if root in ('checkpoints','rejected') else '750'
                if status['permission']!=expected or status['owner']!='hadoop':raise RuntimeError('Data Lake parent permission regression')
                permissions[root]=dict(permission=status['permission'],owner=status['owner'],group=status['group'])
            atomic_json(self.business_dir/'hdfs-view.json',dict(status='PASS',listings=listings,permissions=permissions,contents_read=False))
            print(json.dumps(listings,ensure_ascii=True))
        elif self.business_group=='reference':
            self.python_container('socialtrend.verify_kafka',[self.run_id,'--reference'])
        elif self.business_group=='collect':
            if (self.business_dir/'run.json').exists(): raise RuntimeError('Run already attempted; no automatic recollection')
            kafka=self.names['kafka-lite']
            normal.CLI[-1]=kafka
            normal.CLI[-1:-1]=['-e','KAFKA_GC_LOG_OPTS=-Xlog:gc=warning:stderr:time']
            normal.TOPIC=TOPIC; normal.output=self.command
            self.command(normal.CLI+['/bin/bash','/opt/socialtrend-kafka/init-topics.sh'])
            offsets=normal.offsets()
            atomic_json(self.business_dir/'run.json',dict(run_id=self.run_id,
                created_at=datetime.now(timezone.utc).isoformat().replace('+00:00','Z'),
                starting_offsets={TOPIC:offsets}, maximum=self.maximum,seconds=self.seconds,analysis=self.analysis))
            self.python_container('socialtrend.collector',['--run-id',self.run_id,'--maximum',str(self.maximum),'--seconds',str(self.seconds)],True)
            end=normal.offsets()
            atomic_json(self.business_dir/'offsets.json',end)
            self.monitor.expected.discard('kafka-lite');self.monitor.stopping.add('kafka-lite')
            self.command(['docker','restart','--timeout','60',kafka])
            self.monitor.stopping.discard('kafka-lite');self.monitor.expected.add('kafka-lite')
            self.wait_healthy('kafka-lite')
            self.python_container('socialtrend.verify_kafka',[self.run_id])
        elif self.business_group=='stream':
            validated=self.business_dir/'batch.json'
            if validated.exists() and json.loads(validated.read_text()).get('independent_reference_coherent'):
                # Existing physical outputs were independently revalidated by Batch;
                # preserve them and qualify the outstanding checkpoint resume only.
                self.submit('resume')
            else:
                self.submit('stream'); self.submit('resume')
        elif self.business_group=='publish':
            self.command(['docker','exec',self.names['mongodb-lite'],'mongosh','--quiet','--nodb',
                          '/opt/socialtrend-mongodb/business-schema.js'])
            self.submit('publish')
        else: self.submit(self.business_group)

    def run(self):
        status='FAIL';error=None
        try:
            self.baseline(); self.admit(); self.monitor.start()
            while self.monitor.latest is None: self.monitor.check(); time.sleep(.1)
            for service in self.caps:
                if service not in ('spark-integration-lite','collector'): self.stage(service)
            self.action();self.monitor.check();status='PASS'
        except Exception as e:
            error=str(e);print('BUSINESS FAIL: '+error,flush=True)
        finally:
            normal.output=lambda args,**kwargs:subprocess.check_output(args,text=True,encoding='utf-8').strip()
            self.shutdown()
            summary=self.monitor.stop()
            if summary['reason']: status='FAIL';error=error or summary['reason']
            result=dict(status=status,error=error,run_id=self.run_id,group=self.business_group,
                        memory=summary,admission_mib=sum(self.caps.values())+1024,containers=self.names,
                        spark_disk_budget_gib=self.spark_disk_budget_gib,mongodb_disk_budget_gib=self.mongodb_disk_budget_gib)
            atomic_json(self.directory/'business-result.json',result)
            print(json.dumps(result,indent=2),flush=True)
        return status=='PASS'

    def shutdown(self):
        name=self.names.get('collector')
        if name:
            self.monitor.stopping.add('collector')
            subprocess.run(['docker','stop','--timeout','25',name],check=False)
        super().shutdown()


def main():
    p=argparse.ArgumentParser();p.add_argument('--run-id',required=True)
    p.add_argument('--group',choices=['all','collect','reference','stream','batch','publish','retention','hdfs-view'],default='all')
    p.add_argument('--maximum',type=int,default=1000);p.add_argument('--seconds',type=int,default=300)
    p.add_argument('--trend-baseline-minutes',type=int,default=5)
    p.add_argument('--trend-minimum',type=int,default=10);p.add_argument('--trend-ratio',type=float,default=3.0)
    p.add_argument('--spark-disk-budget-gib',type=int,choices=[3,4],default=3,
                   help='4 requires explicit phase 3-5 approval; never changes the historical baseline')
    p.add_argument('--mongodb-disk-budget-gib',type=int,choices=[4,5],default=4,
                   help='5 requires explicit phase 3-5 approval; normal guards remain unchanged')
    a=p.parse_args();validate_run_id(a.run_id)
    if not 1<=a.maximum<=1000 or not 1<=a.seconds<=300: raise ValueError('Authorized collection bound')
    if not 1<=a.trend_baseline_minutes<=60 or not 1<=a.trend_minimum<=1000 or not 1<=a.trend_ratio<=100:
        raise ValueError('Detection parameter bound')
    analysis=dict(baseline_minutes=a.trend_baseline_minutes,minimum=a.trend_minimum,ratio=a.trend_ratio)
    # Reuse the explicit 4 GiB Mongo integration exception, never resets a historical baseline.
    run_groups.disk_guard=lambda:install_dependencies.disk_guard(4.9 if a.mongodb_disk_budget_gib==5 else 3.9,
                                                               3.9 if a.spark_disk_budget_gib==4 else 2.9)
    run_lite.disk_guard=run_groups.disk_guard
    groups=['collect','stream','batch','publish','retention'] if a.group=='all' else [a.group]
    for group in groups:
        if not BusinessTrial(a.run_id,group,a.maximum,a.seconds,analysis,a.spark_disk_budget_gib,a.mongodb_disk_budget_gib).run(): raise SystemExit(1)


if __name__=='__main__':main()
