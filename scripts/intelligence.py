"""Sequential phase 6 Spark groups, reusing the qualified business lifecycle and caps."""
import argparse
import json
from pathlib import Path
import sys,time,re

ROOT=Path(__file__).resolve().parents[1]
sys.path[:0]=[str(ROOT/'scripts'),str(ROOT/'infrastructure/integration')]
from business import BusinessTrial,SPARK_SHELL,Trial
import run_groups,run_lite
from phase67_resources import disk_guard
from technical_pipeline import validate_run_id


class IntelligenceTrial(BusinessTrial):
    def __init__(self,run_id,mode):
        validate_run_id(run_id)
        if mode not in ('export','topics','enrich','verify','publish'):raise ValueError('Unsupported NLP mode')
        super().__init__(run_id,'publish' if mode=='publish' else 'batch',spark_disk_budget_gib=4,mongodb_disk_budget_gib=5)
        self.spark_disk_budget_gib=10;self.mongodb_disk_budget_gib=11
        self.mode=mode;self.business_group='nlp-'+mode
        if mode=='publish':
            self.caps={'mongodb-lite':1024,'collector':256}
            self.compose[-1]='integration-mongo'
            from business import BusinessMonitor
            self.monitor=BusinessMonitor(self.directory,self.caps)
        if mode=='topics':
            self.caps={k:v for k,v in self.caps.items() if k=='spark-integration-lite'}
            index=self.compose.index('--profile')
            self.compose[index:index]=['-f',str(ROOT/'infrastructure/compose.nlp-topics.yaml')]
            self.compose[-1]='nlp-topics'
            from business import BusinessMonitor
            self.monitor=BusinessMonitor(self.directory,self.caps)
    def baseline(self):
        required='stream.json' if self.mode=='export' else 'nlp-input-manifest.json' if self.mode=='topics' else 'nlp-topics.json' if self.mode=='enrich' else 'nlp-enrich.json'
        if not (self.business_dir/required).exists():raise RuntimeError('Missing NLP prerequisite')
        if self.mode=='publish':
            caps=self.caps;self.caps={'mongodb-lite':1024}
            try:Trial.baseline(self)
            finally:self.caps=caps
        else:Trial.baseline(self)
    def action(self):
        if self.mode=='publish':
            self.command(['docker','exec',self.names['mongodb-lite'],'mongosh','--quiet','--nodb','/opt/socialtrend-mongodb/nlp-schema.js'])
            self.publish_group()
            return
        disk_guard();self.monitor.check()
        if min(self.monitor.latest['windows_available_mib'],self.monitor.latest['docker']['available_mib'])<2048:raise RuntimeError('Spark incremental reserve unavailable')
        name='socialtrend-a-nlp-'+self.mode+'-'+str(time.time_ns());self.names['spark-integration-lite']=name
        text=self.command(self.compose+['run','--no-deps','--use-aliases','--name',name,'--entrypoint','/bin/bash',
            'spark-integration-lite','-c',SPARK_SHELL,'--','--master','local[1]','--driver-memory','512m',
            '/opt/business/nlp/job.py','--run-id',self.run_id,'--mode',self.mode])
        if re.search(r'\bOutOfMemoryError\b|Failed to start the native thread',text):raise RuntimeError('JVM memory error')
        if 'SOCIALTREND_NLP ' not in text:raise RuntimeError('No NLP job proof')

    def publish_group(self):
        from business import SPARK_IMAGE
        disk_guard();self.monitor.check()
        if min(self.monitor.latest['windows_available_mib'],self.monitor.latest['docker']['available_mib'])<1280:
            raise RuntimeError('Publisher cap plus 1 GiB reserve unavailable')
        name='socialtrend-a-nlp-publisher-'+str(time.time_ns());self.names['collector']=name
        command=['docker','create','--pull','never','--name',name,'--network','socialtrend-a_backend',
            '--label','com.docker.compose.project=socialtrend-a','--label','com.docker.compose.service=collector',
            '--read-only','--user','1000:100','--memory','256m','--memory-swap','256m','--cpus','0.5',
            '--pids-limit','64','--cap-drop','ALL','--security-opt','no-new-privileges:true',
            '--log-driver','local','--log-opt','max-size=1m','--log-opt','max-file=2',
            '--tmpfs','/tmp:rw,noexec,nosuid,nodev,size=8m,uid=1000,gid=100,mode=0700',
            '--env','PYTHONPATH=/opt/business:/opt/integration:/opt/integration-vendor',
            '--entrypoint','/usr/local/bin/python3.11']
        for source,dest in [(ROOT/'services','/opt/business'),(ROOT/'infrastructure/integration','/opt/integration'),
                            (ROOT/'infrastructure/runtime/integration/vendor','/opt/integration-vendor')]:
            command+=['--mount',f'type=bind,src={source},dst={dest},readonly']
        command+=['--mount',f'type=bind,src={ROOT / "data/business"},dst=/runtime']
        for role in ('reader','writer'):
            command+=['--mount',f'type=bind,src={ROOT / "infrastructure/runtime/mongodb/secrets" / ("mongodb_"+role+"_password")},dst=/run/secrets/mongodb_{role}_password,readonly']
        self.command(command+[SPARK_IMAGE,'-B','/opt/business/nlp/publish.py','--run-id',self.run_id])
        text=self.command(['docker','start','-a',name])
        state=json.loads(self.command(['docker','inspect','--format','{{json .State}}',name]))
        if state['ExitCode'] or state['OOMKilled'] or 'SOCIALTREND_NLP ' not in text:raise RuntimeError('NLP publisher failed')


if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--run-id',default='bluesky-20261205-b');p.add_argument('--mode',choices=['export','topics','enrich','verify','publish'],required=True)
    a=p.parse_args();run_groups.disk_guard=disk_guard;run_lite.disk_guard=disk_guard
    if not IntelligenceTrial(a.run_id,a.mode).run():raise SystemExit(1)
