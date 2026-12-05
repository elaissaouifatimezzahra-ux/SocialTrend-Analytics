"""Sequential read-only demonstrations using retained, successfully qualified containers."""
import argparse
import json
import os
from pathlib import Path
import socket
import subprocess
import time

import install_dependencies
import run_integration as normal
from run_groups import GroupTrial
from run_lite import Trial,ROOT,assert_exclusive
from monitor_memory import host_available_mib,docker_memory
from technical_pipeline import canonical


def successful(run_id,group):
    normal.validate_run_id(run_id)
    matches=[]
    for p in (normal.RUNTIME/'groups').glob(run_id+'-'+group+'*/result.json'):
        result=json.loads(p.read_text())
        if result.get('group')==group and result.get('run_id')==run_id and result['status']=='PASS':
            matches.append((p,result))
    if not matches: raise RuntimeError('No successful '+group+' proof for '+run_id)
    return max(matches,key=lambda pair:pair[0].stat().st_mtime)


class Viewer(Trial):
    def __init__(self,run_id,target,seconds,budget,launch):
        self.source,self.proof=successful(run_id,{'kafka':'a','hdfs':'b','mongo':'c'}[target])
        selected={'kafka':['kafka-lite'],'hdfs':['namenode-lite','datanode-lite'],'mongo':['mongodb-lite']}[target]
        caps={s:{'kafka-lite':768,'namenode-lite':512,'datanode-lite':384,'mongodb-lite':1024}[s] for s in selected}
        if target=='mongo': caps['mongodb-proxy']=64
        session='v-'+target+'-'+time.strftime('%Y%m%d-%H%M%S')
        super().__init__(session,caps=caps,category='views')
        self.run_id=run_id; self.target=target; self.seconds=seconds; self.budget=budget; self.launch=launch
        self.targets={s:self.proof['containers'][s] for s in selected}
        if target=='mongo': self.targets['mongodb-proxy']='socialtrend-a-mongodb-proxy-1'

    def run(self):
        result={'status':'FAIL','target':self.target,'run_id':self.run_id}
        try:
            install_dependencies.disk_guard(3.9 if self.budget==4 else 2.9)
            ids=normal.output(['docker','ps','-aq']).splitlines()
            all_containers=json.loads(normal.output(['docker','inspect',*ids]))
            assert_exclusive(all_containers)
            selected={c['Name'].lstrip('/'):c for c in all_containers}
            for service,name in self.targets.items():
                c=selected[name]
                assert c['HostConfig']['Memory']==self.caps[service]*1024**2
                assert c['HostConfig']['ReadonlyRootfs'] and c['Config']['Labels']['com.docker.compose.service']==service
                if service=='mongodb-proxy':
                    bindings=c['HostConfig']['PortBindings']
                    assert bindings=={'27018/tcp':[{'HostIp':'127.0.0.1','HostPort':'27018'}]}
                else: assert not c['HostConfig']['PortBindings']
            required=sum(self.caps.values())+1024
            extra=512 if self.target=='mongo' else 0
            if host_available_mib()<required+extra or docker_memory()['available_mib']<required:
                raise RuntimeError('Read-only demonstration memory admission refused')
            self.monitor.start()
            while self.monitor.latest is None:
                self.monitor.check();time.sleep(.1)
            for service,name in self.targets.items():
                self.names[service]=name
                self.command(['docker','start',name]);self.monitor.expected.add(service)
                if service!='mongodb-proxy': self.wait_healthy(service)
            if self.target=='kafka':
                normal.CLI[-1]=self.names['kafka-lite']
                normal.CLI[-1:-1]=['-e','KAFKA_GC_LOG_OPTS=-Xlog:gc=warning:stderr:time']
                normal.output=self.command
                values=GroupTrial.consume(self)
                print(json.dumps(values,indent=2),flush=True)
                result['events']=values
            elif self.target=='hdfs':
                data=json.loads((self.source.parent/'initial-proof.json').read_text())
                path=data['batches'][0]['parquet'].removeprefix('hdfs://namenode:9000')
                assert path.startswith('/socialtrend/checkpoints/technical-integration-2-5/'+self.run_id+'/')
                url='http://127.0.0.1:9870/webhdfs/v1'+path+'?op=LISTSTATUS&user.name=hadoop'
                listing=json.loads(self.command(['docker','exec','-u','hadoop',self.names['namenode-lite'],
                                      'curl','--fail','--silent','--show-error',url]))
                assert any(f['pathSuffix'].endswith('.parquet') for f in listing['FileStatuses']['FileStatus'])
                print(json.dumps(listing,indent=2),flush=True)
                result['listing']=listing
            else:
                with socket.create_connection(('127.0.0.1',27018),timeout=5): pass
                values=json.loads((self.source.parent/'mongo-proof.json').read_text())['values']
                code="load('/opt/socialtrend-mongodb/connection.js'); const c=connectRole('reader'); print(JSON.stringify(c.getDB('socialtrend_technical').spark_records.find({run_id:"+json.dumps(self.run_id)+"},{_id:0,test_id:0}).toArray()));"
                observed=json.loads(self.command(['docker','exec',self.names['mongodb-lite'],
                                                 'mongosh','--quiet','--nodb','--eval',code]))
                assert canonical(observed)==canonical(values),'MongoDB read-only persistence check failed'
                result['authenticated_persistence_read']=True
                callback=getattr(self,'read_only_callback',None)
                if callback is not None:
                    result['business_read_only_validation']=callback()
                print(json.dumps(dict(values=values,compass_filter={'run_id':self.run_id},
                                     collection='socialtrend_technical.spark_records'),indent=2),flush=True)
                if self.launch:
                    profile=ROOT/'infrastructure/runtime/mongodb/secrets/compass-reader.json'
                    identifier=json.loads(profile.read_text(encoding='utf-8-sig'))['connections'][0]['id']
                    exe=Path(os.environ['LOCALAPPDATA'])/'MongoDBCompass/MongoDBCompass.exe'
                    if not exe.exists(): raise RuntimeError('Installed Compass executable not found')
                    env=os.environ.copy();env.pop('ELECTRON_RUN_AS_NODE',None)
                    subprocess.Popen([str(exe),'--file='+str(profile),identifier],env=env,
                                     stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
                deadline=time.monotonic()+self.seconds
                print('Local read-only view window: '+str(self.seconds)+' seconds',flush=True)
                while time.monotonic()<deadline:
                    self.monitor.check();time.sleep(.2)
                result['values']=values
            self.monitor.check();result['status']='PASS'
        except Exception as exc:
            result['error']=str(exc) or type(exc).__name__
        finally:
            normal.output=lambda args,**kwargs:subprocess.check_output(args,text=True,encoding='utf-8').strip()
            if 'mongodb-proxy' in self.names:
                self.monitor.expected.discard('mongodb-proxy');self.monitor.stopping.add('mongodb-proxy')
                subprocess.run(['docker','stop','--timeout','15',self.names.pop('mongodb-proxy')],check=True)
            self.shutdown()
            result['memory']=self.monitor.stop()
            if result['memory']['reason']: result['status']='FAIL'
            (self.directory/'view-result.json').write_text(json.dumps(result,indent=2)+'\n')
            print(json.dumps(result,indent=2),flush=True)
        return result['status']=='PASS'


if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--run-id',required=True)
    p.add_argument('--target',choices=['kafka','hdfs','spark','mongo'],required=True)
    p.add_argument('--seconds',type=int,choices=range(181),default=180)
    p.add_argument('--launch-compass',action='store_true')
    p.add_argument('--mongodb-disk-budget-gib',type=int,choices=[3,4],default=3)
    a=p.parse_args();normal.validate_run_id(a.run_id)
    if a.target=='spark':
        path,result=successful(a.run_id,'b')
        print((path.parent/'initial-proof.json').read_text())
        print((path.parent/'resume-proof.json').read_text())
    else:
        raise SystemExit(0 if Viewer(a.run_id,a.target,a.seconds,a.mongodb_disk_budget_gib,a.launch_compass).run() else 1)
