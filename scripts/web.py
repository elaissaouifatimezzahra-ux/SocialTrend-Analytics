"""Guarded local web lifecycle, reusing qualified Mongo/relay containers and volumes."""
import argparse
import ctypes
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import time
import urllib.request
import uuid

ROOT=Path(__file__).resolve().parents[1]
RUNTIME=ROOT/'infrastructure/runtime/web'
sys.path[:0]=[str(ROOT/'scripts'),str(ROOT/'services'),str(ROOT/'infrastructure/integration')]
from phase67_resources import disk_guard
from monitor_memory import Monitor,host_available_mib,docker_memory
from view_results import successful
from run_lite import assert_exclusive
from socialtrend.collector import atomic_json

CAPS={'mongodb-lite':1024,'mongodb-proxy':64}
HOST_CAPS={'api':384,'dashboard':64}
# Existing Mongo demonstration reserve (including 512 MiB browser) plus native
# Python API/static-server envelopes. Node is only used for the separate build.
HOST_ADMISSION=sum(CAPS.values())+sum(HOST_CAPS.values())+1024+512
DOCKER_ADMISSION=sum(CAPS.values())+1024


def state(value):atomic_json(RUNTIME/'state.json',value)
def request(path):
    with urllib.request.urlopen('http://127.0.0.1:18000'+path,timeout=5) as r:return json.load(r)


def process_memory(pid):
    class Counters(ctypes.Structure):
        _fields_=[('cb',ctypes.c_ulong),('faults',ctypes.c_ulong)]+[(k,ctypes.c_size_t) for k in ('peak_working','working','peak_paged','paged','peak_nonpaged','nonpaged','pagefile','peak_pagefile','private')]
    kernel=ctypes.windll.kernel32;kernel.OpenProcess.restype=ctypes.c_void_p
    handle=kernel.OpenProcess(0x410,False,pid)
    if not handle:raise RuntimeError('Owned web process memory unavailable')
    c=Counters();c.cb=ctypes.sizeof(c)
    try:
        if not ctypes.windll.psapi.GetProcessMemoryInfo(ctypes.c_void_p(handle),ctypes.byref(c),c.cb):raise RuntimeError('Web process telemetry unavailable')
        times=[ctypes.c_ulonglong() for _ in range(4)]
        if not kernel.GetProcessTimes(ctypes.c_void_p(handle),*[ctypes.byref(t) for t in times]):raise RuntimeError('Process CPU telemetry unavailable')
        return dict(working_mib=c.working/1024**2,peak_working_mib=c.peak_working/1024**2,private_mib=c.private/1024**2,peak_private_mib=c.peak_pagefile/1024**2,cpu_seconds=(times[2].value+times[3].value)/1e7)
    finally:kernel.CloseHandle(ctypes.c_void_p(handle))


def descendants(pid):
    # Windows venv launchers may spawn the actual interpreter. Account for all
    # descendants instead of measuring just the small launcher process.
    class Entry(ctypes.Structure):
        _fields_=[('size',ctypes.c_ulong),('usage',ctypes.c_ulong),('pid',ctypes.c_ulong),('heap',ctypes.c_size_t),
                  ('module',ctypes.c_ulong),('threads',ctypes.c_ulong),('parent',ctypes.c_ulong),
                  ('priority',ctypes.c_long),('flags',ctypes.c_ulong),('exe',ctypes.c_wchar*260)]
    kernel=ctypes.windll.kernel32;kernel.CreateToolhelp32Snapshot.restype=ctypes.c_void_p
    handle=kernel.CreateToolhelp32Snapshot(2,0)
    if handle in (None,ctypes.c_void_p(-1).value):raise RuntimeError('Owned process tree unavailable')
    parents={};entry=Entry();entry.size=ctypes.sizeof(entry)
    try:
        ok=kernel.Process32FirstW(ctypes.c_void_p(handle),ctypes.byref(entry))
        while ok:
            parents[entry.pid]=entry.parent
            ok=kernel.Process32NextW(ctypes.c_void_p(handle),ctypes.byref(entry))
    finally:kernel.CloseHandle(ctypes.c_void_p(handle))
    result={pid}
    while True:
        added={p for p,parent in parents.items() if parent in result}-result
        if not added:return result
        result.update(added)


def tree_memory(pid):
    values=[process_memory(child) for child in descendants(pid)]
    return {key:sum(row[key] for row in values) for key in values[0]}


def serve(session):
    import msvcrt
    lock=(RUNTIME/'lifecycle.lock').open('a+b');lock.seek(0);lock.write(b'0');lock.flush();lock.seek(0)
    msvcrt.locking(lock.fileno(),msvcrt.LK_NBLCK,1)
    directory=RUNTIME/session;directory.mkdir(exist_ok=True)
    monitor=Monitor(directory,CAPS);children={};targets={};started=set();logs=[];error=None
    stop=RUNTIME/('stop-'+session)
    try:
        if not (ROOT/'frontend/dist/index.html').exists():raise RuntimeError('Dashboard build missing')
        disk_guard()
        containers=json.loads(subprocess.check_output(['docker','inspect',*subprocess.check_output(['docker','ps','-aq'],text=True).split()],text=True))
        assert_exclusive(containers)
        proof=successful('groups-20261205-b','c')[1]
        targets={'mongodb-lite':proof['containers']['mongodb-lite'],'mongodb-proxy':'socialtrend-a-mongodb-proxy-1'}
        index={c['Name'].lstrip('/'):c for c in containers}
        for service,name in targets.items():
            c=index[name]
            if c['HostConfig']['Memory']!=CAPS[service]*1024**2 or not c['HostConfig']['ReadonlyRootfs']:raise RuntimeError('Unexpected retained web container configuration')
            if c['Config']['Labels'].get('com.docker.compose.project')!='socialtrend-a':raise RuntimeError('Wrong project')
            expected={'27018/tcp':[{'HostIp':'127.0.0.1','HostPort':'27018'}]} if service=='mongodb-proxy' else {}
            if (c['HostConfig']['PortBindings'] or {})!=expected:raise RuntimeError('Unsafe Mongo port binding')
        for port in (18000,15173,27018):
            with socket.socket() as sock:
                if sock.connect_ex(('127.0.0.1',port))==0:raise RuntimeError('Local port already in use: '+str(port))
        stable=0;deadline=time.monotonic()+180
        while time.monotonic()<deadline:
            disk_guard();host=host_available_mib();vm=docker_memory()
            stable=stable+1 if host>=HOST_ADMISSION and vm['available_mib']>=DOCKER_ADMISSION and not vm['swap_kib'] else 0
            state(dict(status='waiting',session=session,windows_mib=host,docker=vm,required_windows_mib=HOST_ADMISSION,required_docker_mib=DOCKER_ADMISSION))
            if stable==3:break
            if stop.exists():raise RuntimeError('Start cancelled')
            time.sleep(5)
        if stable!=3:raise RuntimeError('Web memory admission requires 3072 MiB Windows and 2112 MiB Docker')
        monitor.start()
        while monitor.latest is None:monitor.check();time.sleep(.1)
        for service,name in targets.items():
            monitor.check();disk_guard()
            subprocess.run(['docker','start',name],check=True);started.add(service);monitor.expected.add(service)
            if service=='mongodb-lite':
                deadline=time.monotonic()+90
                while time.monotonic()<deadline:
                    monitor.check()
                    health=subprocess.check_output(['docker','inspect','--format','{{.State.Health.Status}}',name],text=True).strip()
                    if health=='healthy':break
                    time.sleep(1)
                else:raise RuntimeError('Mongo healthcheck failed')
        python=RUNTIME/'venv/Scripts/python.exe'
        commands={'api':[str(python),'-m','uvicorn','services.api.app:app','--host','127.0.0.1','--port','18000','--workers','1','--limit-concurrency','16','--no-access-log'],
                  'dashboard':[str(python),str(ROOT/'scripts/serve-dashboard.py')]}
        for service,command in commands.items():
            remaining=sum(HOST_CAPS[k] for k in commands if k not in children)+1024+512
            if host_available_mib()<remaining:raise RuntimeError('Progressive native web reserve unavailable')
            log=(directory/(service+'.log')).open('w',encoding='utf-8');logs.append(log)
            children[service]=subprocess.Popen(command,cwd=ROOT,stdout=log,stderr=log,creationflags=subprocess.CREATE_NO_WINDOW)
        deadline=time.monotonic()+40
        while time.monotonic()<deadline:
            monitor.check()
            if any(p.poll() is not None for p in children.values()):raise RuntimeError('Web process exited during startup')
            try:
                if request('/health')['status']=='ok':break
            except Exception:time.sleep(.5)
        else:raise RuntimeError('API healthcheck did not pass')
        state(dict(status='running',session=session,pids={k:p.pid for k,p in children.items()},containers=targets,
                   dashboard='http://localhost:15173',swagger='http://localhost:18000/docs',host_admission_mib=HOST_ADMISSION,docker_admission_mib=DOCKER_ADMISSION))
        with (directory/'host-process-memory.jsonl').open('w',encoding='utf-8') as trace:
            while not stop.exists():
                monitor.check();disk_guard();sample={}
                for service,p in children.items():
                    if p.poll() is not None:raise RuntimeError(service+' stopped unexpectedly')
                    m=tree_memory(p.pid);sample[service]=m
                    ratio=max(m['peak_working_mib'],m['peak_private_mib'])/HOST_CAPS[service]
                    if ratio>=.85:raise RuntimeError(service+': memory qualification >=85%')
                    if ratio>=.80:print(service+': memory warning >=80%',flush=True)
                trace.write(json.dumps(dict(time=time.time(),windows_mib=host_available_mib(),processes=sample))+'\n');trace.flush();time.sleep(1)
    except Exception as exc:error=str(exc);print('WEB: '+error,flush=True)
    finally:
        for p in children.values():
            if p.poll() is None:p.terminate()
        for p in children.values():
            try:p.wait(timeout=15)
            except subprocess.TimeoutExpired:p.kill();p.wait()
        for service,name in reversed(list(targets.items())):
            if service not in started:continue
            monitor.expected.discard(service);monitor.stopping.add(service)
            subprocess.run(['docker','stop','--timeout','60',name],check=False)
        summary=monitor.stop()
        for log in logs:log.close()
        value=dict(status='failed' if error or summary.get('reason') else 'stopped',session=session,error=error,memory=summary)
        state(value);atomic_json(directory/'result.json',value);lock.close()


def main():
    p=argparse.ArgumentParser();p.add_argument('action',choices=['start','stop','status','serve']);p.add_argument('--session');a=p.parse_args()
    RUNTIME.mkdir(parents=True,exist_ok=True)
    if a.action=='serve':return serve(a.session)
    previous=json.loads((RUNTIME/'state.json').read_text()) if (RUNTIME/'state.json').exists() else {}
    if a.action=='status':print(json.dumps(previous,indent=2));return
    if a.action=='stop':
        if previous.get('session'):(RUNTIME/('stop-'+previous['session'])).write_text('Authorized targeted stop\n')
        deadline=time.monotonic()+100
        while time.monotonic()<deadline:
            current=json.loads((RUNTIME/'state.json').read_text()) if (RUNTIME/'state.json').exists() else {}
            if current.get('status') in ('stopped','failed') or not current:print(json.dumps(current));return
            time.sleep(1)
        raise RuntimeError('Stop not confirmed; inspect owned lifecycle log')
    if previous.get('status') in ('running','waiting'):raise RuntimeError('Existing web session: use status or stop first')
    session='web-'+uuid.uuid4().hex
    log=(RUNTIME/(session+'.log')).open('w',encoding='utf-8')
    child=subprocess.Popen([sys.executable,str(Path(__file__).resolve()),'serve','--session',session],cwd=ROOT,stdout=log,stderr=log,creationflags=subprocess.CREATE_NO_WINDOW)
    deadline=time.monotonic()+250
    while time.monotonic()<deadline:
        current=json.loads((RUNTIME/'state.json').read_text()) if (RUNTIME/'state.json').exists() else {}
        if current.get('session')==session and current.get('status') in ('running','failed'):
            print(json.dumps(current,indent=2))
            if current['status']=='failed':raise SystemExit(1)
            return
        if child.poll() is not None:raise RuntimeError('Web launcher exited; inspect '+log.name)
        time.sleep(1)
    raise RuntimeError('Web startup timed out; use stop before retry')


if __name__=='__main__':main()
