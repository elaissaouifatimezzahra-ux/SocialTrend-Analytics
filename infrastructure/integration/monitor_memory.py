"""Memory admission and continuous monitoring for the explicitly authorized lite trial."""
import ctypes
import json
from pathlib import Path
import re
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor

MIB = 1024**2
CAPS = {'namenode-lite': 384, 'datanode-lite': 256, 'kafka-lite': 512,
        'mongodb-lite': 640, 'spark-integration-lite': 1024}
MARGIN = 1024
STOP_FREE = 1152
ADMISSION = sum(CAPS.values()) + MARGIN


def admission_reason(host_mib, docker_mib, compass=False, caps=None):
    if compass:
        return 'Compass must be absent during the lite trial'
    required=sum((caps or CAPS).values())+MARGIN
    if min(host_mib, docker_mib) < required:
        return f'Cold admission requires {required} MiB available in Windows AND Docker'
    return None


def violation(host_mib, docker_mib, metrics, swap_growth=0, caps=None):
    caps=caps or CAPS
    if min(host_mib, docker_mib) <= STOP_FREE:
        return 'Preventive host/VM stop threshold 1152 MiB reached'
    if swap_growth > 0:
        return 'VM swap usage increased'
    for service, metric in metrics.items():
        ratio = metric['peak'] / (caps[service] * MIB)
        if ratio >= .90:
            return f'{service}: preventive 90% memory threshold'
        if any(metric['events'].get(key, 0) for key in ('max', 'oom', 'oom_kill')):
            return f'{service}: memory limit/OOM event'
        if ratio >= .85:
            return f'{service}: qualification rejected, peak >=85%'
    return None


def output(args):
    return subprocess.check_output(args, text=True, encoding='utf-8', timeout=12).strip()


def host_available_mib():
    class Status(ctypes.Structure):
        _fields_ = [('length', ctypes.c_ulong), ('load', ctypes.c_ulong)] + [
            (key, ctypes.c_ulonglong) for key in
            ('totalPhys', 'availPhys', 'totalPage', 'availPage', 'totalVirtual', 'availVirtual', 'availExtended')]
    status = Status()
    status.length = ctypes.sizeof(status)
    if not ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(status)):
        raise RuntimeError('Windows memory measurement unavailable')
    return status.availPhys / MIB


def docker_memory():
    text = output(['wsl.exe', '-d', 'docker-desktop', '--exec', 'cat', '/proc/meminfo', '/proc/pressure/memory'])
    values = {key: int(value) for key, value in re.findall(r'^(\w+):\s+(\d+)', text, re.M)}
    pressure = {key: float(value) for key, value in re.findall(r'^(some|full) avg10=([\d.]+)', text, re.M)}
    if set(pressure) != {'some', 'full'}:
        raise RuntimeError('VM memory pressure unavailable')
    return dict(available_mib=values['MemAvailable']/1024,
                swap_kib=values['SwapTotal']-values['SwapFree'], pressure=pressure)


def container_memory(name):
    files = ['memory.current', 'memory.peak', 'memory.events', 'memory.pressure', 'memory.swap.current','cpu.stat','memory.stat','pids.current']
    try:
        lines = output(['docker', 'exec', name, 'cat', *['/sys/fs/cgroup/'+x for x in files]]).splitlines()
    except subprocess.CalledProcessError:
        state = json.loads(output(['docker', 'inspect', '--format', '{{json .State}}', name]))
        if not state['Running'] and state['ExitCode'] in (0,143) and not state['OOMKilled']:
            return None
        raise
    events = {}
    i = 2
    while i < len(lines) and not lines[i].startswith('some '):
        key, value = lines[i].split()
        events[key] = int(value)
        i += 1
    pressure = {key: float(value) for key, value in re.findall(r'^(some|full) avg10=([\d.]+)', '\n'.join(lines), re.M)}
    if set(pressure) != {'some', 'full'}:
        raise RuntimeError('Container memory pressure unavailable')
    return dict(current=int(lines[0]), peak=int(lines[1]), events=events,pids_current=int(lines[-1]),
                pressure=pressure, swap_bytes=int(lines[i+2]),
                breakdown={line.split()[0]:int(line.split()[1]) for line in lines[i+3:]
                           if line.split()[0] in ('anon','file','shmem','kernel','inactive_file')},
                cpu_usage_usec=int(next(line.split()[1] for line in lines[i+3:] if line.startswith('usage_usec '))))


def diagnostics(name,service):
    result={}
    if service!='mongodb-lite':
        top=output(['docker','top',name,'-eo','pid,args'])
        result['heap_flags']=re.findall(r'-Xm[xs]\S+|-XX:MaxDirectMemorySize=\S+',top)
        logs=subprocess.check_output(['docker','logs','--tail','40',name],text=True,encoding='utf-8',stderr=subprocess.STDOUT,timeout=12)
        result['heap_gc_lines']=[line for line in logs.splitlines() if re.search(r'Pause |OutOfMemory|Direct buffer memory|Metaspace',line)]
    if service=='spark-integration-lite':
        try:
            result['processes']=json.loads(output(['docker','exec',name,'/usr/local/bin/python3.11','-B','/opt/integration/process_memory.py']))
        except subprocess.CalledProcessError:
            state=json.loads(output(['docker','inspect','--format','{{json .State}}',name]))
            if state['Running']:
                raise
    return result


def safe_diagnostics(name,service):
    try:
        return diagnostics(name,service)
    except subprocess.CalledProcessError:
        state=json.loads(output(['docker','inspect','--format','{{json .State}}',name]))
        if not state['Running'] and state['ExitCode'] in (0,143) and not state['OOMKilled']:
            return {'stopped_gracefully':True}
        raise


class Monitor:
    def __init__(self, directory, caps=None):
        self.directory = Path(directory)
        self.caps=dict(caps or CAPS)
        self.expected = set()
        self.stopping=set()
        self.peaks = {}
        self.failed = threading.Event()
        self.finished = threading.Event()
        self.reason = None
        self.latest = None
        self.samples = []
        self.thread = None
        self.epoch = time.monotonic()
        self.pressure_since = {}
        self.warned = set()
        self.cpu_previous={}
        self.diagnostic_previous={}

    def fail(self, reason):
        if not self.failed.is_set():
            self.reason = reason
            print('LITE STOP: ' + reason, flush=True)
            self.failed.set()

    def check(self):
        if self.failed.is_set():
            raise RuntimeError(self.reason)

    def sample(self):
        with ThreadPoolExecutor(max_workers=7) as pool:
            vm_future = pool.submit(docker_memory)
            host = host_available_mib()
            ids = output(['docker', 'ps', '-q', '--filter', 'label=com.docker.compose.project=socialtrend-a']).splitlines()
            inspect = json.loads(output(['docker', 'inspect', *ids])) if ids else []
            pending = {}
            diagnostic_pending={}
            for item in inspect:
                service = item['Config']['Labels'].get('com.docker.compose.service')
                if service not in self.caps:
                    self.fail('Unexpected active SocialTrend service: '+str(service))
                    continue
                if item['State'].get('Health',{}).get('Status')=='unhealthy' and service not in self.stopping:
                    self.fail(service+': unhealthy during trial')
                pending[service] = pool.submit(container_memory, item['Id'])
                if time.monotonic()-self.diagnostic_previous.get(service,0)>=5:
                    diagnostic_pending[service]=pool.submit(safe_diagnostics,item['Id'],service)
                    self.diagnostic_previous[service]=time.monotonic()
            for service in self.expected-set(pending):
                self.fail(service+': unexpectedly stopped')
            metrics = {service: future.result() for service, future in pending.items()}
            metrics = {s: m for s, m in metrics.items() if m is not None}
            for service,metric in metrics.items():
                self.peaks[service]=max(self.peaks.get(service,0),metric['peak'])
            diagnostic_values={s:f.result() for s,f in diagnostic_pending.items()}
            vm = vm_future.result()
        for service, metric in metrics.items():
            now=time.monotonic()
            previous=self.cpu_previous.get(service)
            metric['cpu_percent']=(100*(metric['cpu_usage_usec']-previous[1])/1e6/(now-previous[0])) if previous and metric['cpu_usage_usec']>=previous[1] else None
            self.cpu_previous[service]=(now,metric['cpu_usage_usec'])
            metric['diagnostics']=diagnostic_values.get(service)
            self.peaks[service] = max(self.peaks.get(service, 0), metric['peak'])
            if metric['swap_bytes']:
                self.fail(service+': container swap observed')
            if metric['peak'] >= .80 * self.caps[service] * MIB and service not in self.warned:
                print('LITE WARNING: '+service+' peak >=80%', flush=True)
                self.warned.add(service)
        if min(host, vm['available_mib']) < 1280 and 'host' not in self.warned:
            print('LITE WARNING: host/VM available below 1280 MiB', flush=True)
            self.warned.add('host')
        reason = violation(host, vm['available_mib'], metrics, vm['swap_kib'], self.caps)
        if reason:
            self.fail(reason)
        for name, pressure in [('vm', vm['pressure'])] + [(s, m['pressure']) for s, m in metrics.items()]:
            high = pressure['full'] >= 1 or pressure['some'] >= 5
            if high:
                self.pressure_since.setdefault(name, time.monotonic())
                if time.monotonic()-self.pressure_since[name] >= 10:
                    self.fail(name+': sustained memory pressure')
            else:
                self.pressure_since.pop(name, None)
        result = dict(elapsed_seconds=time.monotonic()-self.epoch, windows_available_mib=host,
                      docker=vm, containers=metrics, failure=self.reason)
        self.latest = result
        self.samples.append(result)
        return result

    def loop(self):
        with (self.directory/'memory.jsonl').open('a', encoding='utf-8') as log:
            while not self.finished.is_set():
                started = time.monotonic()
                try:
                    sample = self.sample()
                    log.write(json.dumps(sample)+'\n')
                    log.flush()
                except Exception as error:
                    # A just-exited Spark process is expected; sampling all remaining live cgroups
                    # continues. Any unavailable required measurement otherwise rejects the trial.
                    self.fail('Monitoring unavailable: '+type(error).__name__)
                self.finished.wait(max(0, 1-(time.monotonic()-started)))

    def start(self):
        self.thread = threading.Thread(target=self.loop, daemon=True)
        self.thread.start()

    def stop(self):
        self.finished.set()
        if self.thread:
            self.thread.join(timeout=20)
        result = dict(reason=self.reason, peaks_bytes=self.peaks,
                      minimum_windows_mib=min((x['windows_available_mib'] for x in self.samples), default=None),
                      minimum_docker_mib=min((x['docker']['available_mib'] for x in self.samples), default=None))
        (self.directory/'memory-summary.json').write_text(json.dumps(result, indent=2)+'\n')
        return result
