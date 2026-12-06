"""Install the authorized local web toolchain, verifying official hashes and budget."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import urllib.request
import venv
import zipfile

ROOT=Path(__file__).resolve().parents[1]
RUNTIME=ROOT/'infrastructure/runtime/web'
sys.path.insert(0,str(ROOT/'scripts'))
from phase67_resources import disk_guard
NODE='24.22.3'


def budget():
    disk_guard()
    paths=[RUNTIME,ROOT/'frontend/node_modules',ROOT/'frontend/dist']
    size=sum(p.stat().st_size for d in paths if d.exists() for p in d.rglob('*') if p.is_file())
    if size>1024**3:raise RuntimeError('Authorized web dependency envelope of 1 GiB exceeded')
    return size


def get(url):
    with urllib.request.urlopen(url,timeout=60) as response:return response.read()


def main():
    RUNTIME.mkdir(parents=True,exist_ok=True);budget()
    wheels=RUNTIME/'wheels';wheels.mkdir(exist_ok=True)
    lock=ROOT/'services/api/requirements.lock'
    subprocess.run([sys.executable,'-m','pip','download','--disable-pip-version-check','--no-cache-dir','--only-binary=:all:',
                    '-d',str(wheels),*(['--require-hashes'] if lock.exists() else []),
                    '-r',str(lock if lock.exists() else ROOT/'services/api/requirements.txt')],check=True)
    locks=[];qualification=[]
    for path in sorted(wheels.glob('*.whl')):
        name,version=path.name.split('-')[:2]
        meta=json.loads(get(f'https://pypi.org/pypi/{name}/{version}/json'))
        digest=hashlib.sha256(path.read_bytes()).hexdigest()
        if not any(f['filename']==path.name and f['digests']['sha256']==digest and not f['yanked'] for f in meta['urls']):
            raise RuntimeError('Unqualified PyPI artifact: '+path.name)
        if meta.get('vulnerabilities'):raise RuntimeError('PyPI reports security advisory: '+name)
        locks.append(f'{name}=={version} --hash=sha256:{digest}')
        qualification.append(dict(name=name,version=version,sha256=digest,advisories=[]))
    (ROOT/'services/api/requirements.lock').write_text('\n'.join(locks)+'\n',encoding='utf-8')
    target=RUNTIME/'venv'
    if not target.exists():venv.create(target,with_pip=True)
    python=target/'Scripts/python.exe'
    subprocess.run([str(python),'-m','pip','install','--disable-pip-version-check','--no-cache-dir','--no-index',
                    '--find-links',str(wheels),'--require-hashes','-r',str(ROOT/'services/api/requirements.lock')],check=True)
    subprocess.run([str(python),'-m','pip','check'],check=True);budget()
    node_dir=RUNTIME/f'node-v{NODE}-win-x64';archive=RUNTIME/f'node-v{NODE}-win-x64.zip'
    listing=get(f'https://nodejs.org/dist/v{NODE}/SHASUMS256.txt').decode()
    expected=next(line.split()[0] for line in listing.splitlines() if line.split()[-1]==archive.name)
    if not archive.exists():
        with urllib.request.urlopen(f'https://nodejs.org/dist/v{NODE}/{archive.name}',timeout=120) as response,archive.open('wb') as out:
            while block:=response.read(1024**2):out.write(block);budget()
    if hashlib.sha256(archive.read_bytes()).hexdigest()!=expected:raise RuntimeError('Node archive hash mismatch')
    if not node_dir.exists():
        with zipfile.ZipFile(archive) as source:
            for member in source.infolist():
                if not (RUNTIME/member.filename).resolve().is_relative_to(RUNTIME.resolve()):raise RuntimeError('Unsafe archive path')
            source.extractall(RUNTIME)
    budget()
    env=dict(os.environ,PATH=str(node_dir)+os.pathsep+os.environ['PATH'],npm_config_cache=str(RUNTIME/'npm-cache'))
    command=[str(node_dir/'node.exe'),str(node_dir/'node_modules/npm/bin/npm-cli.js')]
    subprocess.run(command+['ci' if (ROOT/'frontend/package-lock.json').exists() else 'install','--ignore-scripts','--no-fund','--no-audit'],cwd=ROOT/'frontend',env=env,check=True)
    budget()
    audit=subprocess.run(command+['audit','--json'],cwd=ROOT/'frontend',env=env,capture_output=True,text=True)
    (RUNTIME/'npm-audit.json').write_text(audit.stdout,encoding='utf-8')
    if audit.returncode:raise RuntimeError('npm audit requires qualification; see private audit')
    result=dict(status='PASS',packages=qualification,node=NODE,node_sha256=expected,bytes=budget(),
                note='Official registry advisory checks are not an exhaustive security audit')
    (RUNTIME/'installed.json').write_text(json.dumps(result,indent=2),encoding='utf-8')
    print(json.dumps(dict(status='PASS',web_dependency_bytes=result['bytes'])))


if __name__=='__main__':main()
