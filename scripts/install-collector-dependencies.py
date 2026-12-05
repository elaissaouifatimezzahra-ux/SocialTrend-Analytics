"""Install only the two authorized pure-Python wheels, exact hashes, <=100 MiB total."""
import hashlib
import json
from pathlib import Path, PurePosixPath
import sys
import urllib.request
import zipfile

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'infrastructure/integration'))
from install_dependencies import disk_guard

PINS={
 'websocket-client':('1.9.2','e1a673830a9c7bfa47b1cd3d5e4178f4c9651d80a4eab02c9c23a1c3ec6250ce'),
 'kafka-python':('3.0.13','a415f1d0bf3c890aef37de6d6f7aa5f1f2d41aad320e8f8ce97b284c6a287b9d')}


def main():
    runtime=ROOT/'infrastructure/runtime/business'; runtime.mkdir(exist_ok=True)
    report=runtime/'dependencies.json'
    if report.exists():
        old=json.loads(report.read_text())
        for a in old['artifacts']:
            p=runtime/'wheels'/a['filename']
            if hashlib.sha256(p.read_bytes()).hexdigest()!=a['sha256']: raise RuntimeError('Local artifact mismatch')
        print('Dependencies already verified; no reinstallation'); return
    disk_guard(3.9)
    wheels=runtime/'wheels'; wheels.mkdir(exist_ok=True)
    vendor=runtime/'vendor'
    if vendor.exists(): raise RuntimeError('Partial installation requires inspection')
    qualified=[]; expanded=0
    for package,(version,pin) in PINS.items():
        with urllib.request.urlopen(f'https://pypi.org/pypi/{package}/{version}/json',timeout=20) as response:
            meta=json.load(response)
        if meta.get('vulnerabilities'): raise RuntimeError('Known PyPI advisory requires qualification')
        artifacts=[a for a in meta['urls'] if a['filename'].endswith('py3-none-any.whl')]
        if len(artifacts)!=1 or artifacts[0]['digests']['sha256']!=pin: raise RuntimeError('Official pin mismatch')
        a=artifacts[0]
        with urllib.request.urlopen(a['url'],timeout=20) as response: content=response.read(2*1024**2)
        if len(content)!=a['size'] or hashlib.sha256(content).hexdigest()!=pin: raise RuntimeError('Checksum mismatch')
        archive=wheels/a['filename']; archive.write_bytes(content)
        with zipfile.ZipFile(archive) as z:
            for e in z.infolist():
                p=PurePosixPath(e.filename)
                if p.is_absolute() or '..' in p.parts or ':' in e.filename or '\\' in e.filename:
                    raise RuntimeError('Unsafe wheel member')
                expanded+=e.file_size
        qualified.append(dict(package=package,version=version,filename=a['filename'],sha256=pin,
                              size_bytes=len(content),pypi_advisories=meta.get('vulnerabilities')))
    if expanded+sum(p.stat().st_size for p in wheels.iterdir())>100*1024**2: raise RuntimeError('100 MiB envelope')
    vendor.mkdir()
    for a in qualified:
        with zipfile.ZipFile(wheels/a['filename']) as z: z.extractall(vendor)
    disk_guard(3.9)
    actual=sum(p.stat().st_size for p in runtime.rglob('*') if p.is_file())
    result=dict(artifacts=qualified,archive_and_install_bytes=actual,limit_bytes=100*1024**2,
                scope='Local wheels only; no extras, image build, host pip or compiled dependencies')
    report.write_text(json.dumps(result,indent=2)+'\n')
    print(json.dumps(result,indent=2))


if __name__=='__main__': main()
