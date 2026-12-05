"""Install only the authorized, SHA-256 pinned Linux wheels into an ignored directory."""
import hashlib
import json
from pathlib import Path, PurePosixPath
import shutil
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[2]
RUNTIME = ROOT / 'infrastructure/runtime/integration'
LIMIT = 32 * 1024**2


def disk_guard(mongodb_safety_gib=2.9,spark_safety_gib=2.9):
    if mongodb_safety_gib not in (2.9,3.9,4.9) or spark_safety_gib not in (2.9,3.9):
        raise ValueError('Unsupported explicitly bounded disk policy')
    free = shutil.disk_usage(ROOT).free
    for component in ('spark', 'mongodb'):
        baseline = json.loads((ROOT / 'infrastructure/runtime' / component / 'baseline.json')
                              .read_text(encoding='utf-8-sig'))
        safety=mongodb_safety_gib if component=='mongodb' else spark_safety_gib
        if free < 12 * 1024**3 or baseline['DiskFreeBytes'] - free > safety * 1024**3:
            raise RuntimeError(f'Historical disk guard refuses operation: {component}')
    return free


def main():
    manifest = json.loads((Path(__file__).parent / 'dependencies.proposed.json').read_text())
    target = RUNTIME / 'vendor'
    report = RUNTIME / 'dependencies-installed.json'
    if target.exists() or report.exists():
        raise RuntimeError('Installation already exists; verify it, never overwrite automatically')
    before = disk_guard()
    artifacts = RUNTIME / 'wheels'
    artifacts.mkdir(parents=True, exist_ok=True)
    verified = []
    expanded = 0
    for item in manifest['artifacts']:
        archive = artifacts / item['filename']
        if not archive.exists():
            with urllib.request.urlopen(item['url'], timeout=30) as response:
                content = response.read(item['size_bytes'] + 1)
            if len(content) != item['size_bytes'] or hashlib.sha256(content).hexdigest() != item['sha256']:
                raise RuntimeError('Downloaded wheel checksum or size mismatch')
            archive.write_bytes(content)
        if archive.stat().st_size != item['size_bytes'] or hashlib.sha256(archive.read_bytes()).hexdigest() != item['sha256']:
            raise RuntimeError('Existing wheel checksum or size mismatch')
        with zipfile.ZipFile(archive) as wheel:
            for entry in wheel.infolist():
                name = PurePosixPath(entry.filename)
                if (name.is_absolute() or '..' in name.parts or ':' in entry.filename
                        or '\\' in entry.filename or (entry.external_attr >> 16) & 0o170000 == 0o120000):
                    raise RuntimeError('Unsafe wheel member')
                expanded += entry.file_size
        verified.append({'package': item['package'], 'version': item['version'], 'sha256': item['sha256']})
        disk_guard()
    if expanded + sum(p.stat().st_size for p in artifacts.iterdir()) > LIMIT - 1024**2:
        raise RuntimeError('Wheel expansion exceeds authorized envelope')
    target.mkdir()
    for item in manifest['artifacts']:
        with zipfile.ZipFile(artifacts / item['filename']) as wheel:
            for entry in wheel.infolist():
                destination = target.joinpath(*PurePosixPath(entry.filename).parts)
                if destination.exists() and not entry.is_dir():
                    raise RuntimeError('Conflicting wheel entries; no overwrite')
                if entry.is_dir():
                    destination.mkdir(parents=True, exist_ok=True)
                else:
                    destination.parent.mkdir(parents=True, exist_ok=True)
                    destination.write_bytes(wheel.read(entry))
    total = sum(p.stat().st_size for p in artifacts.rglob('*') if p.is_file())
    total += sum(p.stat().st_size for p in target.rglob('*') if p.is_file())
    if total > LIMIT:
        raise RuntimeError('Authorized dependency envelope exceeded')
    after = disk_guard()
    if before - after > LIMIT:
        raise RuntimeError('Global free-space decrease exceeds 32 MiB; inspect, do not reset baselines')
    result = {'artifacts': verified, 'wheel_and_vendor_bytes': total, 'limit_bytes': LIMIT,
              'free_before_bytes': before, 'free_after_bytes': after,
              'method': 'Verified Linux wheels extracted; no host import, global pip or image rebuild'}
    report.write_text(json.dumps(result, indent=2) + '\n', encoding='utf-8')
    print(json.dumps(result, indent=2))


if __name__ == '__main__':
    main()
