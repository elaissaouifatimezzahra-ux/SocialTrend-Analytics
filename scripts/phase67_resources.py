"""Explicit phase-6/7 resource policy; historical baselines are read, never rewritten."""
import json
from pathlib import Path
import shutil

ROOT=Path(__file__).resolve().parents[1]


def disk_guard():
    free=shutil.disk_usage(ROOT).free
    if free<12*1024**3:raise RuntimeError('12 GiB disk reserve unavailable')
    for name,limit in [('spark',9.9),('mongodb',10.9)]:
        baseline=json.loads((ROOT/f'infrastructure/runtime/{name}/baseline.json').read_text(encoding='utf-8-sig'))
        if baseline['DiskFreeBytes']-free>limit*1024**3:
            raise RuntimeError('Authorized phase 6/7 disk envelope exceeded: '+name)
    return free
