"""Reuse business launchers with the explicit phase-6/7 disk exception only."""
import argparse
from pathlib import Path
import sys
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'scripts'))
from business import BusinessTrial
import install_dependencies,run_groups,run_lite
from phase67_resources import disk_guard
from technical_pipeline import validate_run_id


if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--group',required=True,choices=['collect','stream','batch','publish'])
    p.add_argument('--run-id',required=True);p.add_argument('--maximum',type=int,default=1000);p.add_argument('--seconds',type=int,default=300)
    a=p.parse_args();validate_run_id(a.run_id)
    if not 1<=a.maximum<=1000 or not 1<=a.seconds<=300:raise ValueError('Collection envelope exceeded')
    install_dependencies.disk_guard=lambda *args,**kwargs:disk_guard()
    run_groups.disk_guard=disk_guard;run_lite.disk_guard=disk_guard
    job=BusinessTrial(a.run_id,a.group,a.maximum,a.seconds)
    job.spark_disk_budget_gib=10;job.mongodb_disk_budget_gib=11
    if not job.run():raise SystemExit(1)
