"""Optional, guarded read-only business demo; reuse the existing qualified relay/viewer."""
import argparse
import json
from pathlib import Path
import re
import sys

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'infrastructure/integration'))
import install_dependencies
from view_results import Viewer


def main():
    p=argparse.ArgumentParser();p.add_argument('--run-id',required=True)
    p.add_argument('--seconds',type=int,choices=range(1,181),default=180)
    p.add_argument('--launch-compass',action='store_true')
    p.add_argument('--spark-disk-budget-gib',type=int,choices=[3,4],default=3)
    p.add_argument('--mongodb-disk-budget-gib',type=int,choices=[4,5],default=4)
    a=p.parse_args()
    if not re.fullmatch('[A-Za-z0-9-]{1,40}',a.run_id):raise ValueError('Invalid run ID')
    path=ROOT/'data/business'/a.run_id/'publish.json'
    if not path.exists() or json.loads(path.read_text()).get('status')!='PASS':
        raise RuntimeError('Business publication not yet qualified; no service started')
    original=install_dependencies.disk_guard
    install_dependencies.disk_guard=lambda mongodb_safety_gib=2.9:original(
        4.9 if a.mongodb_disk_budget_gib==5 else 3.9,3.9 if a.spark_disk_budget_gib==4 else 2.9)
    print('Select socialtrend_db, a business collection, filter '+json.dumps({'run_id':a.run_id}))
    # The viewer checks the preserved technical health proof and reuses exactly its
    # 1024 MiB MongoDB container/volume, reader credentials and localhost-only relay.
    # It does not claim a graphical business-data observation.
    expected=json.loads(path.read_text())['collections']
    viewer=Viewer('groups-20261205-b','mongo',a.seconds,4,a.launch_compass)
    def validate_business():
        code="load('/opt/socialtrend-mongodb/connection.js'); const d=connectRole('reader').getDB('socialtrend_db'); const names="+json.dumps(list(expected))+"; const q="+json.dumps({'run_id':a.run_id})+"; const counts={}; for(const name of names) counts[name]=d.getCollection(name).countDocuments(q); print(JSON.stringify(counts));"
        observed=json.loads(viewer.command(['docker','exec',viewer.names['mongodb-lite'],'mongosh','--quiet','--nodb','--eval',code]))
        if observed!=expected:raise RuntimeError('Business read-only counts differ from publication')
        return dict(run_id=a.run_id,collections=observed,documents=sum(observed.values()),gui_observed=False)
    viewer.read_only_callback=validate_business
    if not viewer.run():raise SystemExit(1)


if __name__=='__main__':main()
