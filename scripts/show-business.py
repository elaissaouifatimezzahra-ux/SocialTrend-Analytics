"""Display private aggregate proofs; never prints collected texts, IDs or credentials."""
import argparse
import json
from pathlib import Path
import re

ROOT=Path(__file__).resolve().parents[1]


def main():
    parser=argparse.ArgumentParser();parser.add_argument('--run-id',required=True);a=parser.parse_args()
    if not re.fullmatch('[A-Za-z0-9-]{1,40}',a.run_id): raise ValueError('Invalid run ID')
    directory=ROOT/'data/business'/a.run_id
    groups={}
    for path in sorted((ROOT/'infrastructure/runtime/integration/business').glob('*/business-result.json'),key=lambda p:p.stat().st_mtime):
        result=json.loads(path.read_text())
        if result.get('run_id')==a.run_id: groups[result['group']]=result['status']
    for name in ('collector','kafka-persistence','reference','stream','resume','batch','publish','retention'):
        path=directory/(name+'.json')
        if not path.exists(): print(name+': NON EXECUTE / preuve absente');continue
        proof=json.loads(path.read_text())
        allowed=('status','run_id','counts','confirmed','persisted','real_collection','duration_seconds',
                 'accepted_per_second','calculation_engine','reference_only','unique_events','unique_posts',
                 'distinct_hashtags','top10','metrics','activity','documents','collections','idempotence',
                 'gold_mongo_coherent','checkpoint_unchanged','new_batches','expired_paths','checked_markers')
        view={k:proof[k] for k in allowed if k in proof}
        group={'collector':'collect','kafka-persistence':'collect','resume':'stream'}.get(name,name)
        if name=='retention' and proof.get('executed_in')=='resume':group='stream'
        view['execution_group_status']=groups.get(group,'NON EXECUTE')
        if view['execution_group_status']!='PASS':view['status']='NON QUALIFIE'
        # ASCII JSON remains valid on Windows PowerShell consoles using cp1252.
        print(name+': '+json.dumps(view,ensure_ascii=True))
    print('Stored execution proofs; this display does not start a live Spark UI or Compass.')


if __name__=='__main__':main()
