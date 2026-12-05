"""Cross-check real business evidence; never equates a reference fixture with a real run."""
import argparse
import hashlib
import json
from pathlib import Path
import re

ROOT=Path(__file__).resolve().parents[1]


def canonical_hash(results):
    rows=[dict(collection=k,row=r) for k,values in results.items() for r in values]
    return hashlib.sha256(json.dumps(sorted(rows,key=lambda r:json.dumps(r,sort_keys=True)),
                         sort_keys=True,separators=(',',':'),ensure_ascii=False).encode()).hexdigest()


def validate_run(run_id,root=ROOT):
    if not re.fullmatch('[A-Za-z0-9-]{1,40}',run_id):raise ValueError('Invalid run ID')
    directory=root/'data/business'/run_id
    def read(name):return json.loads((directory/(name+'.json')).read_text())
    collector=read('collector');kafka=read('kafka-persistence');stream=read('stream')
    reference=read('reference');batch=read('batch');published=read('publish')
    resume=read('resume');retention=read('retention');manifest=read('run')
    assert collector['real_collection'] is True and collector['error'] is None
    confirmed=collector['counts']['kafka_confirmed']
    assert 0<confirmed<=manifest['maximum']<=1000 and manifest['seconds']<=300
    assert kafka['persisted']==kafka['confirmed']==confirmed==len(collector['receipts'])
    assert len({(r['partition'],r['offset']) for r in collector['receipts']})==confirmed
    assert stream['counts']['bronze']==confirmed
    assert sum(stream['counts'][k] for k in ('creates','updates','deletes'))==confirmed
    assert stream['counts']['silver']==reference['unique_posts']==batch['metrics']['unique_publications']
    assert batch['metrics']['distinct_hashtags']==reference['distinct_hashtags']
    assert batch['top10']==reference['top10'] and batch['independent_reference_coherent'] is True
    assert published['idempotence'] is True and published['gold_mongo_coherent'] is True
    assert canonical_hash(batch['results'])==batch['results_hash']==published['results_hash']
    assert published['collections']=={k:len(rows) for k,rows in batch['results'].items()}
    assert published['documents']==sum(published['collections'].values())
    assert resume['checkpoint_unchanged'] is True and resume['new_batches']==0
    assert resume['query_id']==stream['query_id'] and resume['checkpoint_files']==stream['checkpoint_files']
    assert retention['status']=='PASS' and retention['technical_paths_untouched'] is True
    attempts=[]
    for p in (root/'infrastructure/runtime/integration/business').glob('*/business-result.json'):
        result=json.loads(p.read_text())
        if result['run_id']==run_id:attempts.append((p.stat().st_mtime,result))
    groups={}
    for _,result in sorted(attempts):groups[result['group']]=result
    for group in ('collect','batch','publish','stream'):
        result=groups[group]
        assert result['status']=='PASS',(group,'Latest attempt not qualified')
        assert result['memory']['reason'] is None
        assert min(result['memory']['minimum_windows_mib'],result['memory']['minimum_docker_mib'])>1152
    return dict(status='PASS',run_id=run_id,real_events=confirmed,creates=stream['counts']['creates'],
                updates=stream['counts']['updates'],deletes=stream['counts']['deletes'],
                bronze=stream['counts']['bronze'],silver=stream['counts']['silver'],
                distinct_hashtags=batch['metrics']['distinct_hashtags'],mongo_documents=published['documents'],
                gold_mongo_hash=published['results_hash'],checkpoint_resume='PASS',
                retention_checked=retention['checked_markers'],expired_paths=retention['expired_paths'],
                preserved_failed_attempts=sum(r['status']=='FAIL' for _,r in attempts),
                simultaneous_four_technologies='NOT_EXECUTED',
                guarantee='Bounded real run by groups; no distributed exactly-once transaction claimed')


if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--run-id',required=True);a=p.parse_args()
    result=validate_run(a.run_id)
    (ROOT/'data/business'/a.run_id/'validation.json').write_text(json.dumps(result,indent=2)+'\n')
    print(json.dumps(result,indent=2))
