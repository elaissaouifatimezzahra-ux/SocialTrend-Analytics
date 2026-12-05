"""Cross-check immutable evidence from the real grouped acceptance executions."""
import argparse
import json
import hashlib

import run_integration as normal
from technical_pipeline import events,canonical,EXPECTED
from view_results import successful


def last_offsets(files):
    key=max((k for k in files if k.startswith('offsets/')),key=lambda x:int(x.split('/')[1]))
    return json.loads(files[key].splitlines()[-1])


def validate(producer,a,initial,resume,mongo):
    run_id=producer['run_id']
    assert producer['status']=='acknowledged' and producer['produced']==6
    start=producer['starting_offsets'][normal.TOPIC]
    assert sum(producer['end_offsets'][p]-start[p] for p in start)==6
    assert a['received']==6 and a['before']==a['after']
    assert sorted(a['before'],key=lambda x:x['event_id'])==sorted(events(run_id),key=lambda x:x['event_id'])
    batch=initial['batches'][0]
    assert len(initial['batches'])==1
    assert (batch['received'],batch['unique'],batch['duplicates_removed'])==(6,5,1)
    assert initial['status']==resume['status']==mongo['status']=='PASS'
    assert initial['run_id']==resume['run_id']==mongo['run_id']==run_id
    assert initial['query_id']==resume['query_id'] and initial['query_stopped'] and resume['query_stopped']
    assert last_offsets(initial['checkpoint_files'])==last_offsets(resume['checkpoint_files'])=={normal.TOPIC:producer['end_offsets']}
    assert canonical(batch['values'])==canonical(mongo['values'])
    assert len(mongo['values'])==3 and {v['hashtag']:v['count'] for v in mongo['values']}==EXPECTED
    assert all(v['run_id']==run_id for v in mongo['values'])
    assert batch['sha256']==mongo['sha256']
    assert hashlib.sha256(canonical(mongo['values']).encode()).hexdigest()==mongo['sha256']
    assert [(f['name'],f['type']) for f in mongo['schema']['fields']]==[
        ('run_id','string'),('hashtag','string'),('count','long')]
    assert mongo['mongo_documents_after_replayed_upserts']==3 and mongo['checkpoint_preserved']
    assert mongo['mongodb_previous_values']==[3,5,7,11]
    return dict(status='PASS',scope='Local functional validation by service groups',run_id=run_id,
                received=6,unique=5,duplicates_removed=1,values=mongo['values'],
                offsets=producer['end_offsets'],query_id=initial['query_id'],
                checkpoint=initial['checkpoint'],parquet=batch['parquet'],sha256=mongo['sha256'],
                mongo_documents=3,idempotence_verified=True,simultaneous_four_technologies='NOT_EXECUTED',
                guarantee='No atomic exactly-once transaction across HDFS and MongoDB claimed')


def main(run_id):
    selected={group:successful(run_id,group) for group in ('mongo','a','b','c')}
    for group,(path,report) in selected.items():
        assert report['memory']['reason'] is None
        config=json.loads((path.parent/'effective-compose.json').read_text())['services']
        for service,peak in report['memory']['peaks_bytes'].items():
            assert peak < .85*int(config[service]['mem_limit'])
        assert min(report['memory']['minimum_windows_mib'],report['memory']['minimum_docker_mib'])>1152
    producer=json.loads(normal.metadata(run_id).read_text())
    a=json.loads((selected['a'][0].parent/'kafka-persistence.json').read_text())
    initial=json.loads((selected['b'][0].parent/'initial-proof.json').read_text())
    resume=json.loads((selected['b'][0].parent/'resume-proof.json').read_text())
    mongo=json.loads((selected['c'][0].parent/'mongo-proof.json').read_text())
    result=validate(producer,a,initial,resume,mongo)
    result['evidence']={g:str(path.parent.relative_to(normal.RUNTIME)) for g,(path,_) in selected.items()}
    destination=normal.RUNTIME/'groups'/(run_id+'-functional-validation.json')
    if destination.exists():
        assert json.loads(destination.read_text())==result,'Existing evidence conflicts; no overwrite'
    else:
        destination.write_text(json.dumps(result,indent=2)+'\n')
    print(json.dumps(result,indent=2))


if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--run-id',required=True)
    main(p.parse_args().run_id)
