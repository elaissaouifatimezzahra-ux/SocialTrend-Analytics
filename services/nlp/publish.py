"""Publish verified Gold aggregate receipts in a separate qualified Mongo group."""
import argparse
import json
from pathlib import Path
from verify_dependencies import connect
from technical_pipeline import validate_run_id
from socialtrend.collector import atomic_json
from socialtrend.mongo import publish
from socialtrend.spark_job import digest


def execute(run_id):
    validate_run_id(run_id);directory=Path('/runtime')/run_id
    proof=json.loads((directory/'nlp-enrich.json').read_text());results=proof['results']
    if proof['status']!='PASS' or not proof.get('parquet_readback_verified'):raise RuntimeError('Verified Gold readback required')
    actual=digest([dict(collection=k,row=r) for k,rows in results.items() for r in rows])
    if actual!=proof['hash']:raise RuntimeError('Gold receipt integrity mismatch')
    created=json.loads((directory/'run.json').read_text())['created_at']
    with connect('writer') as writer:
        first=publish(writer,run_id,results,created,allowed=('sentiment_stats','topic_stats'))
        second=publish(writer,run_id,results,created,allowed=('sentiment_stats','topic_stats'))
    if first!=second:raise RuntimeError('NLP publication not idempotent')
    with connect('reader') as reader:
        observed={name:reader.socialtrend_db[name].count_documents({'run_id':run_id}) for name in first['collections']}
        all_counts={name:reader.socialtrend_db[name].count_documents({'run_id':run_id}) for name in ('trends','hashtag_stats','hourly_metrics','daily_metrics','alerts','pipeline_metrics','sentiment_stats','topic_stats')}
    if observed!=first['collections']:raise RuntimeError('Reader count mismatch')
    result=dict(status='PASS',mode='publish',run_id=run_id,**second,hash=actual,idempotence=True,
                publication_mode='sequential_verified_gold_receipt',all_collections=all_counts)
    atomic_json(directory/'nlp-publish.json',result);print('SOCIALTREND_NLP '+json.dumps(result),flush=True)


if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--run-id',required=True);execute(p.parse_args().run_id)
