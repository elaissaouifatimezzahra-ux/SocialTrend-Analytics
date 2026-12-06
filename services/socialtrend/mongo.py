"""Bounded deterministic publishing through the already-qualified PyMongo driver."""
import hashlib
import json
from datetime import datetime, timedelta, timezone

COLLECTIONS=('trends','hashtag_stats','hourly_metrics','daily_metrics','alerts','pipeline_metrics')


def document(run_id, collection, row, expires_at,allowed=COLLECTIONS):
    if collection not in allowed: raise ValueError('Unapproved business collection')
    payload=dict(row)
    key=json.dumps([run_id,collection,payload],sort_keys=True,separators=(',',':'),ensure_ascii=False)
    return dict(payload,_id=hashlib.sha256(key.encode()).hexdigest(),run_id=run_id,
                schema_version='1.0',expires_at=expires_at)


def publish(client, run_id, results, created_at,allowed=COLLECTIONS):
    from pymongo import UpdateOne
    total=0; proofs={}
    expires=datetime.fromisoformat(created_at.replace('Z','+00:00'))+timedelta(days=7)
    for name, rows in results.items():
        if name not in allowed or len(rows)>5000: raise ValueError('Publication bound')
        docs=[document(run_id,name,row,expires,allowed) for row in rows]
        col=client.socialtrend_db[name]
        for start in range(0,len(docs),100):
            col.bulk_write([UpdateOne({'_id':d['_id']},{'$setOnInsert':d},upsert=True)
                            for d in docs[start:start+100]],ordered=True)
        observed=list(col.find({'run_id':run_id}).limit(5001))
        if len(observed)!=len(docs): raise RuntimeError('MongoDB count mismatch')
        # Datetime precision is stable at milliseconds in BSON, and timezone is normalized.
        for d in observed: d.pop('expires_at',None)
        expected=[{k:v for k,v in d.items() if k!='expires_at'} for d in docs]
        if sorted(observed,key=lambda d:d['_id'])!=sorted(expected,key=lambda d:d['_id']):
            raise RuntimeError('MongoDB result mismatch')
        proofs[name]=len(docs); total+=len(docs)
    return dict(documents=total,collections=proofs)
