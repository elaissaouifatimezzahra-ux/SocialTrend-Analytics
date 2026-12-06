"""Mongo reader queries and explicit public projections; no raw-post endpoint."""
from datetime import datetime,timezone
from functools import lru_cache
from pathlib import Path
from pymongo import MongoClient

ROOT=Path(__file__).resolve().parents[2]
MINIMUM_GROUP=5
FIELDS={
    'hashtag_stats':('hashtag','count'),
    'trends':('hashtag','status','observed_seconds','baseline','current','ratio'),
    'hourly_metrics':('period','count'),'daily_metrics':('period','count'),
    'sentiment_stats':('nlp_status','sentiment','count','mean_confidence','model','model_version'),
    'topic_stats':('topic_id','count','terms','weights','method','k','seed','vocabulary_size','minimum_document_frequency','maximum_document_frequency','max_iter','silhouette','quality_status'),
    'alerts':('hashtag','type','count','period','ratio','minimum','baseline'),
}
METRICS=('created_at','distinct_hashtags','duplicates','empty_text','processing_version','schema_version','total_events','total_publications','unique_publications','unknown_languages')


@lru_cache
def client():
    password=(ROOT/'infrastructure/runtime/mongodb/secrets/mongodb_reader_password').read_text().strip()
    return MongoClient('127.0.0.1',27018,username='socialtrend_reader',password=password,authSource='admin',
                       directConnection=True,retryWrites=False,maxPoolSize=2,minPoolSize=0,
                       serverSelectionTimeoutMS=3000,connectTimeoutMS=3000,socketTimeoutMS=5000,appname='socialtrend-reader-api')


def database():return client().socialtrend_db


def unexpired(run=None):
    q={'expires_at':{'$gt':datetime.now(timezone.utc)}}
    if run:q['run_id']=run
    return q


def runs(db):
    projection={'_id':0,'run_id':1,'created_at':1,'unique_publications':1}
    return [{k:r[k] for k in ('run_id','created_at','unique_publications') if k in r}
            for r in db.pipeline_metrics.find(unexpired(),projection).sort([('created_at',-1),('run_id',1)]).limit(100)]


def metrics(db,run):
    raw=db.pipeline_metrics.find_one(unexpired(run),{'_id':0,**{k:1 for k in METRICS+('top_languages','posts_per_minute','activity')}})
    if not raw:return None
    public={k:raw[k] for k in METRICS if k in raw}
    public['top_languages']=[{k:r[k] for k in ('language','count')} for r in raw.get('top_languages',[]) if r.get('count',0)>=MINIMUM_GROUP]
    public['posts_per_minute']=[{k:r[k] for k in ('period','count')} for r in raw.get('posts_per_minute',[]) if r.get('count',0)>=MINIMUM_GROUP]
    activity=raw.get('activity',{})
    public['activity']={k:activity[k] for k in ('status','observed_seconds') if k in activity}
    return public


def rows(db,collection,run):
    fields=FIELDS[collection]
    data=list(db[collection].find(unexpired(run),{'_id':0,**{k:1 for k in fields}}).limit(5001))
    if len(data)>5000:raise ValueError('Aggregate query bound exceeded')
    # Second explicit projection protects even against a malformed document/driver.
    data=[{k:r[k] for k in fields if k in r} for r in data]
    if collection=='trends':
        allowed={r['hashtag'] for r in rows(db,'hashtag_stats',run)}
        return [r for r in data if r.get('hashtag') in allowed]
    return [r for r in data if r.get('count',0)>=MINIMUM_GROUP]
