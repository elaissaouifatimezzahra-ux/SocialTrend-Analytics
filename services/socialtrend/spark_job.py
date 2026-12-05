"""Bounded business Streaming, Batch and publication jobs, using qualified service groups."""
import argparse
from datetime import datetime, timezone,timedelta
import hashlib
import json
from pathlib import Path
from .contracts import FIELDS, validate, clean_text, tags
from .collector import atomic_json
from .analytics import detect, covered_counts
from .retention import expire

ROOT='hdfs://namenode:9000/socialtrend'


def schema():
    from pyspark.sql import types as T
    return T.StructType([T.StructField(k,T.ArrayType(T.StringType()) if k=='hashtags' else T.StringType(),True)
                         for k in sorted(FIELDS)])


def digest(rows):
    return hashlib.sha256(json.dumps(sorted(rows,key=lambda r:json.dumps(r,sort_keys=True)),
                                    sort_keys=True,separators=(',',':'),ensure_ascii=False).encode()).hexdigest()


def execute(mode, run_id):
    processing_started_at=datetime.now(timezone.utc).isoformat().replace('+00:00','Z')
    from pyspark.sql import SparkSession, functions as F, types as T, Window
    from pyspark import StorageLevel
    session=(SparkSession.builder.appName('SocialTrend business '+mode+' '+run_id)
             .config('spark.hadoop.fs.permissions.umask-mode','077').getOrCreate())
    session.sparkContext.setLogLevel('ERROR')
    jvm=session.sparkContext._jvm
    fs=jvm.org.apache.hadoop.fs.FileSystem.get(session.sparkContext._jsc.hadoopConfiguration())
    HPath=jvm.org.apache.hadoop.fs.Path
    local=Path('/runtime')/run_id; local.mkdir(exist_ok=True)
    metadata=json.loads((local/'run.json').read_text())
    now=metadata['created_at']
    query=None
    retention_proof=None
    immutable_reused=[]
    def exists(p): return fs.exists(HPath(p))
    def read(p):
        stream=fs.open(HPath(p))
        try: return jvm.org.apache.commons.io.IOUtils.toString(stream,'UTF-8')
        finally: stream.close()
    def write(p,text):
        stream=fs.create(HPath(p),False)
        try: stream.write(bytearray(text.encode('utf-8')))
        finally: stream.close()
    def marked(path):
        marker=path+'/_RETENTION.json'
        if not exists(marker):
            relative=path.replace('hdfs://namenode:9000','')
            write(marker,json.dumps(dict(owner='socialtrend-business-v1',path=relative,
                                         zone=relative.split('/')[2],created_at=now)))
    def persist(frame,path):
        if exists(path):
            if not exists(path+'/_SUCCESS'): raise RuntimeError('Partial business output requires inspection')
            previous=session.read.parquet(path)
            def identities(data):
                rows=data.select(F.sha2(F.to_json(F.struct(*[F.col(c) for c in sorted(data.columns)])),256).alias('row_hash')).limit(5001).collect()
                if len(rows)>5000: raise RuntimeError('Immutable output comparison bound')
                return sorted(r.row_hash for r in rows)
            if sorted(frame.schema.names)!=sorted(previous.schema.names) or identities(frame)!=identities(previous):
                raise RuntimeError('Existing immutable business output differs')
            immutable_reused.append(path)
        else: frame.coalesce(1).write.mode('errorifexists').parquet(path)
    def retention_check():
        manifests=[]
        for zone in ('bronze/posts','silver/cleaned_posts','gold/hashtags','gold/trends'):
            for item in fs.listStatus(HPath(ROOT+'/'+zone)):
                name=item.getPath().getName()
                if name.startswith('run_id=') and exists(item.getPath().toString()+'/_RETENTION.json'):
                    marker=json.loads(read(item.getPath().toString()+'/_RETENTION.json'))
                    manifests.append((item.getPath().toUri().getPath(),marker))
        selected=expire(fs,jvm,manifests,apply=True)
        return dict(status='PASS',mode='retention',run_id=run_id,expired_paths=selected,
                    checked_markers=len(manifests),technical_paths_untouched=True)
    bronze=ROOT+'/bronze/posts/run_id='+run_id
    silver=ROOT+'/silver/cleaned_posts/run_id='+run_id
    checkpoint=ROOT+'/checkpoints/business-v1/'+run_id
    try:
        if mode in ('stream','resume'):
            receipt=json.loads((local/'collector.json').read_text())
            if receipt.get('error'): raise RuntimeError('Partial collection requires explicit reconciliation before Streaming')
            if receipt['counts']['kafka_confirmed']>1000: raise RuntimeError('Collection bound')
            def safe_parse(text):
                try:
                    post=json.loads(text); validate(post)
                    post['text']=clean_text(post['text']); post['hashtags']=tags('',post['hashtags'])
                    return json.dumps(post,ensure_ascii=False)
                except (ValueError,TypeError,KeyError): return None
            parse=F.udf(safe_parse,T.StringType())
            source=(session.readStream.format('kafka').option('kafka.bootstrap.servers','kafka:9092')
                    .option('subscribe','socialtrend.raw.posts')
                    .option('startingOffsets',json.dumps(metadata['starting_offsets']))
                    .option('maxOffsetsPerTrigger',1000).option('failOnDataLoss','true').load())
            batches=[]
            def batch_job(batch,batch_id):
                batch.persist(StorageLevel.DISK_ONLY)
                valid=None
                try:
                    raw=batch.select(F.col('value').cast('string').alias('value'),'partition','offset')
                    checked=raw.withColumn('parsed',parse('value'))
                    invalid=checked.filter('parsed is null').select('partition','offset').collect()
                    if invalid:
                        rejected=session.createDataFrame([(run_id,batch_id,int(r.partition),int(r.offset),'invalid_contract') for r in invalid],
                            'run_id string,batch_id long,partition int,offset long,reason string')
                        persist(rejected,ROOT+f'/rejected/business-v1/{run_id}/batch-{batch_id}')
                    valid=(checked.filter('parsed is not null').select(F.from_json('parsed',schema()).alias('p'))
                           .select('p.*').filter(F.col('run_id')==run_id))
                    valid.persist(StorageLevel.DISK_ONLY)
                    count=valid.count()
                    if count:
                        if count>1000: raise RuntimeError('Batch bound exceeded')
                        persist(valid,bronze+f'/batch-{batch_id}')
                        marked(bronze)
                        batches.append({'batch_id':batch_id,'valid':count})
                finally:
                    if valid is not None: valid.unpersist()
                    batch.unpersist()
            query=(source.writeStream.foreachBatch(batch_job).option('checkpointLocation',checkpoint)
                   .trigger(availableNow=True).start())
            if not query.awaitTermination(260): raise RuntimeError('Streaming time bound')
            query.stop()
            snapshots={}
            for folder in ('offsets','commits'):
                for item in fs.listStatus(HPath(checkpoint+'/'+folder)):
                    name=item.getPath().getName()
                    if name.isdigit(): snapshots[folder+'/'+name]=read(item.getPath().toString())
            snapshots['metadata']=read(checkpoint+'/metadata')
            if mode=='stream':
                print('BUSINESS_STEP revalidate_bronze_silver',flush=True)
                raw=session.read.parquet(bronze+'/batch-*')
                unique=raw.dropDuplicates(['event_id'])
                window=Window.partitionBy('post_id').orderBy(F.col('event_time').desc(),
                    (F.col('operation')=='delete').desc(),F.col('event_id').desc())
                cleaned=(unique.withColumn('_rank',F.row_number().over(window)).filter('_rank=1')
                         .filter("operation != 'delete'").drop('_rank'))
                persist(cleaned,silver); marked(silver)
                summary=raw.agg(F.count('*').alias('bronze'),
                    *[F.sum(F.when(F.col('operation')==op,1).otherwise(0)).alias(label)
                      for op,label in [('create','creates'),('update','updates'),('delete','deletes')]]).first().asDict()
                unique_count=unique.count()
                counts=dict(summary,unique_events=unique_count,silver=cleaned.count(),duplicate_events=summary['bronze']-unique_count)
                if counts['bronze']!=receipt['counts']['kafka_confirmed']:
                    raise RuntimeError('Kafka/Bronze count mismatch')
                proof=dict(status='PASS',mode=mode,run_id=run_id,counts=counts,checkpoint=checkpoint,
                           checkpoint_files=snapshots,query_id=str(query.id),batches=batches,
                           schema=cleaned.schema.jsonValue(),bronze=bronze,silver=silver,
                           silver_identity_hash=digest([r.asDict() for r in cleaned.select('post_id','event_id').collect()]))
            else:
                previous=json.loads((local/'stream.json').read_text())
                if batches or snapshots!=previous['checkpoint_files'] or str(query.id)!=previous['query_id']:
                    raise RuntimeError('Unexpected checkpoint replay or new offsets')
                restored=session.read.parquet(silver)
                if restored.count()!=previous['counts']['silver']: raise RuntimeError('Resume count mismatch')
                if digest([r.asDict() for r in restored.select('post_id','event_id').collect()])!=previous['silver_identity_hash']:
                    raise RuntimeError('Resume identity mismatch')
                proof=dict(status='PASS',mode=mode,run_id=run_id,query_id=str(query.id),
                           checkpoint_unchanged=True,new_batches=0,checkpoint_files=snapshots)
                retention_proof=retention_check()
                retention_proof['executed_in']='resume'
                proof['retention']=retention_proof
        elif mode=='batch':
            stream=json.loads((local/'stream.json').read_text())
            posts=session.read.parquet(silver).withColumn('published',F.to_timestamp('published_at'))
            posts.persist(StorageLevel.DISK_ONLY)
            count=posts.count()
            if count>1000 or count!=stream['counts']['silver']: raise RuntimeError('Silver count bound')
            if posts.select('post_id').distinct().count()!=count:
                raise RuntimeError('Silver post IDs are not unique')
            if digest([r.asDict() for r in posts.select('post_id','event_id').limit(1001).collect()])!=stream['silver_identity_hash']:
                raise RuntimeError('Silver identities differ from initial write')
            def records(frame,limit=5000):
                rows=frame.limit(limit+1).collect()
                if len(rows)>limit: raise RuntimeError('Driver result bound exceeded')
                return [r.asDict(recursive=True) for r in rows]
            hashtag=posts.select(F.explode('hashtags').alias('hashtag')).groupBy('hashtag').count()
            hashtag_rows=records(hashtag.orderBy(F.desc('count'),'hashtag'),1000)
            language=records(posts.groupBy('language').count().orderBy(F.desc('count'),'language'),1000)
            def temporal(fmt):
                return records(posts.groupBy(F.date_format('published',fmt).alias('period')).count().orderBy('period'))
            minute=temporal("yyyy-MM-dd'T'HH:mm:00'Z'")
            hourly=temporal("yyyy-MM-dd'T'HH:00:00'Z'")
            daily=temporal("yyyy-MM-dd'T'00:00:00'Z'")
            evolution=records(posts.select(F.date_format('published',"yyyy-MM-dd'T'HH:mm:00'Z'").alias('period'),
                F.explode('hashtags').alias('hashtag')).groupBy('period','hashtag').count().orderBy('period','hashtag'))
            # History is collection coverage, not old client-supplied timestamps.
            duration=json.loads((local/'collector.json').read_text())['duration_seconds']
            config=metadata.get('analysis',dict(baseline_minutes=5,minimum=10,ratio=3.0))
            required_seconds=(config['baseline_minutes']+1)*60
            coverage_end=(datetime.fromisoformat(now.replace('Z','+00:00'))+timedelta(seconds=duration)).isoformat()
            activity=detect(covered_counts(minute,now,coverage_end,config['baseline_minutes']),**config) if duration>=required_seconds else {'status':'insufficient_history','observed_seconds':duration}
            trend_rows=[]
            for h in hashtag_rows:
                related=[r for r in evolution if r['hashtag']==h['hashtag']]
                detection=detect(covered_counts(related,now,coverage_end,config['baseline_minutes']),**config) if duration>=required_seconds else {'status':'insufficient_history','observed_seconds':duration}
                trend_rows.append(dict(hashtag=h['hashtag'],**detection))
            metrics=dict(total_events=stream['counts']['bronze'],total_publications=stream['counts']['creates'],unique_publications=count,
                         distinct_hashtags=len(hashtag_rows),duplicates=stream['counts']['duplicate_events'],
                         unknown_languages=posts.filter("language='und'").count(),empty_text=posts.filter("text='' ").count(),
                         schema_version='1.0',processing_version='business-v1',created_at=now)
            results=dict(hashtag_stats=hashtag_rows,hourly_metrics=hourly,daily_metrics=daily,
                         trends=trend_rows,alerts=([dict(kind='activity_spike',**activity)] if activity['status']=='detected' else []),
                         pipeline_metrics=[dict(metrics,activity=activity,top_languages=language,posts_per_minute=minute)])
            # All Gold datasets contain only implemented aggregates; enriched/NLP zones remain empty.
            gold_paths={}
            for name,rows in results.items():
                if not rows: continue
                zone='hashtags' if name=='hashtag_stats' else 'trends'
                path=ROOT+f'/gold/{zone}/run_id={run_id}/{name}'
                frame=session.read.json(session.sparkContext.parallelize([json.dumps(r) for r in rows],1))
                frame=frame.withColumn('run_id',F.lit(run_id)).withColumn('schema_version',F.lit('1.0')).withColumn('processed_at',F.lit(now))
                persist(frame,path)
                back=records(session.read.parquet(path))
                if len(back)!=len(rows): raise RuntimeError('Gold integrity count')
                gold_paths[name]=path
                marked(ROOT+f'/gold/{zone}/run_id={run_id}')
            evo_path=ROOT+f'/gold/hashtags/run_id={run_id}/hashtag_evolution'
            if evolution:
                evo=session.read.json(session.sparkContext.parallelize([json.dumps(r) for r in evolution],1))
                persist(evo,evo_path); gold_paths['hashtag_evolution']=evo_path
            proof=dict(status='PASS',mode=mode,run_id=run_id,results=results,metrics=metrics,
                       top10=hashtag_rows[:10],top_languages=language,activity=activity,configuration=config,
                       gold_paths=gold_paths,streaming_resume_validated=(local/'resume.json').exists(),
                       results_hash=digest([dict(collection=k,row=r) for k,rows in results.items() for r in rows]))
            reference_path=local/'reference.json'
            if reference_path.exists():
                reference=json.loads(reference_path.read_text())
                if (reference['unique_posts']!=count or reference['distinct_hashtags']!=len(hashtag_rows)
                        or reference['top10']!=hashtag_rows[:10]):
                    raise RuntimeError('Spark aggregates differ from independent Kafka reference')
                proof['independent_reference_coherent']=True
            posts.unpersist()
        elif mode=='publish':
            from .mongo import publish
            from verify_dependencies import connect
            previous=json.loads((local/'batch.json').read_text())
            # MongoDB is populated from actual Parquet Gold, not the host report.
            results={}
            for name,path in previous['gold_paths'].items():
                if name=='hashtag_evolution': continue
                frame=session.read.parquet(path).drop('run_id','schema_version','processed_at')
                # pipeline_metrics carries its own schema_version: restore after storage metadata removal.
                rows=[r.asDict(recursive=True) for r in frame.limit(5001).collect()]
                if len(rows)>5000: raise RuntimeError('Publication driver bound')
                if name=='pipeline_metrics':
                    for r in rows: r['schema_version']='1.0'
                results[name]=rows
            for name in previous['results']:
                results.setdefault(name,[])
            if digest([dict(collection=k,row=r) for k,rows in results.items() for r in rows])!=previous['results_hash']:
                raise RuntimeError('Gold report coherence mismatch')
            with connect('writer') as client:
                first=publish(client,run_id,results,now)
                second=publish(client,run_id,results,now)
            if first!=second: raise RuntimeError('Idempotence mismatch')
            with connect('reader') as reader:
                for name,n in first['collections'].items():
                    if reader.socialtrend_db[name].count_documents({'run_id':run_id})!=n:
                        raise RuntimeError('Reader verification failed')
            proof=dict(status='PASS',mode=mode,run_id=run_id,**second,idempotence=True,
                       gold_mongo_coherent=True,results_hash=previous['results_hash'])
        elif mode=='retention':
            # Explicit user request authorizes expiry of marked business data only.
            proof=retention_check()
        else: raise ValueError('Unknown mode')
    finally:
        if query is not None and query.isActive: query.stop()
        session.stop()
    # Publish a proof only after the session has stopped, never before cleanup.
    proof.update(processing_started_at=processing_started_at,
                 processing_completed_at=datetime.now(timezone.utc).isoformat().replace('+00:00','Z'),
                 immutable_existing_paths_verified=immutable_reused)
    if retention_proof is not None:atomic_json(local/'retention.json',retention_proof)
    atomic_json(local/(mode+'.json'),proof)
    print('SOCIALTREND_BUSINESS '+json.dumps(proof,ensure_ascii=False),flush=True)


if __name__=='__main__':
    p=argparse.ArgumentParser(); p.add_argument('--run-id',required=True)
    p.add_argument('--mode',choices=['stream','resume','batch','publish','retention'],required=True)
    a=p.parse_args(); execute(a.mode,a.run_id)
