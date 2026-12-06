"""Spark-only export, multilingual topic discovery, enrichment and aggregate publication."""
import argparse
from collections import Counter
from datetime import datetime,timezone
import hashlib
import json
from pathlib import Path
from .collector import atomic_json
from .spark_job import digest

REVISION='f2f1202b1bdeb07342385c3f807f9c07cd8f5cf8'


def discover_topics(spark,base):
    from pyspark.sql import functions as F
    jvm=spark.sparkContext._jvm
    # MLlib's Java API avoids the absent optional NumPy Python dependency.
    # All fitting and vector operations still execute in Spark MLlib.
    from pyspark.sql import DataFrame
    ml=jvm.org.apache.spark.ml
    def transform(stage,frame):return DataFrame(stage.transform(frame._jdf),spark)
    def strings(values):
        result=spark.sparkContext._gateway.new_array(jvm.java.lang.String,len(values))
        for i,value in enumerate(values):result[i]=value
        return result
    tokens=transform(ml.feature.RegexTokenizer().setInputCol('text').setOutputCol('tokens').setPattern(r'[^\p{L}]+').setMinTokenLength(3),base)
    stop=set(['mention','link','email','number','identifier','http','https','user'])
    for lang in ('english','french','german','spanish','portuguese','italian','dutch','russian','turkish'):
        stop.update(ml.feature.StopWordsRemover.loadDefaultStopWords(lang))
    tokens=transform(ml.feature.StopWordsRemover().setInputCol('tokens').setOutputCol('terms').setStopWords(strings(sorted(stop))),tokens)
    cv=ml.feature.CountVectorizer().setInputCol('terms').setOutputCol('counts').setVocabSize(1000).setMinDF(5.0).setMaxDF(0.95).fit(tokens._jdf)
    vocabulary=list(cv.vocabulary())
    if len(vocabulary)<5:raise RuntimeError('Insufficient shared vocabulary for topic discovery')
    vectors=transform(cv,tokens)
    idf=ml.feature.IDF().setInputCol('counts').setOutputCol('tfidf').fit(vectors._jdf)
    vectors=transform(idf,vectors)
    vectors=transform(ml.feature.Normalizer().setInputCol('tfidf').setOutputCol('features'),vectors)
    # maxDF < 1 ensures retained terms have positive IDF. A document with
    # at least one retained term therefore has a nonzero feature vector.
    valid=vectors.where(F.size(F.array_intersect('terms',F.array(*[F.lit(t) for t in vocabulary])))>0).cache()
    modeled=valid.count()
    if modeled<25:raise RuntimeError('Insufficient topic observations')
    model=ml.clustering.KMeans().setK(5).setSeed(42).setMaxIter(10).setDistanceMeasure('cosine').setFeaturesCol('features').setPredictionCol('topic_id').fit(valid._jdf)
    predictions=transform(model,valid).select('post_id','topic_id','features').cache()
    counts={int(r.topic_id):int(r['count']) for r in predictions.groupBy('topic_id').count().collect()}
    silhouette=float(ml.evaluation.ClusteringEvaluator().setFeaturesCol('features').setPredictionCol('topic_id').setDistanceMeasure('cosine').evaluate(predictions._jdf)) if len(counts)>1 else None
    shared=(predictions.select('post_id','topic_id').join(tokens.select('post_id','terms'),'post_id')
            .select('topic_id',F.explode(F.array_distinct('terms')).alias('term')).groupBy('topic_id','term').count().where('count >= 5').limit(5001).collect())
    if len(shared)>5000:raise RuntimeError('Topic term publication bound')
    allowed_terms={i:{r.term for r in shared if int(r.topic_id)==i} for i in range(5)}
    topic_rows=[]
    for i,center in enumerate(model.clusterCenters()):
        if counts.get(i,0)<5:continue
        top=sorted([(j,v) for j,v in enumerate(center.toArray()) if vocabulary[j] in allowed_terms[i]],key=lambda x:(-x[1],vocabulary[x[0]]))[:10]
        topic_rows.append(dict(topic_id=i,count=counts[i],terms=[vocabulary[j] for j,v in top if v>0],
            weights=[round(float(v),6) for j,v in top if v>0],method='tfidf-kmeans-cosine',k=5,seed=42,
            vocabulary_size=len(vocabulary),minimum_document_frequency=5,maximum_document_frequency=0.95,max_iter=10,
            silhouette=round(silhouette,6) if silhouette is not None else None,
            quality_status='exploratory_multilingual_not_semantic_categories'))
    assignments=[r.asDict() for r in predictions.select('post_id','topic_id').collect()]
    predictions.unpersist();valid.unpersist()
    return topic_rows,assignments,modeled


def execute(mode,run_id):
    from pyspark.sql import SparkSession,functions as F,types as T
    spark=(SparkSession.builder.appName('SocialTrend NLP '+mode).config('spark.hadoop.fs.permissions.umask-mode','077').getOrCreate())
    spark.sparkContext.setLogLevel('ERROR')
    directory=Path('/runtime')/run_id
    root='hdfs://namenode:9000/socialtrend'
    jvm=spark.sparkContext._jvm;fs=None if mode=='topics' else jvm.org.apache.hadoop.fs.FileSystem.get(spark.sparkContext._jsc.hadoopConfiguration())
    P=jvm.org.apache.hadoop.fs.Path
    def save(frame,path):
        if fs.exists(P(path)):
            old=spark.read.parquet(path)
            if digest([r.asDict(recursive=True) for r in old.limit(1001).collect()])!=digest([r.asDict(recursive=True) for r in frame.limit(1001).collect()]):
                raise RuntimeError('Existing immutable NLP output differs')
        else:frame.coalesce(1).write.mode('errorifexists').parquet(path)
        restored=spark.read.parquet(path)
        if restored.count()!=frame.count():raise RuntimeError('NLP Parquet count mismatch')
        if digest([r.asDict(recursive=True) for r in restored.limit(1001).collect()])!=digest([r.asDict(recursive=True) for r in frame.limit(1001).collect()]):
            raise RuntimeError('NLP Parquet content mismatch')
    try:
        if mode=='export':
            frame=spark.read.parquet(root+'/silver/cleaned_posts/run_id='+run_id)
            rows=[r.asDict() for r in frame.select('post_id','event_id','text','language','published_at').orderBy('post_id').limit(1001).collect()]
            expected=json.loads((directory/'stream.json').read_text())['counts']['silver']
            if not 1<=expected<=1000 or len(rows)!=expected or len({r['post_id'] for r in rows})!=expected:raise RuntimeError('Silver snapshot mismatch')
            content=''.join(json.dumps(r,sort_keys=True,ensure_ascii=False)+'\n' for r in rows).encode('utf-8')
            if len(content)>8*1024**2:raise RuntimeError('Transfer envelope exceeded')
            path=directory/'nlp-input.jsonl'
            if path.exists() and path.read_bytes()!=content:raise RuntimeError('Existing NLP input differs')
            path.write_bytes(content);path.chmod(0o600)
            proof=dict(status='PASS',mode=mode,run_id=run_id,rows=len(rows),empty=sum(not r['text'].strip() for r in rows),
                       sha256=hashlib.sha256(content).hexdigest(),bytes=len(content),fields=list(rows[0]))
            atomic_json(directory/'nlp-input-manifest.json',proof)
        elif mode=='topics':
            manifest=json.loads((directory/'nlp-input-manifest.json').read_text())
            content=(directory/'nlp-input.jsonl').read_bytes()
            if hashlib.sha256(content).hexdigest()!=manifest['sha256']:raise RuntimeError('Topic transfer hash mismatch')
            base=spark.read.json((directory/'nlp-input.jsonl').as_uri())
            if base.count()!=manifest['rows']:raise RuntimeError('Topic transfer count mismatch')
            topic_rows,assignments,modeled=discover_topics(spark,base)
            proof=dict(status='PASS',mode=mode,run_id=run_id,input_sha256=manifest['sha256'],
                       topics=topic_rows,assignments=assignments,modeled_topics=modeled)
        elif mode=='enrich':
            inference=json.loads((directory/'inference-state.json').read_text())
            if not 1<=len(inference['results'])<=1000 or inference['revision']!=REVISION:raise RuntimeError('Incomplete sentiment inference')
            posts=spark.read.parquet(root+'/silver/cleaned_posts/run_id='+run_id)
            sentiment_schema='post_id string,nlp_status string,sentiment string,sentiment_score double,model string,model_version string,inferred_at string,language_status string'
            sentiment=spark.createDataFrame([tuple(dict(v,post_id=k).get(f) for f in ('post_id','nlp_status','sentiment','sentiment_score','model','model_version','inferred_at','language_status')) for k,v in inference['results'].items()],sentiment_schema)
            base=posts.join(sentiment,'post_id','inner')
            expected=len(inference['results'])
            if base.count()!=expected or base.select('post_id').distinct().count()!=expected:raise RuntimeError('Enrichment join mismatch')
            topic_proof=json.loads((directory/'nlp-topics.json').read_text())
            manifest=json.loads((directory/'nlp-input-manifest.json').read_text())
            if topic_proof['input_sha256']!=manifest['sha256']:raise RuntimeError('Topic input mismatch')
            topic_rows=topic_proof['topics'];modeled=topic_proof['modeled_topics']
            assigned=spark.createDataFrame([(r['post_id'],r['topic_id']) for r in topic_proof['assignments']],'post_id string,topic_id int')
            enriched=(base.join(assigned,'post_id','left').withColumn('topic_status',F.when(F.col('topic_id').isNull(),'insufficient_vocabulary').otherwise('assigned'))
                      .withColumn('nlp_schema_version',F.lit('1.0')).withColumn('topic_method',F.lit('tfidf-kmeans-cosine-v1')))
            target=root+'/silver/enriched_posts/run_id='+run_id
            save(enriched,target)
            sentiment_rows=[r.asDict() for r in base.groupBy('nlp_status','sentiment').agg(F.count('*').alias('count'),F.avg('sentiment_score').alias('mean_confidence')).collect()]
            # Public aggregates have minimum group size 5; skipped/failed remain visible as statuses.
            public_sentiments=[dict(r,model_version=REVISION,model='cardiffnlp/twitter-xlm-roberta-base-sentiment') for r in sentiment_rows if r['count']>=5]
            results={'sentiment_stats':public_sentiments,'topic_stats':topic_rows}
            paths={}
            for name,rows in results.items():
                zone='sentiments' if name=='sentiment_stats' else 'topics'
                path=root+'/gold/'+zone+'/run_id='+run_id
                data=spark.read.json(spark.sparkContext.parallelize([json.dumps(r) for r in rows],1)).withColumn('run_id',F.lit(run_id))
                save(data,path);paths[name]=path
            proof=dict(status='PASS',mode=mode,run_id=run_id,enriched=expected,results=results,paths=paths,
                       sentiment_counts=sentiment_rows,modeled_topics=modeled,unmodeled_topics=expected-modeled,
                       topics=topic_rows,minimum_public_group=5,parquet_readback_verified=True,
                       hash=digest([dict(collection=k,row=r) for k,rows in results.items() for r in rows]))
        elif mode=='verify':
            old=json.loads((directory/'nlp-enrich.json').read_text())
            enriched=spark.read.parquet(root+'/silver/enriched_posts/run_id='+run_id)
            if enriched.count()!=old['enriched'] or enriched.select('post_id').distinct().count()!=old['enriched']:raise RuntimeError('Persisted enrichment count mismatch')
            results={k:[r.asDict(recursive=True) for r in spark.read.parquet(path).drop('run_id').limit(1001).collect()] for k,path in old['paths'].items()}
            actual=digest([dict(collection=k,row=r) for k,rows in results.items() for r in rows])
            if actual!=old['hash']:raise RuntimeError('Persisted Gold differs')
            permissions={path:fs.getFileStatus(P(path)).getPermission().toString() for path in list(old['paths'].values())+[root+'/silver/enriched_posts/run_id='+run_id]}
            if any(p not in ('rwx------','rwxr-x---') for p in permissions.values()):raise RuntimeError('Unexpected NLP directory permission')
            proof=dict(status='PASS',mode=mode,run_id=run_id,enriched=old['enriched'],hash=actual,permissions=permissions,persistence_after_restart=True)
        elif mode=='publish':
            from verify_dependencies import connect
            from .mongo import publish
            old=json.loads((directory/'nlp-enrich.json').read_text())
            results={k:[r.asDict(recursive=True) for r in spark.read.parquet(path).drop('run_id').limit(1001).collect()] for k,path in old['paths'].items()}
            if digest([dict(collection=k,row=r) for k,rows in results.items() for r in rows])!=old['hash']:raise RuntimeError('NLP Gold hash mismatch')
            created=json.loads((directory/'run.json').read_text())['created_at']
            with connect('writer') as writer:
                first=publish(writer,run_id,results,created,allowed=('sentiment_stats','topic_stats'))
                second=publish(writer,run_id,results,created,allowed=('sentiment_stats','topic_stats'))
            if first!=second:raise RuntimeError('NLP publication is not idempotent')
            with connect('reader') as reader:
                for name,count in first['collections'].items():
                    if reader.socialtrend_db[name].count_documents({'run_id':run_id})!=count:raise RuntimeError('Reader mismatch')
            proof=dict(status='PASS',mode=mode,run_id=run_id,**second,hash=old['hash'],idempotence=True)
        else:raise ValueError('Unsupported NLP operation')
    finally:spark.stop()
    atomic_json(directory/('nlp-'+mode+'.json'),proof)
    print('SOCIALTREND_NLP '+json.dumps({k:v for k,v in proof.items() if k not in ('topics','results','fields','assignments')},ensure_ascii=True),flush=True)


if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--mode',choices=['export','topics','enrich','verify','publish'],required=True);p.add_argument('--run-id',required=True)
    a=p.parse_args();execute(a.mode,a.run_id)
