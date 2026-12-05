"""Bounded six-event integration acceptance job, not a business pipeline."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import sys

TOPIC = 'socialtrend.test.integration25'
EXPECTED = {'AI': 2, 'Morocco': 2, 'Football': 1}
TEXTS = [
    ('001', 'Artificial intelligence is amazing #AI'),
    ('002', 'Morocco invests in technology #Morocco'),
    ('003', 'I love football #Football'),
    ('004', 'AI is transforming healthcare #AI'),
    ('005', 'Discover Morocco #Morocco'),
    ('001', 'Artificial intelligence is amazing #AI'),
]


def validate_run_id(value):
    if not re.fullmatch(r'[A-Za-z0-9-]{1,40}', value):
        raise ValueError('Invalid technical run ID')
    return value


def events(run_id):
    validate_run_id(run_id)
    return [dict(run_id=run_id, event_id=key, text=text) for key, text in TEXTS]


def canonical(values):
    return json.dumps(sorted(values, key=lambda row: row['hashtag']), sort_keys=True, separators=(',', ':'))


def save_mongo(run_id, values):
    from verify_dependencies import connect
    assert len(values) == 3
    expected = [dict(row, _id=f'integration25:{run_id}:{row["hashtag"]}',
                     test_id=f'integration25:{run_id}:{row["hashtag"]}') for row in values]
    with connect('writer') as client:
        collection = client.socialtrend_technical.spark_records
        for doc in expected:
            previous = collection.find_one({'_id': doc['_id']})
            if previous is not None and previous != doc:
                raise RuntimeError('Existing MongoDB result conflicts; no overwrite')
            collection.update_one({'_id': doc['_id'], 'test_id': doc['test_id']},
                                  {'$setOnInsert': doc}, upsert=True)
    with connect('reader') as client:
        observed = list(client.socialtrend_technical.spark_records.find({'run_id': run_id}))
    assert sorted(observed, key=lambda x: x['_id']) == sorted(expected, key=lambda x: x['_id'])
    return len(observed)


def execute(args):
    if args.mode=='mongo':
        return mongo_from_parquet(args)
    from pyspark.sql import SparkSession, functions as F, types as T
    validate_run_id(args.run_id)
    spark = (SparkSession.builder.appName(f'SocialTrend integration25 {args.run_id}')
             .config('spark.hadoop.fs.permissions.umask-mode', '077').getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    jvm = spark.sparkContext._jvm
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(spark.sparkContext._jsc.hadoopConfiguration())
    path = jvm.org.apache.hadoop.fs.Path
    base = f'hdfs://namenode:9000/socialtrend/checkpoints/technical-integration-2-5/{args.run_id}'
    checkpoint = base + '/checkpoint'
    proofs = Path('/work/results/integration25')
    proofs.mkdir(parents=True, exist_ok=True)
    initial_proof = proofs / f'{args.run_id}-initial.json'
    destination = proofs / f'{args.run_id}-{args.mode}.json'
    if destination.exists():
        raise RuntimeError('Existing execution proof must not be overwritten')

    def read_text(name):
        stream = fs.open(path(name))
        try:
            return jvm.org.apache.commons.io.IOUtils.toString(stream, 'UTF-8')
        finally:
            stream.close()

    def checkpoint_snapshot():
        snapshot = {}
        for directory in ('offsets', 'commits'):
            statuses = fs.listStatus(path(checkpoint + '/' + directory))
            for status in statuses:
                name = status.getPath().getName()
                if name.isdigit():
                    snapshot[directory + '/' + name] = read_text(status.getPath().toString())
        snapshot['metadata'] = read_text(checkpoint + '/metadata')
        return snapshot

    def parquet_values(location):
        restored = spark.read.parquet(location)
        assert restored.schema.simpleString() == 'struct<run_id:string,hashtag:string,count:bigint>'
        rows = [row.asDict() for row in restored.collect()]
        assert len(rows) == 3 and all(row['run_id'] == args.run_id for row in rows)
        assert {row['hashtag']: row['count'] for row in rows} == EXPECTED
        return rows

    batch_proofs = []
    query = None
    parent = '/socialtrend/checkpoints'
    permission_before = str(fs.getFileStatus(path(parent)).getPermission())
    assert permission_before == 'rwx------'
    try:
        if args.mode == 'initial':
            if fs.exists(path(checkpoint)) or initial_proof.exists():
                raise RuntimeError('Initial run requires a new checkpoint and run ID')
        else:
            previous = json.loads(initial_proof.read_text())
            assert fs.exists(path(checkpoint + '/metadata'))

        schema = T.StructType([T.StructField(name, T.StringType(), False)
                               for name in ('run_id', 'event_id', 'text')])
        source = (spark.readStream.format('kafka').option('kafka.bootstrap.servers', 'kafka:9092')
                  .option('subscribe', TOPIC).option('startingOffsets', args.starting_offsets)
                  .option('failOnDataLoss', 'true').option('maxOffsetsPerTrigger', 20).load())

        def write_batch(batch, batch_id):
            batch.persist()
            decoded = batch.select(F.from_json(F.col('value').cast('string'), schema).alias('event'))
            assert decoded.filter('event IS NULL').count() == 0, 'Malformed technical JSON'
            matching = decoded.select('event.*').filter(F.col('run_id') == args.run_id).cache()
            try:
                count = matching.count()
                if not count:
                    return
                assert args.mode == 'initial', 'Unexpected source data on no-new-data resume'
                assert not batch_proofs and count == 6, 'Scenario requires one bounded six-event batch'
                # Check the exact technical schema/content before deduplication.
                assert sorted((r.event_id, r.text) for r in matching.collect()) == sorted(TEXTS)
                unique = matching.dropDuplicates(['event_id'])
                assert unique.count() == 5
                aggregates = (unique.withColumn('hashtag', F.regexp_extract('text', r'#([A-Za-z]+)', 1))
                              .groupBy('run_id', 'hashtag').count().select('run_id', 'hashtag', 'count'))
                location = base + f'/results/batch-{batch_id}/hashtags'
                if fs.exists(path(location)):
                    if not fs.exists(path(location + '/_SUCCESS')):
                        raise RuntimeError('Partial Parquet output requires inspection; no deletion')
                else:
                    aggregates.write.mode('errorifexists').parquet(location)
                values = parquet_values(location)
                mongo_count=None
                if args.sink!='hdfs-only':
                    assert save_mongo(args.run_id, values) == 3
                    mongo_count=save_mongo(args.run_id, values)
                    assert mongo_count==3
                assert canonical(parquet_values(location))==canonical(values)
                batch_proofs.append({'batch_id': int(batch_id), 'received': count, 'unique': 5,
                                     'duplicates_removed': 1, 'parquet': location, 'values': values,
                                     'sha256': hashlib.sha256(canonical(values).encode()).hexdigest(),
                                     'mongo_documents_after_replayed_upserts': mongo_count})
            finally:
                matching.unpersist()
                batch.unpersist()

        query = (source.writeStream.foreachBatch(write_batch).option('checkpointLocation', checkpoint)
                 .trigger(availableNow=True).start())
        if not query.awaitTermination(240):
            raise RuntimeError('Bounded integration query timed out')
        query.stop()
        assert not query.isActive
        snapshot = checkpoint_snapshot()
        if args.mode == 'initial':
            assert len(batch_proofs) == 1
        else:
            assert str(query.id) == previous['query_id']
            assert not batch_proofs
            assert all(snapshot.get(key) == value for key, value in previous['checkpoint_files'].items())
            def last_offset(files):
                key = max((k for k in files if k.startswith('offsets/')), key=lambda k: int(k.split('/')[1]))
                return files[key].splitlines()[-1]
            assert last_offset(snapshot) == last_offset(previous['checkpoint_files'])
            batch_proofs = previous['batches']
            values = parquet_values(batch_proofs[0]['parquet'])
            if args.sink!='hdfs-only': assert save_mongo(args.run_id, values) == 3
        assert str(fs.getFileStatus(path(parent)).getPermission()) == permission_before
        import pymongo
        import dns
        memory_bean=jvm.java.lang.management.ManagementFactory.getMemoryMXBean()
        runtime=dict(spark=spark.version,python=sys.version.split()[0],pymongo=pymongo.version,
                     dnspython=dns.__version__,master=spark.sparkContext.master,
                     java=jvm.java.lang.System.getProperty('java.runtime.version'),
                     heap_max_bytes=memory_bean.getHeapMemoryUsage().getMax(),
                     heap_used_bytes=memory_bean.getHeapMemoryUsage().getUsed(),
                     nonheap_used_bytes=memory_bean.getNonHeapMemoryUsage().getUsed())
        original=read_text('hdfs://namenode:9000/socialtrend/checkpoints/technical-hdfs-check-v1.txt')
        original_hash=hashlib.sha256(original.encode('utf-8')).hexdigest()
        assert original_hash=='55066bc948dedefdba0d3debb5be824a3f1241420c73c680dd8446b0b35bdbc7'
        from verify_dependencies import connect
        previous_values=None
        if args.sink!='hdfs-only':
            with connect('reader') as client:
                previous_records=list(client.socialtrend_technical.records.find({'run_id':'mongo-20261205-b'}, {'_id':0,'value':1}))
            assert sorted(row['value'] for row in previous_records)==[3,5,7,11]
            previous_values=[3,5,7,11]
        result = dict(status='PASS', run_id=args.run_id, mode=args.mode, query_id=str(query.id),runtime=runtime,
                      sink=args.sink,non_regression=dict(hdfs_original_sha256=original_hash,mongodb_previous_values=previous_values),
                      query_stopped=True, checkpoint=checkpoint, checkpoint_files=snapshot,
                      progress=query.recentProgress, batches=batch_proofs,
                      guarantee='Bounded scenario only; no atomic transaction across HDFS and MongoDB')
        destination.write_text(json.dumps(result, indent=2) + '\n')
        print('SOCIALTREND_INTEGRATION ' + json.dumps(result), flush=True)
    finally:
        if query is not None and query.isActive:
            query.stop()
        spark.stop()


def mongo_from_parquet(args):
    from pyspark.sql import SparkSession
    from verify_dependencies import connect
    validate_run_id(args.run_id)
    proof_dir=Path('/work/results/integration25')
    previous=json.loads((proof_dir/f'{args.run_id}-initial.json').read_text())
    destination=proof_dir/f'{args.run_id}-mongo.json'
    if destination.exists(): raise RuntimeError('Existing Mongo phase proof must not be overwritten')
    spark=SparkSession.builder.appName(f'SocialTrend integration25 Mongo {args.run_id}').getOrCreate()
    try:
        location=previous['batches'][0]['parquet']
        frame=spark.read.parquet(location)
        assert frame.schema.simpleString()=='struct<run_id:string,hashtag:string,count:bigint>'
        values=[r.asDict() for r in frame.collect()]
        assert len(values)==3 and all(r['run_id']==args.run_id for r in values)
        assert {r['hashtag']:r['count'] for r in values}==EXPECTED
        digest=hashlib.sha256(canonical(values).encode()).hexdigest()
        assert digest==previous['batches'][0]['sha256']
        assert save_mongo(args.run_id,values)==save_mongo(args.run_id,values)==3
        jvm=spark.sparkContext._jvm
        fs=jvm.org.apache.hadoop.fs.FileSystem.get(spark.sparkContext._jsc.hadoopConfiguration())
        for key,text in previous['checkpoint_files'].items():
            stream=fs.open(jvm.org.apache.hadoop.fs.Path(previous['checkpoint']+'/'+key))
            try: assert jvm.org.apache.commons.io.IOUtils.toString(stream,'UTF-8')==text
            finally: stream.close()
        with connect('reader') as client:
            records=list(client.socialtrend_technical.records.find({'run_id':'mongo-20261205-b'},{'_id':0,'value':1}))
        assert sorted(r['value'] for r in records)==[3,5,7,11]
        result=dict(status='PASS',mode='mongo',run_id=args.run_id,parquet=location,values=values,
                    sha256=digest,mongo_documents_after_replayed_upserts=3,checkpoint_preserved=True,
                    schema=frame.schema.jsonValue(),master=spark.sparkContext.master,
                    python=sys.version.split()[0],mongodb_previous_values=[3,5,7,11])
        destination.write_text(json.dumps(result,indent=2)+'\n')
        print('SOCIALTREND_INTEGRATION '+json.dumps(result),flush=True)
    finally:
        spark.stop()


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--run-id', required=True)
    parser.add_argument('--mode', choices=['initial', 'resume','mongo'], required=True)
    parser.add_argument('--sink',choices=['dual','hdfs-only'],default='dual')
    parser.add_argument('--starting-offsets', required=True)
    execute(parser.parse_args())
