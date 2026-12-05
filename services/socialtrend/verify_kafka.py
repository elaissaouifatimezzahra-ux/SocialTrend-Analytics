"""Read exact confirmed offsets, output counts only; never log publication content."""
import json
from pathlib import Path
import sys
import time
from kafka import KafkaConsumer, TopicPartition
from .contracts import TOPIC, validate,latest_posts
from collections import Counter
from .collector import atomic_json


def verify(run_id,reference=False):
    import kafka
    import websocket
    if sys.version.split()[0]!='3.11.18' or kafka.__version__!='3.0.13' or websocket.__version__!='1.9.2':
        raise RuntimeError('Unexpected effective client version')
    directory=Path('/runtime')/run_id
    receipts=json.loads((directory/'collector.json').read_text())['receipts']
    expected={(r['partition'],r['offset']) for r in receipts}; remaining=set(expected)
    consumer=KafkaConsumer(bootstrap_servers='kafka:9092',enable_auto_commit=False,
                           group_id=None,consumer_timeout_ms=10000,max_partition_fetch_bytes=65536,
                           fetch_max_bytes=131072,value_deserializer=lambda v:json.loads(v))
    partitions=[TopicPartition(TOPIC,p) for p in sorted({p for p,_ in expected})]
    consumer.assign(partitions)
    for p in partitions: consumer.seek(p,min(o for part,o in expected if part==p.partition))
    posts=[]
    for message in consumer:
        key=(message.partition,message.offset)
        if key in remaining:
            post=validate(message.value)
            if post['run_id']!=run_id: raise RuntimeError('Receipt run mismatch')
            posts.append(post)
            remaining.remove(key)
        if not remaining: break
    consumer.close()
    if remaining: raise RuntimeError('Confirmed messages not all persisted')
    proof=dict(status='PASS',run_id=run_id,confirmed=len(receipts),persisted=len(expected),raw_content_logged=False,
               python=sys.version.split()[0],kafka_python=kafka.__version__,websocket_client=websocket.__version__)
    if reference:
        final=latest_posts(posts)
        counts=Counter(tag for p in final for tag in p['hashtags'])
        proof.update(reference_only=True,calculation_engine='Python validation reference, not Spark',
                     unique_events=len({p['event_id'] for p in posts}),unique_posts=len(final),
                     distinct_hashtags=len(counts),top10=[{'hashtag':k,'count':v} for k,v in sorted(counts.items(),key=lambda x:(-x[1],x[0]))[:10]],
                     languages=dict(Counter(p['language'] for p in final)))
    output=directory/('reference.json' if reference else 'kafka-persistence.json')
    if output.exists(): raise RuntimeError('Existing verification proof retained')
    atomic_json(output,proof)
    print(json.dumps({k:v for k,v in proof.items() if k not in ('top10','languages')}))


if __name__=='__main__':
    verify(sys.argv[1],'--reference' in sys.argv[2:])
    time.sleep(5)  # Retain the cgroup so the continuous monitor captures its kernel peak.
