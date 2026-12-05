"""Real Jetstream v2 WebSocket to Kafka, bounded and ack-coupled cursor persistence."""
import argparse
from collections import Counter
import json
import os
from pathlib import Path
import signal
import ssl
import time
from urllib.parse import urlencode
from .contracts import TOPIC, parse_event

ENDPOINT = 'wss://jetstream.us-east.bsky.network/xrpc/network.bsky.jetstream.subscribeEvents'
PRODUCER_CONFIG = dict(bootstrap_servers='kafka:9092', acks='all', retries=3,
    enable_idempotence=True,max_in_flight_requests_per_connection=1,max_request_size=32768,
    batch_size=16384,receive_message_max_bytes=131072,allow_auto_create_topics=False,
    request_timeout_ms=10000,delivery_timeout_ms=15000,max_block_ms=15000,
    linger_ms=0,compression_type=None)


def atomic_json(path, value):
    path = Path(path)
    temporary = path.with_suffix('.tmp')
    with temporary.open('w', encoding='utf-8') as stream:
        json.dump(value, stream, sort_keys=True)
        stream.flush(); os.fsync(stream.fileno())
    os.replace(temporary, path)


def backoff(attempt):
    return min(30, 2 ** min(attempt, 5))


def confirmed_send(producer, post, seq, cursor_path):
    receipt = producer.send(TOPIC, key=post['post_id'].encode(), value=post).get(timeout=15)
    # A crash between acknowledgement and replace can replay, never advances before ack.
    atomic_json(cursor_path, {'seq': seq, 'topic': TOPIC, 'partition': receipt.partition,
                              'offset': receipt.offset, 'run_id': post['run_id']})
    return receipt


def collect(run_id, directory, maximum=1000, seconds=300, rate=20, producer=None, connect=None):
    import websocket
    from kafka import KafkaProducer
    if not 1 <= maximum <= 1000 or not 1 <= seconds <= 300 or not 1 <= rate <= 20:
        raise ValueError('Collection limits exceed authorized bounds')
    directory = Path(directory); directory.mkdir(parents=True, exist_ok=True)
    report_path = directory/'collector.json'
    if report_path.exists():
        raise RuntimeError('Existing collection run; choose a new run ID')
    key_path = directory.parent/'pseudonym.key'
    if not key_path.exists():
        with key_path.open('xb') as stream: stream.write(os.urandom(32))
        key_path.chmod(0o600)
    key = key_path.read_bytes()
    cursor_path = directory/'cursor.json'
    stop = False
    def stopping(*_):
        nonlocal stop
        stop = True
    signal.signal(signal.SIGTERM, stopping); signal.signal(signal.SIGINT, stopping)
    real_collection = producer is None and connect is None
    producer = producer or KafkaProducer(**PRODUCER_CONFIG,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False, separators=(',', ':')).encode())
    connect = connect or websocket.create_connection
    counts = Counter(received=0, accepted=0, rejected=0, kafka_confirmed=0, errors=0, reconnects=0,received_bytes=0)
    rejected = Counter(); receipts = []; start = time.monotonic(); attempt = 0
    fatal = None
    try:
        while not stop and counts['accepted'] < maximum and counts['received']<10000 and counts['received_bytes']<16*1024**2 and time.monotonic()-start < seconds:
            cursor = json.loads(cursor_path.read_text())['seq'] if cursor_path.exists() else None
            params = {'collections': 'app.bsky.feed.post', 'kinds': 'commit'}
            if cursor is not None: params['cursor'] = str(cursor)
            ws = None
            try:
                ws = connect(ENDPOINT+'?'+urlencode(params), subprotocols=['xrpc.v1.json'],
                             timeout=min(5, max(.2, seconds-(time.monotonic()-start))),
                             sslopt={'cert_reqs': ssl.CERT_REQUIRED, 'check_hostname': True})
                attempt = 0
                while not stop and counts['accepted'] < maximum and counts['received']<10000 and counts['received_bytes']<16*1024**2 and time.monotonic()-start < seconds:
                    ws.settimeout(min(5,max(.1,seconds-(time.monotonic()-start))))
                    frame = ws.recv()
                    if not frame: raise ConnectionError('Stream closed')
                    counts['received'] += 1
                    counts['received_bytes'] += len(frame.encode('utf-8') if isinstance(frame,str) else frame)
                    if time.monotonic()-start>=seconds or counts['received_bytes']>16*1024**2:
                        counts['rejected']+=1;rejected['time_or_volume_limit']+=1
                        break
                    try:
                        post, seq = parse_event(frame, key, run_id)
                    except (ValueError, TypeError, KeyError, AttributeError):
                        counts['rejected'] += 1; rejected['invalid_or_unsupported'] += 1
                        continue
                    try:
                        receipt = confirmed_send(producer, post, seq, cursor_path)
                    except Exception:
                        # Stop on uncertain delivery; never silently skip/advance the cursor.
                        fatal = 'kafka_ack_or_cursor_failure'; counts['errors'] += 1; stop = True
                        break
                    counts['accepted'] += 1; counts['kafka_confirmed'] += 1
                    receipts.append({'partition': receipt.partition, 'offset': receipt.offset})
                    time.sleep(min(1/rate, max(0, seconds-(time.monotonic()-start))))
            except (OSError, websocket.WebSocketException, ConnectionError):
                counts['errors'] += 1; counts['reconnects'] += 1
                time.sleep(min(backoff(attempt), max(0, seconds-(time.monotonic()-start))))
                attempt += 1
            finally:
                if ws is not None: ws.close()
    finally:
        try:
            producer.flush(timeout=15); producer.close(timeout=5)
        except Exception:
            fatal=fatal or 'producer_close_failure';counts['errors']+=1
        elapsed = time.monotonic()-start
        report = dict(run_id=run_id, endpoint=ENDPOINT, counts=dict(counts), rejected_reasons=dict(rejected),
                      duration_seconds=elapsed, accepted_per_second=counts['accepted']/max(elapsed,.001),
                      receipts=receipts, error=fatal, real_collection=real_collection)
        atomic_json(report_path, report)
        print(json.dumps({k:v for k,v in report.items() if k!='receipts'}), flush=True)
    if fatal or not counts['kafka_confirmed']:
        raise RuntimeError(fatal or 'No real publication collected')
    return report


if __name__ == '__main__':
    p=argparse.ArgumentParser(); p.add_argument('--run-id',required=True)
    p.add_argument('--maximum',type=int,default=1000); p.add_argument('--seconds',type=int,default=300)
    a=p.parse_args(); collect(a.run_id, Path('/runtime')/a.run_id,a.maximum,a.seconds)
