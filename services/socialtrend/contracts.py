"""Versioned minimal post contract, shared by collection and processing."""
from datetime import datetime, timezone
import hashlib
import hmac
import json
import re
import unicodedata

VERSION = '1.0'
SOURCE = 'bluesky-jetstream-v2'
TOPIC = 'socialtrend.raw.posts'
FIELDS = {'schema_version', 'source', 'run_id', 'post_id', 'event_id', 'operation',
          'event_time', 'published_at', 'text', 'language', 'hashtags'}


def utc(value):
    if not isinstance(value, str) or len(value) > 40:
        raise ValueError('invalid_timestamp')
    parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if parsed.tzinfo is None:
        raise ValueError('timestamp_without_timezone')
    return parsed.astimezone(timezone.utc).isoformat(timespec='microseconds').replace('+00:00', 'Z')


def clean_text(value):
    if not isinstance(value, str) or len(value) > 10000:
        raise ValueError('invalid_text')
    value = unicodedata.normalize('NFKC', value)
    value = ''.join(c for c in value if unicodedata.category(c)[0] != 'C' or c in '\n\t')
    value = re.sub(r'(?:https?://|www\.|at://)\S+', '[link]', value, flags=re.I)
    value = re.sub(r'\bdid:[A-Za-z0-9:._%-]+', '[identifier]', value)
    value = re.sub(r'\b[\w.+-]+@[\w.-]+\.[A-Za-z]{2,}\b', '[email]', value)
    value = re.sub(r'(?<!\w)@[\w.-]+', '[mention]', value)
    value = re.sub(r'(?<!\w)\+?\d[\d ()-]{7,}\d(?!\w)', '[number]', value)
    return re.sub(r'\s+', ' ', value).strip()[:1000]


def tags(text, declared=()):
    candidates = list(re.findall(r'(?<!\w)#(\w{1,64})', text, re.UNICODE))
    candidates.extend(x for x in declared if isinstance(x, str))
    return sorted({unicodedata.normalize('NFKC', t).casefold().lstrip('#')
                   for t in candidates if re.fullmatch(r'#?\w{1,64}', t, re.UNICODE)})[:20]


def validate(post):
    if not isinstance(post, dict) or set(post) != FIELDS:
        raise ValueError('schema_fields')
    if post['schema_version'] != VERSION or post['source'] != SOURCE:
        raise ValueError('schema_version')
    if not re.fullmatch(r'[A-Za-z0-9-]{1,40}', post['run_id']):
        raise ValueError('run_id')
    if any(not isinstance(post[k], str) or not re.fullmatch('[a-f0-9]{64}', post[k])
           for k in ('post_id', 'event_id')):
        raise ValueError('pseudonym')
    if post['operation'] not in ('create', 'update', 'delete'):
        raise ValueError('operation')
    if any(post[k]!=utc(post[k]) for k in ('event_time','published_at')):
        raise ValueError('timestamp_not_canonical_utc')
    if post['text'] != clean_text(post['text']):
        raise ValueError('text_not_minimized')
    if not isinstance(post['language'], str) or not re.fullmatch(r'[a-z]{2,3}(?:-[a-z0-9]{2,8})*|und', post['language']):
        raise ValueError('language')
    if not isinstance(post['hashtags'], list) or any(not isinstance(t, str) for t in post['hashtags']):
        raise ValueError('hashtags')
    if post['hashtags'] != tags('', post['hashtags']):
        raise ValueError('hashtags_normalization')
    if post['operation'] == 'delete' and (post['text'] or post['hashtags']):
        raise ValueError('delete_content')
    return post


def parse_event(frame, key, run_id):
    if not isinstance(frame, (str, bytes)) or len(frame) > 131072:
        raise ValueError('frame_size')
    envelope = json.loads(frame)
    if not isinstance(envelope, dict) or envelope.get('$type') != 'message':
        raise ValueError('envelope')
    e = envelope.get('payload', {})
    if e.get('$type') != 'network.bsky.jetstream.subscribeEvents#commit' or e.get('collection') != 'app.bsky.feed.post':
        raise ValueError('event_type')
    operation = e.get('operation')
    if operation not in ('create', 'update', 'delete'):
        raise ValueError('operation')
    seq = e.get('seq')
    if not isinstance(seq, int) or isinstance(seq, bool) or seq < 0:
        raise ValueError('cursor')
    did, rkey = e.get('did'), e.get('rkey')
    if not isinstance(did, str) or not did.startswith('did:') or not isinstance(rkey, str) or len(rkey) > 128:
        raise ValueError('identity')
    identity = f'at://{did}/app.bsky.feed.post/{rkey}'
    post_id = hmac.new(key, identity.encode(), hashlib.sha256).hexdigest()
    event_time = utc(e.get('time'))
    record = e.get('record') or {}
    text = '' if operation == 'delete' else clean_text(record.get('text'))
    language = (record.get('langs') or ['und'])[0]
    language = language.lower() if isinstance(language, str) else 'und'
    if not re.fullmatch(r'[a-z]{2,3}(?:-[a-z0-9]{2,8})*', language):
        language = 'und'
    post = dict(schema_version=VERSION, source=SOURCE, run_id=run_id, post_id=post_id,
                event_id=hmac.new(key, f'{identity}:{seq}:{operation}'.encode(), hashlib.sha256).hexdigest(),
                operation=operation, event_time=event_time,
                published_at=event_time if operation == 'delete' else utc(record.get('createdAt')),
                text=text, language=language, hashtags=tags(text, record.get('tags') or []))
    return validate(post), seq


def latest_posts(posts):
    """Reference semantics: updates replace, tombstones win ties, event IDs deduplicate."""
    latest = {}
    for p in posts:
        validate(p)
        order = (p['event_time'], p['operation'] == 'delete', p['event_id'])
        previous = latest.get(p['post_id'])
        if previous is None or order > previous[0]:
            latest[p['post_id']] = (order, p)
    return [v[1] for v in latest.values() if v[1]['operation'] != 'delete']
