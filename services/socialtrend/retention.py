"""Retention applies only to marked business run snapshots, never technical datasets."""
from datetime import datetime, timezone
import re

HOURS = {'bronze': 24, 'silver': 48, 'gold': 168}
PATTERN = re.compile(r'^/socialtrend/(bronze/posts|silver/cleaned_posts|gold/(?:trends|hashtags))/run_id=[A-Za-z0-9-]{1,40}$')


def eligible(path, marker, now=None):
    if not PATTERN.fullmatch(path) or marker.get('owner') != 'socialtrend-business-v1':
        return False
    zone = path.split('/')[2]
    if marker.get('path') != path or marker.get('zone') != zone:
        return False
    created = datetime.fromisoformat(marker['created_at'].replace('Z','+00:00'))
    return ((now or datetime.now(timezone.utc))-created).total_seconds() >= HOURS[zone]*3600


def expire(fs, jvm, manifests, now=None, apply=False):
    """Dry-run by default; explicit apply removes only expired, marked run snapshots."""
    expired=[]
    for path, marker in manifests:
        if eligible(path, marker, now):
            expired.append(path)
            if apply:
                target=jvm.org.apache.hadoop.fs.Path(path)
                if fs.exists(target) and not fs.delete(target, True):
                    raise RuntimeError('Business retention delete failed')
    return expired
