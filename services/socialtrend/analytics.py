"""Explainable temporal detection, no fabricated trends on insufficient history."""
from collections import Counter
from datetime import datetime, timedelta, timezone


def detect(counts, baseline_minutes=5, minimum=10, ratio=3.0):
    """Compare last completed minute to the mean of preceding complete UTC minutes."""
    if len(counts) < baseline_minutes+1:
        return {'status':'insufficient_history', 'observations':sum(counts)}
    history=counts[-baseline_minutes-1:-1]; current=counts[-1]
    if sum(history)<minimum or current<minimum:
        return {'status':'insufficient_observations','observations':sum(history)+current}
    mean=sum(history)/baseline_minutes
    return {'status':'detected' if current >= ratio*max(mean,1) else 'not_detected',
            'current':current,'baseline_mean':mean,'ratio_threshold':ratio,'minimum':minimum}


def ordered_counts(rows, key='period', end=None, minutes=6):
    """Fill absent UTC minutes with zero; missing rows are not missing history."""
    values={datetime.fromisoformat(r[key].replace('Z','+00:00')).replace(second=0,microsecond=0):r['count'] for r in rows}
    if not values: return []
    end=(end or max(values)).replace(second=0,microsecond=0)
    start=min(values)
    return [values.get(end-timedelta(minutes=n),0) for n in reversed(range(minutes))
            if end-timedelta(minutes=n)>=start]


def temporal_counts(posts, unit):
    formats={'minute':'%Y-%m-%dT%H:%M:00Z','hour':'%Y-%m-%dT%H:00:00Z','day':'%Y-%m-%dT00:00:00Z'}
    result=Counter(datetime.fromisoformat(p['published_at'].replace('Z','+00:00')).astimezone(timezone.utc).strftime(formats[unit]) for p in posts)
    return [{'period':k,'count':v} for k,v in sorted(result.items())]


def covered_counts(rows, start, end, baseline_minutes=5):
    """Use only fully observed minutes; never infer coverage from an author's timestamp."""
    start=datetime.fromisoformat(start.replace('Z','+00:00'))
    end=datetime.fromisoformat(end.replace('Z','+00:00'))
    first=start.replace(second=0,microsecond=0)
    if first<start: first+=timedelta(minutes=1)
    target=end.replace(second=0,microsecond=0)-timedelta(minutes=1)
    if target-timedelta(minutes=baseline_minutes)<first: return []
    values={datetime.fromisoformat(r['period'].replace('Z','+00:00')):r['count'] for r in rows}
    return [values.get(target-timedelta(minutes=n),0) for n in reversed(range(baseline_minutes+1))]
