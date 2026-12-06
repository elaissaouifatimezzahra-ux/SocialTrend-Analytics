"""Opt-in live aggregate checks. Requires guarded web startup; never starts services."""
import argparse
import json
from pathlib import Path
import re
import urllib.error
import urllib.request

ROOT=Path(__file__).resolve().parents[1]


def main():
    parser=argparse.ArgumentParser();parser.add_argument('--run-id',default='bluesky-20261205-b');args=parser.parse_args()
    if not re.fullmatch('[A-Za-z0-9-]{1,40}',args.run_id):raise ValueError('Invalid run')
    checks=[]
    def request(path,code=200,origin=None):
        req=urllib.request.Request('http://127.0.0.1:18000'+path,headers={'Origin':origin} if origin else {})
        try:r=urllib.request.urlopen(req,timeout=10)
        except urllib.error.HTTPError as e:r=e
        assert r.code==code,(path,r.code)
        return r.read(),r.headers
    def clean(value):
        if isinstance(value,dict):
            assert not set(value)&{'text','post_id','event_id','_id','password','connection_string'}
            for v in value.values():clean(v)
        elif isinstance(value,list):
            for v in value:clean(v)
    assert json.loads(request('/health')[0])['status']=='ok';checks.append('authenticated_reader_health')
    assert args.run_id in [r['run_id'] for r in json.loads(request('/api/runs')[0])['items']]
    prefix='?run_id='+args.run_id
    pages={}
    for name in ('overview','hashtags','trends','timeline','daily','languages','sentiments','topics','alerts','pipeline','reports'):
        page=json.loads(request('/api/'+name+prefix+'&limit=100')[0]);clean(page)
        assert page['run_id']==args.run_id;pages[name]=page
        checks.append('endpoint_'+name)
        content,headers=request('/api/export/'+name+'.csv'+prefix)
        assert 'text/csv' in headers['Content-Type'];assert b'post_id' not in content and b'event_id' not in content
    checks.append('csv_all_kinds')
    proof=json.loads((ROOT/'data/business'/args.run_id/'nlp-enrich.json').read_text())
    def ordered(rows):return sorted(rows,key=lambda x:json.dumps(x,sort_keys=True))
    assert ordered(pages['sentiments']['items'])==ordered(proof['results']['sentiment_stats'])
    assert ordered(pages['topics']['items'])==ordered(proof['results']['topic_stats'])
    checks.append('real_nlp_gold_mongo_api_coherence')
    for kind in ('hashtags','timeline','daily','languages','sentiments','topics'):
        assert all(row['count']>=5 for row in pages[kind]['items'])
    checks.append('small_group_suppression')
    a=json.loads(request('/api/topics'+prefix+'&limit=1&page=1')[0]);b=json.loads(request('/api/topics'+prefix+'&limit=1&page=2')[0])
    assert a['items']!=b['items'];checks.append('real_topic_pagination')
    assert json.loads(request('/api/timeline'+prefix+'&since=2030-01-01T00:00:00Z')[0])['total']==0
    request('/api/timeline'+prefix+'&since=2030-01-01T00:00:00Z&until=2020-01-01T00:00:00Z',422)
    request('/api/hashtags?limit=101',422);checks.append('time_filters_empty_and_validation')
    assert pages['alerts']['items']==[] and pages['alerts']['meta']['history_status']=='insufficient_history';checks.append('honest_empty_alerts')
    assert request('/api/runs',origin='http://localhost:15173')[1].get('Access-Control-Allow-Origin')=='http://localhost:15173'
    assert not request('/api/runs',origin='https://example.invalid')[1].get('Access-Control-Allow-Origin');checks.append('cors')
    assert b'SwaggerUIBundle' in request('/docs')[0];assert '/api/topics' in json.loads(request('/openapi.json')[0])['paths'];checks.append('swagger_and_openapi')
    with urllib.request.urlopen('http://127.0.0.1:15173',timeout=10) as r:
        html=r.read().decode();assert 'SocialTrend Analytics' in html;assert "frame-ancestors 'none'" in r.headers['Content-Security-Policy']
    assets=re.findall(r'(?:src|href)="(/assets/[^\"]+)"',html)
    assert len(assets)>=2
    for path in assets:
        with urllib.request.urlopen('http://127.0.0.1:15173'+path,timeout=10) as r:assert r.code==200 and len(r.read())>100
    checks.append('frontend_html_assets_and_csp')
    result=dict(status='PASS',run_id=args.run_id,checks=checks,checks_count=len(checks),gui_automated=False)
    (ROOT/'infrastructure/runtime/web/live-verification.json').write_text(json.dumps(result,indent=2),encoding='utf-8')
    print(json.dumps(result,indent=2))


if __name__=='__main__':main()
