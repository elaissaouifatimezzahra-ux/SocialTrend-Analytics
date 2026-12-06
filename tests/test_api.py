"""Synthetic HTTP contracts and privacy fixtures, never collected publications."""
from copy import deepcopy
from datetime import datetime,timedelta,timezone
from pathlib import Path
import sys
import unittest
from fastapi.testclient import TestClient
from pymongo.errors import ServerSelectionTimeoutError
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from services.api.app import app,csv_cell
from services.api.repository import database

NOW=datetime.now(timezone.utc)
COMMON=dict(run_id='synthetic-run',expires_at=NOW+timedelta(days=1))


class Cursor(list):
    def sort(self,*args):return self
    def limit(self,n):return Cursor(self[:n])


class Collection:
    def __init__(self,items):self.items=items
    def find(self,q,projection=None):
        return Cursor(deepcopy([r for r in self.items if (not q.get('run_id') or r.get('run_id')==q['run_id']) and (not q.get('expires_at') or r.get('expires_at',NOW)>q['expires_at']['$gt'])]))
    def find_one(self,q,projection=None):return next(iter(self.find(q,projection)),None)


class Database:
    def __init__(self):
        self.data={
          'pipeline_metrics':[dict(COMMON,created_at='2026-12-05T10:00:00Z',total_events=12,unique_publications=10,total_publications=10,duplicates=2,distinct_hashtags=3,empty_text=1,unknown_languages=2,
             top_languages=[dict(language='en',count=7),dict(language='xx',count=2)],posts_per_minute=[],activity=dict(status='insufficient_history',observed_seconds=30))],
          'hashtag_stats':[dict(COMMON,hashtag='synthetic'+str(i),count=5+i,text='DO-NOT-EXPOSE',post_id='PSEUDONYM',_id='PRIVATE') for i in range(3)]+[dict(COMMON,hashtag='suppressed',count=1)],
          'trends':[dict(COMMON,hashtag='synthetic0',status='insufficient_history'),dict(COMMON,hashtag='suppressed',status='insufficient_history')],
          'hourly_metrics':[dict(COMMON,period='2026-12-05T10:00:00Z',count=7),dict(COMMON,period='2026-12-06T10:00:00Z',count=6)],
          'daily_metrics':[],'alerts':[],'sentiment_stats':[dict(COMMON,nlp_status='processed',sentiment='neutral',count=10)],
          'topic_stats':[dict(COMMON,topic_id=0,count=7,terms=['synthetic'],weights=[.4])],
        }
    def __getitem__(self,k):return Collection(self.data.get(k,[]))
    def __getattr__(self,k):return self[k]
    def command(self,*args):return {'ok':1}


class ApiTests(unittest.TestCase):
    def setUp(self):
        self.db=Database();app.dependency_overrides[database]=lambda:self.db
        self.client=TestClient(app)
    def tearDown(self):self.client.close();app.dependency_overrides.clear()
    def test_all_named_endpoints_and_schema(self):
        for path in ('overview','hashtags','trends','timeline','daily','languages','sentiments','topics','alerts','pipeline','reports'):
            r=self.client.get('/api/'+path);self.assertEqual(r.status_code,200,path);self.assertEqual(r.json()['run_id'],'synthetic-run')
        self.assertEqual(self.client.get('/health').json()['database'],'authenticated_reader')
        self.assertEqual(self.client.get('/docs').status_code,200)
        self.assertIn('/api/topics',self.client.get('/openapi.json').json()['paths'])
    def test_projection_and_small_groups(self):
        data=self.client.get('/api/hashtags').json();self.assertEqual(data['total'],3)
        text=str(data)
        for forbidden in ('DO-NOT-EXPOSE','PSEUDONYM','PRIVATE',"'text':","'post_id':","'_id':"):
            self.assertNotIn(forbidden,text)
        self.assertNotIn('suppressed',[r['hashtag'] for r in data['items']])
        self.assertEqual(self.client.get('/api/trends').json()['total'],1)
        self.assertEqual(self.client.get('/api/languages').json()['items'],[dict(language='en',count=7)])
    def test_pagination_is_stable_and_bounded(self):
        a=self.client.get('/api/hashtags?limit=1&page=1').json();b=self.client.get('/api/hashtags?limit=1&page=2').json()
        self.assertNotEqual(a['items'],b['items']);self.assertEqual(a['total'],3)
        self.assertEqual(self.client.get('/api/hashtags?limit=101').status_code,422)
        self.assertEqual(self.client.get('/api/hashtags?page=0').status_code,422)
    def test_time_filter_with_utc_and_reversed_dates(self):
        r=self.client.get('/api/timeline?since=2026-12-06T00:00:00Z');self.assertEqual(r.json()['total'],1)
        self.assertEqual(self.client.get('/api/timeline?since=2026-12-07T00:00:00Z&until=2026-12-06T00:00:00Z').status_code,422)
        self.assertEqual(self.client.get('/api/timeline?since=2026-12-06T00:00:00').status_code,422)
        self.assertEqual(self.client.get('/api/hashtags?since=2026-12-06T00:00:00Z').status_code,422)
    def test_unknown_run_and_route(self):
        self.assertEqual(self.client.get('/api/hashtags?run_id=absent').status_code,404)
        self.assertEqual(self.client.get('/api/hashtags?run_id=../../escape').status_code,422)
        self.assertEqual(self.client.get('/api/data/arbitrary').status_code,422)
    def test_csv_is_aggregate_only_and_formula_safe(self):
        r=self.client.get('/api/export/hashtags.csv');self.assertEqual(r.status_code,200)
        self.assertIn('text/csv',r.headers['content-type']);self.assertNotIn('DO-NOT-EXPOSE',r.text)
        self.assertTrue(csv_cell(' =1+1').startswith("'"));self.assertTrue(csv_cell('@test').startswith("'"))
    def test_cors_rejects_external_origin(self):
        a=self.client.get('/api/runs',headers={'Origin':'https://example.invalid'})
        self.assertNotIn('access-control-allow-origin',a.headers)
        b=self.client.get('/api/runs',headers={'Origin':'http://localhost:15173'})
        self.assertEqual(b.headers['access-control-allow-origin'],'http://localhost:15173')
    def test_database_errors_do_not_leak_credentials(self):
        def fail():raise ServerSelectionTimeoutError('synthetic-private-password')
        app.dependency_overrides[database]=fail
        r=self.client.get('/api/overview');self.assertEqual(r.status_code,503);self.assertNotIn('synthetic-private-password',r.text)
    def test_empty_alerts_and_expired_runs(self):
        self.assertEqual(self.client.get('/api/alerts').json()['items'],[])
        self.db.data['pipeline_metrics'][0]['expires_at']=NOW-timedelta(seconds=1)
        self.assertEqual(self.client.get('/api/overview').status_code,404)


if __name__=='__main__':unittest.main()
