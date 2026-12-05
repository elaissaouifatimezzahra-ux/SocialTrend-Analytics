"""Synthetic unit fixtures only; never copies actual collected publications."""
import copy
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sys
import unittest
from unittest.mock import Mock, patch
import tempfile

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'services'))
from socialtrend.contracts import clean_text,parse_event,validate,latest_posts,tags
from socialtrend.collector import backoff,confirmed_send,collect,PRODUCER_CONFIG
from socialtrend.analytics import detect,temporal_counts,ordered_counts,covered_counts
from socialtrend.retention import eligible,expire
from socialtrend.mongo import document,publish


def envelope(operation='create',seq=1,text='Technical #AI @example.invalid https://example.invalid'):
    return json.dumps({'$type':'message','payload':{'$type':'network.bsky.jetstream.subscribeEvents#commit',
        'did':'did:plc:synthetic-test-only','rkey':'synthetic-record','collection':'app.bsky.feed.post',
        'operation':operation,'seq':seq,'time':f'2026-12-05T10:00:{seq:02d}Z',
        'record':{'text':text,'createdAt':'2026-12-05T10:00:00Z','langs':['EN']}}})


def post(**kwargs): return parse_event(envelope(**kwargs),b'synthetic-test-key-not-a-production-secret','unit-test')[0]


class ContractTests(unittest.TestCase):
    def test_schema_file_matches_executable_fields(self):
        from socialtrend.contracts import FIELDS
        contract=json.loads((ROOT/'services/collector/post-v1.schema.json').read_text())
        self.assertEqual(set(contract['required']),FIELDS)
        self.assertEqual(set(contract['properties']),FIELDS)
    def test_v2_contract_and_pseudonym(self):
        p,seq=parse_event(envelope(),b'fixture','test');self.assertEqual(seq,1)
        self.assertEqual(p['hashtags'],['ai']);self.assertEqual(p['language'],'en')
        self.assertNotIn('did',p);self.assertNotIn('synthetic-test-only',json.dumps(p))
        self.assertNotEqual(p['post_id'],parse_event(envelope(),b'other','test')[0]['post_id'])
    def test_minimization(self):
        self.assertEqual(clean_text('@test.invalid https://example.invalid x@example.invalid +12345678901'),
                         '[mention] [link] [email] [number]')
        self.assertEqual(clean_text('ＡＩ\u0000\n#Data'),'AI #Data')
    def test_schema_rejects_extra(self):
        p=post();p['did']='forbidden'
        with self.assertRaises(ValueError):validate(p)
    def test_invalid_json_and_collection(self):
        with self.assertRaises(ValueError):parse_event('{',b'k','test')
        e=json.loads(envelope());e['payload']['collection']='app.bsky.feed.like'
        with self.assertRaises(ValueError):parse_event(json.dumps(e),b'k','test')
    def test_invalid_time_and_language(self):
        e=json.loads(envelope());e['payload']['record']['langs']=['invalid language']
        self.assertEqual(parse_event(json.dumps(e),b'k','test')[0]['language'],'und')
        e['payload']['time']='2026-12-05'
        with self.assertRaises(ValueError):parse_event(json.dumps(e),b'k','test')
    def test_unicode_hashtag_normalization(self):
        self.assertEqual(tags('#AI #ai #Maroc #العربية'),['ai','maroc','العربية'])
    def test_duplicate_update_delete(self):
        initial=post();update=post(operation='update',seq=2,text='New #Data')
        self.assertEqual(latest_posts([initial,initial,update]),[update])
        deletion=post(operation='delete',seq=3)
        self.assertEqual(deletion['text'],'');self.assertEqual(latest_posts([initial,update,deletion]),[])
    def test_cursor_after_ack_only(self):
        with tempfile.TemporaryDirectory() as d:
            path=Path(d)/'cursor.json';producer=Mock()
            producer.send.return_value.get.side_effect=TimeoutError()
            with self.assertRaises(TimeoutError):confirmed_send(producer,post(),1,path)
            self.assertFalse(path.exists())
            producer.send.return_value.get.side_effect=None
            producer.send.return_value.get.return_value=Mock(partition=0,offset=8)
            confirmed_send(producer,post(),1,path)
            self.assertEqual(json.loads(path.read_text())['offset'],8)
    def test_reconnect_backoff_bounded(self):
        self.assertEqual([backoff(n) for n in (0,1,2,20)],[1,2,4,30])
    def test_actual_reconnect_loop_with_injected_network(self):
        socket=Mock();socket.recv.side_effect=['{',envelope()]
        network=Mock(side_effect=[OSError('synthetic offline'),socket])
        producer=Mock();producer.send.return_value.get.return_value=Mock(partition=0,offset=0)
        import signal
        before={sig:signal.getsignal(sig) for sig in (signal.SIGTERM,signal.SIGINT)}
        websocket=Mock();websocket.WebSocketException=ConnectionError
        try:
            with tempfile.TemporaryDirectory() as d, patch.dict(sys.modules,{'websocket':websocket,'kafka':Mock()}), patch('socialtrend.collector.time.sleep'):
                result=collect('unit-test',Path(d)/'run',maximum=1,seconds=5,producer=producer,connect=network)
                self.assertEqual(result['counts']['reconnects'],1)
                self.assertEqual(result['counts']['kafka_confirmed'],1)
                self.assertEqual(result['counts']['rejected'],1)
                self.assertFalse(result['real_collection'])
                self.assertIn('collections=app.bsky.feed.post',network.call_args.args[0])
                self.assertTrue(network.call_args.kwargs['sslopt']['check_hostname'])
                self.assertTrue(socket.close.called)
        finally:
            for sig,value in before.items():signal.signal(sig,value)
    def test_client_configurations_recognized_by_pinned_artifact(self):
        sys.path.insert(0,str(ROOT/'infrastructure/runtime/business/vendor'))
        from kafka import KafkaProducer
        self.assertTrue(set(PRODUCER_CONFIG)<=set(KafkaProducer.DEFAULT_CONFIG))
    def test_collection_limits_and_late_frame_are_never_published(self):
        import signal
        before={sig:signal.getsignal(sig) for sig in (signal.SIGTERM,signal.SIGINT)}
        websocket=Mock();websocket.WebSocketException=ConnectionError
        clock=[0.0];socket=Mock();producer=Mock()
        def late_frame():
            clock[0]=6.0
            return envelope()
        socket.recv.side_effect=late_frame
        try:
            with tempfile.TemporaryDirectory() as d,patch.dict(sys.modules,{'websocket':websocket,'kafka':Mock()}),patch('socialtrend.collector.time.monotonic',side_effect=lambda:clock[0]):
                with self.assertRaises(ValueError):collect('unit-test',Path(d)/'invalid',maximum=1001,producer=producer)
                with self.assertRaises(ValueError):collect('unit-test',Path(d)/'invalid',seconds=301,producer=producer)
                self.assertFalse((Path(d)/'invalid').exists())
                with self.assertRaisesRegex(RuntimeError,'No real publication'):
                    collect('unit-test',Path(d)/'late',maximum=1,seconds=5,producer=producer,connect=Mock(return_value=socket))
                producer.send.assert_not_called()
                result=json.loads((Path(d)/'late/collector.json').read_text())
                self.assertEqual(result['counts']['kafka_confirmed'],0)
                self.assertEqual(result['counts']['rejected'],1)
        finally:
            for sig,value in before.items():signal.signal(sig,value)


class AnalyticsTests(unittest.TestCase):
    def test_temporal_utc(self):
        p=post();q=dict(p,published_at='2026-12-05T11:00:00+01:00')
        self.assertEqual(temporal_counts([p,q],'hour'),[{'period':'2026-12-05T10:00:00Z','count':2}])
    def test_insufficient_history(self):self.assertEqual(detect([100,500])['status'],'insufficient_history')
    def test_insufficient_volume(self):self.assertEqual(detect([1]*5+[30])['status'],'insufficient_observations')
    def test_actual_detection(self):
        self.assertEqual(detect([10]*5+[40])['status'],'detected')
        self.assertEqual(detect([10]*6)['status'],'not_detected')
    def test_empty_minutes(self):
        self.assertEqual(ordered_counts([{'period':'2026-12-05T10:00:00Z','count':3},
                                       {'period':'2026-12-05T10:02:00Z','count':5}]),[3,0,5])
    def test_only_complete_observed_minutes(self):
        rows=[{'period':'2026-12-05T10:05:00Z','count':20}]
        self.assertEqual(covered_counts(rows,'2026-12-05T10:00:30Z','2026-12-05T10:06:30Z'),[])
        self.assertEqual(covered_counts(rows,'2026-12-05T10:00:00Z','2026-12-05T10:06:00Z'),[0,0,0,0,0,20])


class PersistenceTests(unittest.TestCase):
    def test_mongo_deterministic_key(self):
        expiry=datetime(2026,12,12,tzinfo=timezone.utc)
        a=document('unit','hashtag_stats',{'hashtag':'ai','count':2},expiry)
        self.assertEqual(a,document('unit','hashtag_stats',{'count':2,'hashtag':'ai'},expiry))
        with self.assertRaises(ValueError):document('unit','reports',{},expiry)
    def test_mongo_idempotence_and_coherence(self):
        # Fake database tests algorithm only; actual writes are separately executed in group 4.
        class Collection:
            def __init__(self):self.docs={}
            def bulk_write(self,ops,ordered):
                for op in ops:self.docs.setdefault(op._filter['_id'],copy.deepcopy(op._doc['$setOnInsert']))
            def find(self,query):return self
            def limit(self,n):return list(self.docs.values())[:n]
        col=Collection();client=Mock();client.socialtrend_db.__getitem__=Mock(return_value=col)
        module=Mock();module.UpdateOne=lambda filt,doc,upsert:Mock(_filter=filt,_doc=doc)
        with patch.dict(sys.modules,{'pymongo':module}):
            a=publish(client,'unit',{'hashtag_stats':[{'hashtag':'ai','count':2}]},'2026-12-05T00:00:00Z')
            self.assertEqual(a,publish(client,'unit',{'hashtag_stats':[{'hashtag':'ai','count':2}]},'2026-12-05T00:00:00Z'))
            self.assertEqual(len(col.docs),1)
            col.docs[next(iter(col.docs))]['count']=99
            with self.assertRaises(RuntimeError):publish(client,'unit',{'hashtag_stats':[{'hashtag':'ai','count':2}]},'2026-12-05T00:00:00Z')
    def test_retention_strict_scope(self):
        path='/socialtrend/bronze/posts/run_id=unit'
        marker=dict(owner='socialtrend-business-v1',path=path,zone='bronze',created_at='2026-12-01T00:00:00Z')
        now=datetime(2026,12,5,tzinfo=timezone.utc)
        self.assertTrue(eligible(path,marker,now));self.assertFalse(eligible('/socialtrend/checkpoints/technical',marker,now))
        self.assertFalse(eligible(path,dict(marker,owner='other'),now))
        fs=Mock();jvm=Mock();fs.exists.return_value=True;fs.delete.return_value=True
        self.assertEqual(expire(fs,jvm,[(path,marker)],now,False),[path]);fs.delete.assert_not_called()
        expire(fs,jvm,[(path,marker)],now,True);fs.delete.assert_called_once()
    def test_retention_boundary_and_zone(self):
        now=datetime(2026,12,5,tzinfo=timezone.utc)
        for zone,sub,hours in [('bronze','bronze/posts',24),('silver','silver/cleaned_posts',48),('gold','gold/trends',168)]:
            path='/socialtrend/'+sub+'/run_id=unit'
            marker=dict(owner='socialtrend-business-v1',path=path,zone=zone,created_at=(now-timedelta(hours=hours,seconds=-1)).isoformat())
            self.assertFalse(eligible(path,marker,now))
            marker['created_at']=(now-timedelta(hours=hours)).isoformat()
            self.assertTrue(eligible(path,marker,now))


class ResourceTests(unittest.TestCase):
    def test_authorized_spark_disk_exception_is_explicit_and_preserves_baselines(self):
        sys.path.insert(0,str(ROOT/'infrastructure/integration'))
        import install_dependencies
        from types import SimpleNamespace
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);files=[]
            for name in ('spark','mongodb'):
                p=root/'infrastructure/runtime'/name/'baseline.json';p.parent.mkdir(parents=True)
                p.write_text(json.dumps({'DiskFreeBytes':100*1024**3}));files.append(p)
            before=[p.read_bytes() for p in files]
            with patch.object(install_dependencies,'ROOT',root),patch.object(install_dependencies.shutil,'disk_usage',return_value=SimpleNamespace(free=int(96.5*1024**3))):
                with self.assertRaisesRegex(RuntimeError,'spark'):install_dependencies.disk_guard(3.9)
                self.assertGreater(install_dependencies.disk_guard(3.9,3.9),12*1024**3)
            self.assertEqual(before,[p.read_bytes() for p in files])
    def test_mongodb_five_gib_exception_keeps_spark_four_gib_limit(self):
        sys.path.insert(0,str(ROOT/'infrastructure/integration'))
        import install_dependencies
        from types import SimpleNamespace
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)
            for name,baseline in [('spark',99.5),('mongodb',100)]:
                p=root/'infrastructure/runtime'/name/'baseline.json';p.parent.mkdir(parents=True)
                p.write_text(json.dumps({'DiskFreeBytes':int(baseline*1024**3)}))
            with patch.object(install_dependencies,'ROOT',root),patch.object(install_dependencies.shutil,'disk_usage',return_value=SimpleNamespace(free=int(95.9*1024**3))):
                with self.assertRaisesRegex(RuntimeError,'mongodb'):install_dependencies.disk_guard(3.9,3.9)
                self.assertGreater(install_dependencies.disk_guard(4.9,3.9),12*1024**3)
                with self.assertRaisesRegex(RuntimeError,'spark'):install_dependencies.disk_guard(4.9)
    def test_cgroup_pid_metric_preserves_memory_parsing(self):
        sys.path.insert(0,str(ROOT/'infrastructure/integration'))
        import monitor_memory
        text='10\n20\nlow 0\nhigh 0\nmax 0\noom 0\noom_kill 0\nsome avg10=0.00 avg60=0.00\nfull avg10=0.00 avg60=0.00\n0\nusage_usec 123\nanon 7\nfile 3\n42'
        with patch.object(monitor_memory,'output',return_value=text):
            metric=monitor_memory.container_memory('synthetic-container')
        self.assertEqual(metric['pids_current'],42);self.assertEqual(metric['peak'],20)
        self.assertEqual(metric['cpu_usage_usec'],123);self.assertEqual(metric['breakdown'],{'anon':7,'file':3})
    def test_jvm_native_error_refuses_qualification(self):
        sys.path.insert(0,str(ROOT/'scripts'))
        import business
        for line,failed in [('java.lang.OutOfMemoryError: native thread',True),
                            ('java.lang.OutOfMemoryError',True),('JVM flags -XX:+ExitOnOutOfMemoryError',False)]:
            sample={'containers':{'spark-integration-lite':{'diagnostics':{'heap_gc_lines':[line]}}},'failure':None}
            with tempfile.TemporaryDirectory() as d,patch.object(business.Monitor,'sample',return_value=sample):
                monitor=business.BusinessMonitor(d,{'spark-integration-lite':1024})
                self.assertEqual(monitor.sample()['failure'] is not None,failed)
                if failed:
                    with self.assertRaises(RuntimeError):monitor.check()
                else:monitor.check()


if __name__=='__main__':unittest.main()
