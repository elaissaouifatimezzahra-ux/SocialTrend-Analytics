"""Synthetic recovery and policy tests, without loading model weights or Docker."""
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch,Mock

ROOT=Path(__file__).resolve().parents[1]
sys.path[:0]=[str(ROOT/'scripts'),str(ROOT/'services')]
spec=importlib.util.spec_from_file_location('offline_runner',ROOT/'scripts/analyze-sentiments.py')
runner=importlib.util.module_from_spec(spec);spec.loader.exec_module(runner)
import phase67_resources as policy
from socialtrend.mongo import document


class RecoveryTests(unittest.TestCase):
    def test_complete_inference_reuses_verified_result_without_torch(self):
        import hashlib
        with tempfile.TemporaryDirectory() as d,patch.object(runner,'ROOT',Path(d)),patch.object(runner,'disk_guard'),patch.object(sys,'argv',['runner','--run-id','synthetic']):
            directory=Path(d)/'data/business/synthetic';directory.mkdir(parents=True)
            content=b'{"synthetic":true}\n';h=hashlib.sha256(content).hexdigest()
            (directory/'nlp-input.jsonl').write_bytes(content)
            (directory/'nlp-input-manifest.json').write_text(json.dumps(dict(rows=1,sha256=h)))
            (directory/'inference-state.json').write_text(json.dumps(dict(revision=runner.REV,input_sha256=h,results={'synthetic':dict(nlp_status='processed',sentiment='neutral')})))
            (directory/'nlp-inference.json').write_text(json.dumps(dict(status='PASS',revision=runner.REV,rows=1,statuses={'processed':1},sentiments={'neutral':1})))
            with patch.object(runner,'host_available_mib',side_effect=AssertionError('No new memory admission or model load expected')):
                runner.main()
            (directory/'nlp-input.jsonl').write_bytes(b'changed')
            with self.assertRaises(RuntimeError):runner.main()

    def test_pending_superset_recovers_without_replacing_committed_results(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/'state.json'
            old=dict(revision='r',input_sha256='h',results={'a':{'sentiment':'neutral'}})
            p.write_text(json.dumps(old))
            new=dict(old,results=dict(old['results'],b={'sentiment':'positive'}))
            p.with_suffix('.tmp').write_text(json.dumps(new))
            self.assertEqual(runner.resume_state(p,'r','h'),new)
            self.assertEqual(json.loads(p.read_text()),new)

    def test_conflicting_pending_result_and_wrong_input_are_rejected(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/'state.json';old=dict(revision='r',input_sha256='h',results={'a':1})
            p.write_text(json.dumps(old));p.with_suffix('.tmp').write_text(json.dumps(dict(old,results={'a':2})))
            with self.assertRaises(RuntimeError):runner.resume_state(p,'r','h')
            with self.assertRaises(RuntimeError):runner.resume_state(p,'r','different')
            self.assertEqual(json.loads(p.read_text()),old)

    def test_transient_permission_error_retries_but_permanent_failure_surfaces(self):
        with patch.object(runner,'original_atomic_json',side_effect=[PermissionError(),None]) as write,patch.object(runner.time,'sleep'):
            runner.atomic_json(Path('synthetic.json'),{})
            self.assertEqual(write.call_count,2)
        with patch.object(runner,'original_atomic_json',side_effect=PermissionError()),patch.object(runner.time,'sleep'):
            with self.assertRaises(PermissionError):runner.atomic_json(Path('synthetic.json'),{})

    def test_nlp_collection_permission_is_explicit_and_deterministic(self):
        with self.assertRaises(ValueError):document('run','sentiment_stats',{},None)
        args=('run','sentiment_stats',{'count':10},None,('sentiment_stats','topic_stats'))
        self.assertEqual(document(*args),document(*args))
        with self.assertRaises(ValueError):document('run','arbitrary',{},None,args[-1])

    def test_disk_thresholds_and_minimum_free_do_not_change_baselines(self):
        with tempfile.TemporaryDirectory() as d,patch.object(policy,'ROOT',Path(d)):
            free=30*1024**3
            for name,delta in [('spark',9.8),('mongodb',10.8)]:
                p=Path(d)/f'infrastructure/runtime/{name}/baseline.json';p.parent.mkdir(parents=True)
                p.write_text(json.dumps({'DiskFreeBytes':free+int(delta*1024**3)}))
            before={p:p.read_bytes() for p in Path(d).rglob('baseline.json')}
            with patch.object(policy.shutil,'disk_usage',return_value=Mock(free=free)):self.assertEqual(policy.disk_guard(),free)
            with patch.object(policy.shutil,'disk_usage',return_value=Mock(free=free-int(.2*1024**3))):
                with self.assertRaises(RuntimeError):policy.disk_guard()
            with patch.object(policy.shutil,'disk_usage',return_value=Mock(free=11*1024**3)):
                with self.assertRaises(RuntimeError):policy.disk_guard()
            self.assertTrue(all(p.read_bytes()==v for p,v in before.items()))


if __name__=='__main__':unittest.main()
