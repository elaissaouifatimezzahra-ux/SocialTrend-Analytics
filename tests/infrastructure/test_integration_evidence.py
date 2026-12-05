"""Reject corrupted cross-group evidence and protect unstarted view containers."""
from copy import deepcopy
import hashlib
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'infrastructure/integration'))
from technical_pipeline import events,canonical
from validate_groups import validate
from view_results import Viewer


class EvidenceTests(unittest.TestCase):
    def fixture(self):
        run='unit'
        values=[dict(run_id=run,hashtag=t,count=n) for t,n in [('AI',2),('Morocco',2),('Football',1)]]
        digest=hashlib.sha256(canonical(values).encode()).hexdigest()
        producer=dict(run_id=run,status='acknowledged',produced=6,
             starting_offsets={'socialtrend.test.integration25':{'0':0,'1':0}},end_offsets={'0':4,'1':2})
        a=dict(received=6,before=events(run),after=events(run))
        initial=dict(status='PASS',run_id=run,query_id='query-1',query_stopped=True,checkpoint='/technical/checkpoint',
             checkpoint_files={'offsets/0':'v1\n{}\n'+json.dumps({'socialtrend.test.integration25':{'0':4,'1':2}})},
             batches=[dict(received=6,unique=5,duplicates_removed=1,values=values,sha256=digest,parquet='/technical/parquet')])
        resume=deepcopy(initial)
        mongo=dict(status='PASS',run_id=run,values=deepcopy(values),sha256=digest,
             mongo_documents_after_replayed_upserts=3,checkpoint_preserved=True,mongodb_previous_values=[3,5,7,11],
             schema={'fields':[{'name':n,'type':t} for n,t in [('run_id','string'),('hashtag','string'),('count','long')]]})
        return [producer,a,initial,resume,mongo]

    def test_complete_consistent_evidence_passes_without_claiming_simultaneity(self):
        result=validate(*self.fixture())
        self.assertEqual(result['status'],'PASS')
        self.assertEqual(result['simultaneous_four_technologies'],'NOT_EXECUTED')

    def test_corrupted_mongo_aggregate_is_rejected(self):
        data=self.fixture();data[-1]['values'][0]['count']=99
        with self.assertRaises(AssertionError): validate(*data)

    def test_changed_resume_offset_is_rejected(self):
        data=self.fixture()
        data[3]['checkpoint_files']['offsets/0']='v1\n{}\n'+json.dumps({'socialtrend.test.integration25':{'0':3,'1':2}})
        with self.assertRaises(AssertionError): validate(*data)

    def test_view_refusal_cannot_stop_preexisting_unstarted_targets(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);p=root/'groups/unit-c/result.json';p.parent.mkdir(parents=True)
            p.write_text(json.dumps(dict(group='c',run_id='unit',status='PASS',containers={'mongodb-lite':'retained-mongo'})))
            with patch('view_results.normal.RUNTIME',root),patch('run_lite.RUNTIME',root):
                viewer=Viewer('unit','mongo',0,3,False)
                self.assertEqual(viewer.names,{})
                with patch('view_results.install_dependencies.disk_guard',side_effect=RuntimeError('Refused')):
                    with patch('view_results.subprocess.run') as command,patch('sys.stdout',new=io.StringIO()):
                        self.assertFalse(viewer.run())
                    command.assert_not_called()
                self.assertEqual(viewer.names,{})


if __name__=='__main__': unittest.main()
