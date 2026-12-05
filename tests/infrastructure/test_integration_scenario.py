"""Offline boundary/idempotence tests; these do not prove end-to-end execution."""
from copy import deepcopy
from pathlib import Path
import re
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'infrastructure/integration'))
from technical_pipeline import events, save_mongo, validate_run_id
from run_integration import required_mib


class ScenarioTests(unittest.TestCase):
    def test_six_events_match_the_requested_unique_counts_and_hashtags(self):
        rows = events('integration25-unit')
        self.assertEqual(len(rows), 6)
        unique = {row['event_id']: row for row in rows}
        self.assertEqual(len(unique), 5)
        tags = {}
        for row in unique.values():
            tag = re.search(r'#([A-Za-z]+)', row['text']).group(1)
            tags[tag] = tags.get(tag, 0) + 1
        self.assertEqual(tags, {'AI': 2, 'Morocco': 2, 'Football': 1})

    def test_untrusted_run_ids_cannot_escape_technical_paths(self):
        for value in ('../records', '', 'a/b', 'x;whoami', 'x'*41, 'id\n'):
            with self.subTest(value=value), self.assertRaises(ValueError):
                validate_run_id(value)

    def test_proxy_and_compass_caps_are_added_without_reducing_core_margin(self):
        extra = {'HostConfig': {'Memory': 64*1024**2},
                 'Config': {'Labels': {'com.docker.compose.service': 'mongodb-proxy'}}}
        self.assertEqual(required_mib([], False), (5120, 5120))
        self.assertEqual(required_mib([extra], True), (5184, 5696))

    def mongo_fixture(self):
        documents = {}

        class Collection:
            def find_one(self, query):
                return deepcopy(documents.get(query['_id']))

            def update_one(self, query, update, upsert):
                documents.setdefault(query['_id'], deepcopy(update['$setOnInsert']))

            def find(self, query):
                return [deepcopy(row) for row in documents.values() if row['run_id'] == query['run_id']]

        class Client:
            socialtrend_technical = SimpleNamespace(spark_records=Collection())

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

        values = [dict(run_id='unit', hashtag=tag, count=count)
                  for tag, count in [('AI', 2), ('Morocco', 2), ('Football', 1)]]
        return documents, SimpleNamespace(connect=lambda role: Client()), values

    def test_replayed_upserts_keep_three_documents(self):
        documents, module, values = self.mongo_fixture()
        with patch.dict(sys.modules, {'verify_dependencies': module}):
            self.assertEqual(save_mongo('unit', values), 3)
            before = deepcopy(documents)
            self.assertEqual(save_mongo('unit', values), 3)
            self.assertEqual(documents, before)

    def test_conflicting_existing_result_is_preserved(self):
        documents, module, values = self.mongo_fixture()
        documents['integration25:unit:AI'] = {'_id': 'integration25:unit:AI', 'count': 99}
        before = deepcopy(documents)
        with patch.dict(sys.modules, {'verify_dependencies': module}):
            with self.assertRaises(RuntimeError):
                save_mongo('unit', values)
        self.assertEqual(documents, before)


if __name__ == '__main__':
    unittest.main()
