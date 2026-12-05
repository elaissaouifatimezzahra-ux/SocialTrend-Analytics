"""Check authorized wheel imports and least-privilege connectivity; never write records."""
import json
from pathlib import Path
import sys

import bson
import dns
import pymongo
from pymongo import MongoClient


def connect(role):
    if role not in ('writer', 'reader'):
        raise ValueError('Only technical writer/reader credentials are permitted')
    password = Path(f'/run/secrets/mongodb_{role}_password').read_text().strip()
    return MongoClient(host='mongodb', port=27017, username=f'socialtrend_{role}',
                       password=password, authSource='admin', authMechanism='SCRAM-SHA-256',
                       directConnection=True, retryWrites=False, maxPoolSize=2,
                       serverSelectionTimeoutMS=5000, connectTimeoutMS=5000,
                       socketTimeoutMS=5000, w=1, journal=True)


def main():
    assert sys.version.split()[0] == '3.11.18'
    assert pymongo.version == '4.20.2' and dns.__version__ == '2.9.2'
    assert bson.has_c(), 'Expected verified CPython Linux wheel extension'
    result = {'python': sys.version.split()[0], 'pymongo': pymongo.version,
              'dnspython': dns.__version__, 'bson_c_extension': bson.has_c(),
              'writes_performed': False, 'authenticated': []}
    for role in ('writer', 'reader'):
        with connect(role) as client:
            assert client.admin.command('ping')['ok'] == 1
            # Force authenticated collection access, not only an unauthenticated ping.
            collection = client.socialtrend_technical.spark_records
            collection.find_one({}, {'_id': 1})
            result['authenticated'].append(role)
            if role == 'reader':
                indexes = list(collection.list_indexes())
                assert any(x.get('name') == 'technical_spark_unique' and x.get('unique') for x in indexes)
                result['unique_technical_index'] = True
    print(json.dumps(result, sort_keys=True))


if __name__ == '__main__':
    main()
