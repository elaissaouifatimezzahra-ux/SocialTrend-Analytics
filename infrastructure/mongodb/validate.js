// Real infrastructure checks against isolated synthetic collections only.
load('/opt/socialtrend-mongodb/connection.js');
const crypto = require('crypto');
const check = require('assert').strict;
const run = process.env.SOCIALTREND_MONGO_TEST_RUN;
if (!/^[a-zA-Z0-9-]{1,50}$/.test(run || '')) throw new Error('Unique technical run ID required');
const adminClient = connectRole('admin');
const admin = adminClient.getDB('admin');
const writer = connectRole('writer').getDB('socialtrend_technical');
const reader = connectRole('reader').getDB('socialtrend_technical');
const anonymous = new Mongo('mongodb://127.0.0.1:27017/?directConnection=true').getDB('socialtrend_technical');
function denied(action) {
  let rejected = false;
  try { const result = action(); rejected = result?.ok === 0 && result.code === 13; }
  catch (error) { rejected = error.code === 13; }
  check(rejected, 'Expected Unauthorized (13)');
}
function rejectedWith(code, action) {
  let rejected = false;
  try { action(); } catch (error) { rejected = error.code === code; }
  check(rejected, `Expected rejection code ${code}`);
}
const args = admin.runCommand({getCmdLineOpts: 1}).parsed;
const status = admin.serverStatus();
check.deepEqual(admin.version(), '8.0.38');
check.deepEqual(status.storageEngine.name, 'wiredTiger');
check.deepEqual(args.security.authorization, 'enabled');
check.deepEqual(args.storage.wiredTiger.engineConfig.cacheSizeGB, 0.256);
const cache = status.wiredTiger.cache['maximum bytes configured'];
check(cache >= 0.25 * 1024**3 && cache <= 0.257 * 1024**3);
const docs = [2, 3, 5].map((value, index) => ({
  _id: `${run}:${index}`, run_id: run, event_id: `${run}:${index}`,
  observed_at: new Date(`2026-12-05T00:00:0${index}Z`),
  category: index === 1 ? 'beta' : 'alpha', value: NumberInt(value)
}));
check.deepEqual(writer.records.countDocuments({run_id: run}), 0, 'Do not overwrite an earlier technical run');
for (const doc of docs) writer.records.insertOne(doc);
let actual = reader.records.find({run_id: run}).sort({_id: 1}).toArray();
check.deepEqual(EJSON.stringify(actual), EJSON.stringify(docs));
denied(() => anonymous.records.findOne({_id: docs[0]._id}));
denied(() => anonymous.records.insertOne({...docs[0], _id: `${run}:anonymous`}));
denied(() => anonymous.records.updateOne({_id: docs[0]._id}, {$set: {value: NumberInt(99)}}));
denied(() => anonymous.records.deleteOne({_id: docs[0]._id}));
denied(() => reader.records.insertOne({...docs[0], _id: `${run}:readonly`}));
denied(() => reader.records.updateOne({_id: docs[0]._id}, {$set: {value: NumberInt(99)}}));
denied(() => reader.records.deleteOne({_id: docs[0]._id}));
denied(() => writer.getSiblingDB('admin').runCommand({usersInfo: 1}));
denied(() => writer.getSiblingDB('unapproved_database').records.insertOne({x: 1}));
check.deepEqual(writer.records.updateOne({_id: docs[0]._id, run_id: run}, {$set: {value: NumberInt(7)}}).modifiedCount, 1);
const upsert = {...docs[1], _id: `${run}:3`, event_id: `${run}:3`, value: NumberInt(11)};
check.deepEqual(writer.records.updateOne({_id: upsert._id}, {$setOnInsert: upsert}, {upsert: true}).upsertedCount, 1);
const repeated = writer.records.updateOne({_id: upsert._id}, {$setOnInsert: upsert}, {upsert: true});
check.deepEqual(repeated.upsertedCount, 0);
check.deepEqual(repeated.modifiedCount, 0);
rejectedWith(11000, () => writer.records.insertOne({...docs[0], _id: `${run}:duplicate`}));
rejectedWith(121, () => writer.records.insertOne({...docs[0], _id: `${run}:invalid`, event_id: `${run}:invalid`, value: 'wrong-type'}));
const groups = reader.records.aggregate([{$match: {run_id: run}},
  {$group: {_id: '$category', total: {$sum: '$value'}}}, {$sort: {_id: 1}}]).toArray();
check.deepEqual(EJSON.stringify(groups), EJSON.stringify([{_id: 'alpha', total: 12}, {_id: 'beta', total: 14}]));
const indices = reader.records.getIndexes();
check(indices.some(index => index.name === 'technical_event_unique' && index.unique));
check(indices.some(index => index.name === 'technical_observed_at'));
const plan = reader.records.find({observed_at: {$gte: new Date('2026-01-01')}})
  .hint('technical_observed_at').explain();
check(EJSON.stringify(plan).includes('IXSCAN'));
actual = reader.records.find({run_id: run}).sort({_id: 1}).toArray();
check.deepEqual(actual.length, 4);
const users = admin.runCommand({usersInfo: ['socialtrend_admin', 'socialtrend_writer', 'socialtrend_reader'].map(user => ({user, db: 'admin'})),
  showCredentials: true}).users.map(user => ({user: user.user, userId: user.userId,
    roles: user.roles, credentialFingerprint: crypto.createHash('sha256').update(EJSON.stringify(user.credentials)).digest('hex')}));
check.deepEqual(users.length, 3);
const identity = adminClient.getDB('socialtrend_db').getCollection('_infrastructure_meta')
  .findOne({_id: 'socialtrend-a-mongodb-v1'});
check(identity.generation);
const proof = {status: 'PASS', run_id: run, version: admin.version(), engine: status.storageEngine.name,
  configured_cache_gb: args.storage.wiredTiger.engineConfig.cacheSizeGB, effective_cache_bytes: cache,
  unauthorized_rejections: 9, records: actual, indexes: indices, aggregate: groups, users, identity,
  documents_sha256: crypto.createHash('sha256').update(EJSON.stringify(actual)).digest('hex')};
print('SOCIALTREND_MONGODB_RESULT ' + EJSON.stringify(proof));
