// Invoked only for new storage by the pinned official entrypoint.
const fs = require('fs');
const crypto = require('crypto');
const admin = db.getSiblingDB('admin');
if (admin.version() !== '8.0.38') throw new Error('Unexpected MongoDB version');
const collections = ['trends', 'hashtag_stats', 'sentiment_stats', 'topic_stats',
  'hourly_metrics', 'daily_metrics', 'alerts', 'pipeline_metrics', 'reports'];
const resources = collections.map(collection => ({db: 'socialtrend_db', collection}));
resources.push({db: 'socialtrend_technical', collection: 'records'},
  {db: 'socialtrend_technical', collection: 'spark_records'});
for (const [role, actions] of [
  ['socialtrend_analytics_writer', ['find', 'insert', 'update']],
  ['socialtrend_api_reader', ['find', 'listIndexes']]
]) {
  const privileges = resources.map(resource => ({resource, actions}));
  // Compass needs collection names; this grants metadata, not document access.
  for (const database of ['socialtrend_db', 'socialtrend_technical']) {
    privileges.push({resource: {db: database, collection: ''}, actions: ['listCollections']});
  }
  admin.createRole({role, privileges, roles: []});
}
for (const [identity, role] of [
  ['writer', 'socialtrend_analytics_writer'], ['reader', 'socialtrend_api_reader']
]) {
  const password = fs.readFileSync(`/run/secrets/mongodb_${identity}_password`, 'utf8').trim();
  if (!/^[A-Za-z0-9_-]{43}$/.test(password)) throw new Error('Invalid local credential format');
  admin.createUser({user: `socialtrend_${identity}`, pwd: password,
    roles: [{role, db: 'admin'}], mechanisms: ['SCRAM-SHA-256']});
}
// No business collection or business schema is created at this stage.
db.getSiblingDB('socialtrend_db').createCollection('_infrastructure_meta');
db.getSiblingDB('socialtrend_db').getCollection('_infrastructure_meta').insertOne({
  _id: 'socialtrend-a-mongodb-v1', generation: crypto.randomUUID(), initializedAt: new Date()
});
const technical = db.getSiblingDB('socialtrend_technical');
technical.createCollection('records', {validator: {$jsonSchema: {
  bsonType: 'object', required: ['_id', 'run_id', 'event_id', 'observed_at', 'category', 'value'],
  additionalProperties: false, properties: {
    _id: {bsonType: 'string'}, run_id: {bsonType: 'string'}, event_id: {bsonType: 'string'},
    observed_at: {bsonType: 'date'}, category: {enum: ['alpha', 'beta']},
    value: {bsonType: 'int', minimum: 0}
  }
}}, validationLevel: 'strict', validationAction: 'error'});
technical.records.createIndex({event_id: 1}, {unique: true, name: 'technical_event_unique'});
technical.records.createIndex({observed_at: -1}, {name: 'technical_observed_at'});
technical.createCollection('spark_records');
technical.spark_records.createIndex({test_id: 1}, {unique: true, name: 'technical_spark_unique'});
fs.writeFileSync('/data/db/.socialtrend-storage-ready', 'socialtrend-a-mongodb-v1\n', {mode: 0o600});
print('SocialTrend MongoDB initialization completed; no credentials logged.');
