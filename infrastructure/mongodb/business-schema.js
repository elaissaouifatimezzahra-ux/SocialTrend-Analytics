// Explicit phase-5 migration. Never modifies technical collections, users or roles.
load('/opt/socialtrend-mongodb/connection.js');
const business = connectRole('admin').getDB('socialtrend_db');
const names = ['trends', 'hashtag_stats', 'hourly_metrics', 'daily_metrics', 'alerts', 'pipeline_metrics'];
for (const name of names) {
  if (!business.getCollectionNames().includes(name)) {
    business.createCollection(name, {validator: {$jsonSchema: {bsonType: 'object',
      required: ['_id', 'run_id', 'schema_version', 'expires_at'], properties: {
        _id: {bsonType: 'string'}, run_id: {bsonType: 'string'},
        schema_version: {enum: ['1.0']}, expires_at: {bsonType: 'date'}
      }}}, validationLevel: 'strict', validationAction: 'error'});
  }
  const c=business.getCollection(name);
  c.createIndex({run_id: 1}, {name: 'business_run'});
  c.createIndex({period: -1}, {name: 'business_period'});
  c.createIndex({expires_at: 1}, {name: 'business_expiry', expireAfterSeconds: 0});
  if (name === 'hashtag_stats' || name === 'trends') {
    c.createIndex({run_id: 1, hashtag: 1}, {name: 'business_run_hashtag'});
  }
}
print(JSON.stringify({status:'PASS', business_collections:names.length, technical_unchanged:true}));
