// Read-only persistence evidence; no init, index creation or document updates.
load('/opt/socialtrend-mongodb/connection.js');
const crypto = require('crypto');
const client = connectRole('admin');
const admin = client.getDB('admin');
const run = process.env.SOCIALTREND_MONGO_TEST_RUN;
if (!/^[a-zA-Z0-9-]{1,50}$/.test(run || '')) throw new Error('Technical run ID required');
const technical = client.getDB('socialtrend_technical');
const records = technical.records.find({run_id: run}).sort({_id: 1}).toArray();
const users = admin.runCommand({usersInfo: ['socialtrend_admin', 'socialtrend_writer', 'socialtrend_reader'].map(user => ({user, db: 'admin'})),
  showCredentials: true}).users.map(user => ({user: user.user, userId: user.userId, roles: user.roles,
    credentialFingerprint: crypto.createHash('sha256').update(EJSON.stringify(user.credentials)).digest('hex')}));
const result = {records, indexes: technical.records.getIndexes(), users,
  identity: client.getDB('socialtrend_db').getCollection('_infrastructure_meta').findOne({_id: 'socialtrend-a-mongodb-v1'}),
  documents_sha256: crypto.createHash('sha256').update(EJSON.stringify(records)).digest('hex')};
print('SOCIALTREND_MONGODB_SNAPSHOT ' + EJSON.stringify(result));
