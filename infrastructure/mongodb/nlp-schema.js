load('/opt/socialtrend-mongodb/connection.js');
const database=connectRole('admin').getDB('socialtrend_db');
for(const name of ['sentiment_stats','topic_stats']) {
  if(!database.getCollectionNames().includes(name)) database.createCollection(name);
  database.getCollection(name).createIndex({run_id:1},{name:'nlp_run'});
  database.getCollection(name).createIndex({expires_at:1},{name:'nlp_expiry',expireAfterSeconds:0});
}
print(JSON.stringify({status:'PASS',collections:2}));
