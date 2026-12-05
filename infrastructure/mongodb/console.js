load('/opt/socialtrend-mongodb/connection.js');
const role = process.env.SOCIALTREND_MONGO_ROLE || 'reader';
db = connectRole(role).getDB('socialtrend_technical');
print(`Authenticated as socialtrend_${role}; technical database selected.`);
