try {
  load('/opt/socialtrend-mongodb/connection.js');
  const client = connectRole('reader');
  client.getDB('socialtrend_technical').records.findOne({});
  quit(0);
} catch (_) {
  print('MongoDB authenticated read healthcheck failed');
  quit(1);
}
