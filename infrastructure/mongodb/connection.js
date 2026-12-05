// Credentials are read inside the container, never placed in command arguments.
const fs = require('fs');
function connectRole(role = 'reader', host = '127.0.0.1', port = 27017) {
  if (!['admin', 'writer', 'reader'].includes(role)) throw new Error('Unknown local role');
  const client = new Mongo(`mongodb://${host}:${port}/?directConnection=true&retryWrites=false`);
  const password = fs.readFileSync(`/run/secrets/mongodb_${role}_password`, 'utf8').trim();
  const result = client.getDB('admin').auth(`socialtrend_${role}`, password);
  if (!(result === 1 || result.ok === 1)) throw new Error('Authentication failed');
  return client;
}
