// Idempotent creation of collections + indexes for logs_analytics DB.
const dbName = 'logs_analytics';
const targetDb = db.getSiblingDB(dbName);

const names = targetDb.getCollectionNames();
if (!names.includes('ip_sessions')) {
  targetDb.createCollection('ip_sessions');
  print('created collection ip_sessions');
} else {
  print('collection ip_sessions already exists');
}
if (!names.includes('endpoint_patterns')) {
  targetDb.createCollection('endpoint_patterns');
  print('created collection endpoint_patterns');
} else {
  print('collection endpoint_patterns already exists');
}

targetDb.ip_sessions.createIndex({ ip: 1, window_start: -1 }, { name: 'ip_window_desc' });
targetDb.endpoint_patterns.createIndex({ endpoint: 1, hour: -1 }, { name: 'endpoint_hour_desc' });
print('indexes ensured');
