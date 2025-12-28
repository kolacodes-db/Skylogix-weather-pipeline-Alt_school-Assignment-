db = db.getSiblingDB('skylogix');

db.createCollection('weather_raw');

db.weather_raw.createIndex({ "city": 1 });
db.weather_raw.createIndex({ "updatedAt": 1 });
db.weather_raw.createIndex({ "city": 1, "observed_at": 1 }, { unique: true });

print('MongoDB initialized for Skylogix');