"""
Skylogix Real-Time Weather Streaming Pipeline
Simple version without external dependencies
"""

import requests
import sqlite3
import json
import time
import threading
from datetime import datetime, timedelta
from collections import deque
import schedule
import pandas as pd

class SkylogixWeatherStream:
    def __init__(self, api_key):
        self.api_key = api_key
        self.cities = [
            {"id": 1, "name": "Nairobi", "country": "KE"},
            {"id": 2, "name": "Lagos", "country": "NG"},
            {"id": 3, "name": "Accra", "country": "GH"},
            {"id": 4, "name": "Johannesburg", "country": "ZA"}
        ]
        
        # In-memory stream buffers
        self.weather_stream = deque(maxlen=1000)  # Last 1000 readings
        self.alerts_stream = deque(maxlen=100)    # Last 100 alerts
        
        # Initialize SQLite database
        self.init_database()
        
        # Start background threads
        self.running = True
        self.fetch_thread = threading.Thread(target=self.continuous_fetch)
        self.process_thread = threading.Thread(target=self.continuous_process)
        
    def init_database(self):
        """Initialize SQLite database for streaming"""
        self.conn = sqlite3.connect('skylogix_streaming.db', check_same_thread=False)
        cursor = self.conn.cursor()
        
        # Streaming table
        cursor.execute('''
        CREATE TABLE IF NOT EXISTS weather_stream (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            stream_id TEXT UNIQUE,
            city_id INTEGER,
            city_name TEXT,
            country TEXT,
            observed_at TIMESTAMP,
            timestamp TIMESTAMP,
            temperature REAL,
            feels_like REAL,
            humidity INTEGER,
            pressure INTEGER,
            wind_speed REAL,
            wind_deg INTEGER,
            clouds INTEGER,
            visibility INTEGER,
            rain_1h REAL DEFAULT 0,
            snow_1h REAL DEFAULT 0,
            weather_main TEXT,
            weather_desc TEXT,
            ingested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        ''')
        
        # Alerts table
        cursor.execute('''
        CREATE TABLE IF NOT EXISTS weather_alerts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            alert_type TEXT,
            severity TEXT,
            city_id INTEGER,
            city_name TEXT,
            message TEXT,
            threshold REAL,
            value REAL,
            timestamp TIMESTAMP,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        ''')
        
        # Real-time aggregates
        cursor.execute('''
        CREATE TABLE IF NOT EXISTS realtime_stats (
            city_id INTEGER,
            hour TIMESTAMP,
            avg_temp REAL,
            min_temp REAL,
            max_temp REAL,
            readings_count INTEGER,
            PRIMARY KEY (city_id, hour)
        )
        ''')
        
        # Create indexes
        cursor.execute('CREATE INDEX IF NOT EXISTS idx_stream_city_time ON weather_stream(city_id, timestamp)')
        cursor.execute('CREATE INDEX IF NOT EXISTS idx_alerts_time ON weather_alerts(timestamp)')
        
        self.conn.commit()
        print("✅ Database initialized")
    
    def fetch_city_weather(self, city):
        """Fetch weather data for a city"""
        try:
            url = "https://api.openweathermap.org/data/2.5/weather"
            params = {
                'q': f"{city['name']},{city['country']}",
                'appid': self.api_key,
                'units': 'metric'
            }
            
            response = requests.get(url, params=params, timeout=10)
            
            if response.status_code == 200:
                data = response.json()
                
                # Create stream message
                message = {
                    'stream_id': f"weather_{city['id']}_{int(time.time())}",
                    'city_id': city['id'],
                    'city_name': city['name'],
                    'country': city['country'],
                    'timestamp': datetime.now().isoformat(),
                    'observed_at': datetime.fromtimestamp(data['dt']).isoformat(),
                    'temperature': data['main']['temp'],
                    'feels_like': data['main']['feels_like'],
                    'humidity': data['main']['humidity'],
                    'pressure': data['main']['pressure'],
                    'wind_speed': data['wind']['speed'],
                    'wind_deg': data['wind']['deg'],
                    'clouds': data['clouds']['all'],
                    'visibility': data.get('visibility', 10000),
                    'weather_main': data['weather'][0]['main'],
                    'weather_desc': data['weather'][0]['description'],
                    'rain_1h': data.get('rain', {}).get('1h', 0),
                    'snow_1h': data.get('snow', {}).get('1h', 0),
                    'raw_data': json.dumps(data)
                }
                
                return message
            else:
                print(f"❌ API error for {city['name']}: {response.status_code}")
                return None
                
        except Exception as e:
            print(f"❌ Error fetching {city['name']}: {e}")
            return None
    
    def check_alerts(self, weather_data):
        """Check for weather alerts"""
        alerts = []
        
        # High wind alert
        if weather_data['wind_speed'] > 10:  # > 10 m/s
            alerts.append({
                'type': 'HIGH_WIND',
                'severity': 'WARNING',
                'message': f"High wind speed in {weather_data['city_name']}: {weather_data['wind_speed']} m/s",
                'threshold': 10,
                'value': weather_data['wind_speed']
            })
        
        # Heavy rain alert
        if weather_data.get('rain_1h', 0) > 5:  # > 5mm in 1 hour
            alerts.append({
                'type': 'HEAVY_RAIN',
                'severity': 'WARNING',
                'message': f"Heavy rain in {weather_data['city_name']}: {weather_data['rain_1h']} mm/h",
                'threshold': 5,
                'value': weather_data['rain_1h']
            })
        
        # Heat wave alert
        if weather_data['temperature'] > 35:  # > 35°C
            alerts.append({
                'type': 'HEAT_WAVE',
                'severity': 'DANGER',
                'message': f"Heat wave in {weather_data['city_name']}: {weather_data['temperature']}°C",
                'threshold': 35,
                'value': weather_data['temperature']
            })
        
        return alerts
    
    def store_in_database(self, weather_data):
        """Store weather data in SQLite"""
        try:
            cursor = self.conn.cursor()
            
            # Insert into stream table
            cursor.execute('''
            INSERT OR IGNORE INTO weather_stream 
            (stream_id, city_id, city_name, country, observed_at, timestamp,
             temperature, feels_like, humidity, pressure, wind_speed, wind_deg,
             clouds, visibility, rain_1h, snow_1h, weather_main, weather_desc)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ''', (
                weather_data['stream_id'],
                weather_data['city_id'],
                weather_data['city_name'],
                weather_data['country'],
                weather_data['observed_at'],
                weather_data['timestamp'],
                weather_data['temperature'],
                weather_data['feels_like'],
                weather_data['humidity'],
                weather_data['pressure'],
                weather_data['wind_speed'],
                weather_data['wind_deg'],
                weather_data['clouds'],
                weather_data['visibility'],
                weather_data.get('rain_1h', 0),
                weather_data.get('snow_1h', 0),
                weather_data['weather_main'],
                weather_data['weather_desc']
            ))
            
            self.conn.commit()
            
        except Exception as e:
            print(f"❌ Database error: {e}")
    
    def store_alerts(self, alerts, weather_data):
        """Store alerts in database"""
        try:
            cursor = self.conn.cursor()
            
            for alert in alerts:
                cursor.execute('''
                INSERT INTO weather_alerts 
                (alert_type, severity, city_id, city_name, message, threshold, value, timestamp)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ''', (
                    alert['type'],
                    alert['severity'],
                    weather_data['city_id'],
                    weather_data['city_name'],
                    alert['message'],
                    alert['threshold'],
                    alert['value'],
                    weather_data['timestamp']
                ))
            
            self.conn.commit()
            
        except Exception as e:
            print(f"❌ Alerts database error: {e}")
    
    def update_realtime_stats(self):
        """Update real-time statistics"""
        try:
            cursor = self.conn.cursor()
            
            # Calculate hourly stats for each city
            for city in self.cities:
                cursor.execute('''
                SELECT 
                    strftime('%Y-%m-%d %H:00:00', timestamp) as hour,
                    AVG(temperature) as avg_temp,
                    MIN(temperature) as min_temp,
                    MAX(temperature) as max_temp,
                    COUNT(*) as readings_count
                FROM weather_stream
                WHERE city_id = ? AND timestamp >= datetime('now', '-1 hour')
                GROUP BY strftime('%Y-%m-%d %H', timestamp)
                ''', (city['id'],))
                
                stats = cursor.fetchall()
                
                for hour, avg_temp, min_temp, max_temp, count in stats:
                    cursor.execute('''
                    INSERT OR REPLACE INTO realtime_stats 
                    (city_id, hour, avg_temp, min_temp, max_temp, readings_count)
                    VALUES (?, ?, ?, ?, ?, ?)
                    ''', (city['id'], hour, avg_temp, min_temp, max_temp, count))
            
            self.conn.commit()
            
        except Exception as e:
            print(f"❌ Stats update error: {e}")
    
    def fetch_cycle(self):
        """Fetch data for all cities once"""
        print(f"\n🌀 Fetch cycle started at {datetime.now().strftime('%H:%M:%S')}")
        
        for city in self.cities:
            weather_data = self.fetch_city_weather(city)
            
            if weather_data:
                # Add to in-memory stream
                self.weather_stream.append(weather_data)
                
                # Store in database
                self.store_in_database(weather_data)
                
                # Check for alerts
                alerts = self.check_alerts(weather_data)
                if alerts:
                    for alert in alerts:
                        self.alerts_stream.append(alert)
                    self.store_alerts(alerts, weather_data)
                
                print(f"  ✅ {city['name']}: {weather_data['temperature']}°C, {weather_data['weather_main']}")
        
        # Update stats
        self.update_realtime_stats()
        
        print(f"📊 Stream size: {len(self.weather_stream)} readings, {len(self.alerts_stream)} alerts")
    
    def continuous_fetch(self, interval_seconds=60):
        """Continuous fetching thread"""
        print(f"🚀 Starting continuous fetch (interval: {interval_seconds}s)")
        
        while self.running:
            try:
                self.fetch_cycle()
                
                # Sleep until next cycle
                for _ in range(interval_seconds):
                    if not self.running:
                        break
                    time.sleep(1)
                    
            except Exception as e:
                print(f"❌ Fetch cycle error: {e}")
                time.sleep(10)
    
    def continuous_process(self):
        """Continuous processing thread"""
        print("⚙️ Starting continuous processing")
        
        while self.running:
            try:
                # Process any pending data
                if self.weather_stream:
                    # Could add additional processing here
                    pass
                
                time.sleep(1)
                
            except Exception as e:
                print(f"❌ Processing error: {e}")
                time.sleep(5)
    
    def start_streaming(self):
        """Start the streaming pipeline"""
        print("\n" + "="*60)
        print("🌤️ SKYLOGIX REAL-TIME WEATHER STREAM")
        print("="*60)
        print(f"API Key: {self.api_key}")
        print(f"Cities: {[c['name'] for c in self.cities]}")
        print(f"Database: skylogix_streaming.db")
        print("="*60)
        
        # Start background threads
        self.fetch_thread.start()
        self.process_thread.start()
        
        print("\n📡 Streaming started! Press Ctrl+C to stop.")
        print("\nLive Updates:")
        print("-" * 50)
    
    def stop_streaming(self):
        """Stop the streaming pipeline"""
        print("\n🛑 Stopping streaming...")
        self.running = False
        
        # Wait for threads to finish
        self.fetch_thread.join(timeout=5)
        self.process_thread.join(timeout=5)
        
        # Close database
        self.conn.close()
        print("✅ Streaming stopped")
    
    def get_live_dashboard(self):
        """Generate live dashboard data"""
        try:
            cursor = self.conn.cursor()
            
            # Get latest readings
            cursor.execute('''
            SELECT city_name, temperature, weather_main, humidity, wind_speed, timestamp
            FROM weather_stream
            WHERE timestamp = (
                SELECT MAX(timestamp) 
                FROM weather_stream ws2 
                WHERE ws2.city_id = weather_stream.city_id
            )
            ORDER BY city_name
            ''')
            
            latest = cursor.fetchall()
            
            # Get recent alerts
            cursor.execute('''
            SELECT city_name, alert_type, message, timestamp
            FROM weather_alerts
            ORDER BY timestamp DESC
            LIMIT 5
            ''')
            
            alerts = cursor.fetchall()
            
            # Get hourly stats
            cursor.execute('''
            SELECT city_id, hour, avg_temp, readings_count
            FROM realtime_stats
            WHERE hour >= datetime('now', '-6 hours')
            ORDER BY hour DESC
            ''')
            
            stats = cursor.fetchall()
            
            return {
                'latest_readings': latest,
                'recent_alerts': alerts,
                'hourly_stats': stats,
                'stream_size': len(self.weather_stream),
                'alerts_size': len(self.alerts_stream)
            }
            
        except Exception as e:
            print(f"❌ Dashboard error: {e}")
            return {}
    
    def print_live_updates(self):
        """Print live updates to console"""
        dashboard = self.get_live_dashboard()
        
        print(f"\n📊 LIVE UPDATE - {datetime.now().strftime('%H:%M:%S')}")
        print("-" * 50)
        
        if dashboard['latest_readings']:
            print("🌍 CURRENT CONDITIONS:")
            for city, temp, condition, humidity, wind, timestamp in dashboard['latest_readings']:
                print(f"  {city}: {temp}°C, {condition}")
                print(f"     Humidity: {humidity}%, Wind: {wind} m/s")
        
        if dashboard['recent_alerts']:
            print("\n🚨 RECENT ALERTS:")
            for city, alert_type, message, timestamp in dashboard['recent_alerts']:
                print(f"  ⚠️ {city}: {message}")
        
        print(f"\n📈 STATS: Stream: {dashboard['stream_size']}, Alerts: {dashboard['alerts_size']}")
        print("-" * 50)

def main():
    """Main function"""
    # Your API key
    API_KEY = "e563d30dd50bb0dbab69799cd48bb34f"
    
    # Create streaming pipeline
    stream = SkylogixWeatherStream(API_KEY)
    
    try:
        # Start streaming
        stream.start_streaming()
        
        # Print periodic updates
        update_count = 0
        while stream.running:
            time.sleep(30)  # Print update every 30 seconds
            update_count += 1
            
            if update_count % 2 == 0:  # Every minute
                stream.print_live_updates()
            
            # Show stats every 5 minutes
            if update_count % 10 == 0:
                print("\n📋 5-MINUTE SUMMARY:")
                dashboard = stream.get_live_dashboard()
                print(f"   Total readings in DB: {dashboard.get('stream_size', 0)}")
                print(f"   Total alerts in DB: {len(dashboard.get('recent_alerts', []))}")
                print(f"   Cities monitored: {len(stream.cities)}")
                
    except KeyboardInterrupt:
        print("\n\n👋 User interrupted")
    finally:
        stream.stop_streaming()
        
        # Final summary
        print("\n" + "="*60)
        print("📊 FINAL STREAMING SUMMARY")
        print("="*60)
        
        # Connect to database for final stats
        try:
            conn = sqlite3.connect('skylogix_streaming.db')
            cursor = conn.cursor()
            
            cursor.execute('SELECT COUNT(*) FROM weather_stream')
            total_readings = cursor.fetchone()[0]
            
            cursor.execute('SELECT COUNT(*) FROM weather_alerts')
            total_alerts = cursor.fetchone()[0]
            
            cursor.execute('SELECT COUNT(DISTINCT city_id) FROM weather_stream')
            cities_with_data = cursor.fetchone()[0]
            
            print(f"Total readings collected: {total_readings}")
            print(f"Total alerts generated: {total_alerts}")
            print(f"Cities with data: {cities_with_data}")
            print(f"Database file: skylogix_streaming.db")
            
            conn.close()
            
        except Exception as e:
            print(f"Final stats error: {e}")
        
        print("="*60)

if __name__ == "__main__":
    main()