"""
Skylogix Real-time Monitoring Dashboard
Run in separate terminal to monitor the stream
"""

import sqlite3
import pandas as pd
from datetime import datetime, timedelta
import time
import os

def clear_screen():
    """Clear terminal screen"""
    os.system('cls' if os.name == 'nt' else 'clear')

def display_dashboard():
    """Display real-time dashboard"""
    try:
        conn = sqlite3.connect('skylogix_streaming.db')
        
        while True:
            clear_screen()
            
            print("\n" + "="*70)
            print("🌤️ SKYLOGIX REAL-TIME WEATHER DASHBOARD")
            print("="*70)
            print(f"Last updated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
            print("="*70)
            
            # Latest readings
            df_latest = pd.read_sql_query('''
            SELECT 
                city_name as City,
                ROUND(temperature, 1) as Temp,
                weather_main as Condition,
                humidity as Humidity,
                ROUND(wind_speed, 1) as Wind,
                strftime('%H:%M', timestamp) as Time
            FROM weather_stream
            WHERE timestamp = (
                SELECT MAX(timestamp) 
                FROM weather_stream ws2 
                WHERE ws2.city_id = weather_stream.city_id
            )
            ORDER BY city_name
            ''', conn)
            
            print("\n🌍 CURRENT CONDITIONS:")
            print(df_latest.to_string(index=False))
            
            # Recent alerts
            df_alerts = pd.read_sql_query('''
            SELECT 
                city_name as City,
                alert_type as Type,
                message as Alert,
                strftime('%H:%M', timestamp) as Time
            FROM weather_alerts
            WHERE timestamp >= datetime('now', '-1 hour')
            ORDER BY timestamp DESC
            LIMIT 5
            ''', conn)
            
            if not df_alerts.empty:
                print("\n🚨 RECENT ALERTS (Last Hour):")
                print(df_alerts.to_string(index=False))
            else:
                print("\n✅ No recent alerts")
            
            # Statistics
            df_stats = pd.read_sql_query('''
            SELECT 
                city_name as City,
                COUNT(*) as Readings,
                ROUND(AVG(temperature), 1) as AvgTemp,
                ROUND(MIN(temperature), 1) as MinTemp,
                ROUND(MAX(temperature), 1) as MaxTemp
            FROM weather_stream
            WHERE timestamp >= datetime('now', '-1 hour')
            GROUP BY city_name
            ORDER BY city_name
            ''', conn)
            
            if not df_stats.empty:
                print("\n📈 HOURLY STATISTICS:")
                print(df_stats.to_string(index=False))
            
            # System stats
            cursor = conn.cursor()
            cursor.execute('SELECT COUNT(*) FROM weather_stream')
            total_readings = cursor.fetchone()[0]
            
            cursor.execute('SELECT COUNT(*) FROM weather_alerts')
            total_alerts = cursor.fetchone()[0]
            
            print("\n" + "="*70)
            print(f"📊 SYSTEM STATS: Readings: {total_readings} | Alerts: {total_alerts}")
            print("="*70)
            print("\n🔄 Auto-refreshing every 10 seconds... (Press Ctrl+C to exit)")
            
            time.sleep(10)
            
    except KeyboardInterrupt:
        print("\n\n👋 Dashboard closed")
    except Exception as e:
        print(f"\nDashboard error: {e}")
    finally:
        if 'conn' in locals():
            conn.close()

if __name__ == "__main__":
    display_dashboard()