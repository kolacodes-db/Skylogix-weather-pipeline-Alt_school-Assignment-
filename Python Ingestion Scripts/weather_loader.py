import os
import psycopg2
import pymongo
from datetime import datetime, timedelta
from dotenv import load_dotenv
import logging

# Load environment variables
load_dotenv('/app/config/.env')

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Configuration
MONGO_URI = os.getenv('MONGO_URI', 'mongodb://admin:admin123@mongodb:27017/')
POSTGRES_URI = os.getenv('POSTGRES_URI', 'postgresql://airflow:airflow@postgres:5432/weather_analytics')

def extract_weather_data(raw_doc):
    """Extract and transform weather data from raw JSON"""
    try:
        data = raw_doc.get('raw_data', {})
        
        # Extract main weather data
        main_data = data.get('main', {})
        wind_data = data.get('wind', {})
        clouds_data = data.get('clouds', {})
        rain_data = data.get('rain', {})
        snow_data = data.get('snow', {})
        
        # Get weather conditions
        weather_list = data.get('weather', [{}])
        weather_info = weather_list[0] if weather_list else {}
        
        # Get coordinates
        coord_data = data.get('coord', {})
        
        # Transform to analytics format
        transformed = {
            'city': raw_doc.get('city'),
            'country': raw_doc.get('country'),
            'observed_at': raw_doc.get('observed_at'),
            'lat': coord_data.get('lat'),
            'lon': coord_data.get('lon'),
            'temp_c': main_data.get('temp'),
            'feels_like_c': main_data.get('feels_like'),
            'pressure_hpa': main_data.get('pressure'),
            'humidity_pct': main_data.get('humidity'),
            'wind_speed_ms': wind_data.get('speed'),
            'wind_deg': wind_data.get('deg'),
            'cloud_pct': clouds_data.get('all'),
            'visibility_m': data.get('visibility'),
            'rain_1h_mm': rain_data.get('1h', 0.0),
            'snow_1h_mm': snow_data.get('1h', 0.0),
            'condition_main': weather_info.get('main'),
            'condition_description': weather_info.get('description')
        }
        
        return transformed
        
    except Exception as e:
        logger.error(f"Error transforming data: {e}")
        return None

def get_new_mongo_records(last_run_time):
    """Get new records from MongoDB since last run"""
    try:
        client = pymongo.MongoClient(MONGO_URI)
        db = client['skylogix']
        collection = db['weather_raw']
        
        # Query for new records
        query = {'updatedAt': {'$gt': last_run_time}}
        records = list(collection.find(query).sort('observed_at', 1))
        
        client.close()
        return records
        
    except pymongo.errors.PyMongoError as e:
        logger.error(f"MongoDB query error: {e}")
        return []

def load_to_postgresql(weather_records):
    """Load transformed data into PostgreSQL"""
    try:
        conn = psycopg2.connect(POSTGRES_URI)
        cursor = conn.cursor()
        
        insert_count = 0
        update_count = 0
        
        for record in weather_records:
            transformed = extract_weather_data(record)
            if not transformed:
                continue
            
            # Check if record exists
            check_query = """
            SELECT id FROM weather_readings 
            WHERE city = %s AND observed_at = %s
            """
            
            cursor.execute(check_query, (transformed['city'], transformed['observed_at']))
            exists = cursor.fetchone()
            
            if exists:
                # Update existing record
                update_query = """
                UPDATE weather_readings SET
                    lat = %s, lon = %s, temp_c = %s, feels_like_c = %s,
                    pressure_hpa = %s, humidity_pct = %s, wind_speed_ms = %s,
                    wind_deg = %s, cloud_pct = %s, visibility_m = %s,
                    rain_1h_mm = %s, snow_1h_mm = %s, condition_main = %s,
                    condition_description = %s
                WHERE city = %s AND observed_at = %s
                """
                
                cursor.execute(update_query, (
                    transformed['lat'], transformed['lon'], transformed['temp_c'],
                    transformed['feels_like_c'], transformed['pressure_hpa'],
                    transformed['humidity_pct'], transformed['wind_speed_ms'],
                    transformed['wind_deg'], transformed['cloud_pct'],
                    transformed['visibility_m'], transformed['rain_1h_mm'],
                    transformed['snow_1h_mm'], transformed['condition_main'],
                    transformed['condition_description'],
                    transformed['city'], transformed['observed_at']
                ))
                update_count += 1
            else:
                # Insert new record
                insert_query = """
                INSERT INTO weather_readings 
                (city, country, observed_at, lat, lon, temp_c, feels_like_c,
                 pressure_hpa, humidity_pct, wind_speed_ms, wind_deg, cloud_pct,
                 visibility_m, rain_1h_mm, snow_1h_mm, condition_main,
                 condition_description, ingested_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP)
                """
                
                cursor.execute(insert_query, (
                    transformed['city'], transformed['country'],
                    transformed['observed_at'], transformed['lat'],
                    transformed['lon'], transformed['temp_c'],
                    transformed['feels_like_c'], transformed['pressure_hpa'],
                    transformed['humidity_pct'], transformed['wind_speed_ms'],
                    transformed['wind_deg'], transformed['cloud_pct'],
                    transformed['visibility_m'], transformed['rain_1h_mm'],
                    transformed['snow_1h_mm'], transformed['condition_main'],
                    transformed['condition_description']
                ))
                insert_count += 1
        
        conn.commit()
        cursor.close()
        conn.close()
        
        logger.info(f"PostgreSQL load complete: {insert_count} inserted, {update_count} updated")
        return insert_count + update_count
        
    except psycopg2.Error as e:
        logger.error(f"PostgreSQL error: {e}")
        return 0

def main(last_run_time):
    """Main function to transform and load data"""
    logger.info(f"Starting data load from MongoDB to PostgreSQL since {last_run_time}")
    
    # Get new records from MongoDB
    mongo_records = get_new_mongo_records(last_run_time)
    logger.info(f"Found {len(mongo_records)} new records in MongoDB")
    
    if not mongo_records:
        logger.info("No new records to process")
        return 0
    
    # Load to PostgreSQL
    processed_count = load_to_postgresql(mongo_records)
    
    logger.info(f"Completed: {processed_count} records processed")
    return processed_count

if __name__ == "__main__":
    # Default to last hour if no time specified
    default_time = datetime.now() - timedelta(hours=1)
    main(default_time)