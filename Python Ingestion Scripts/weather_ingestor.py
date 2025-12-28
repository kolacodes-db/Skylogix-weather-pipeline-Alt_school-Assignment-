import os
import requests
import pymongo
from datetime import datetime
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
API_KEY = os.getenv('OPENWEATHER_API_KEY', 'e563d30dd50bb0dbab69799cd48bb34f')
MONGO_URI = os.getenv('MONGO_URI', 'mongodb://admin:admin123@mongodb:27017/')
DATABASE_NAME = 'skylogix'
COLLECTION_NAME = 'weather_raw'

# Target cities for Skylogix operations
CITIES = [
    {"name": "Nairobi", "country": "KE"},
    {"name": "Lagos", "country": "NG"},
    {"name": "Accra", "country": "GH"},
    {"name": "Johannesburg", "country": "ZA"}
]

def get_weather_data(city_name, country_code):
    """Fetch weather data from OpenWeatherMap API"""
    try:
        url = "https://api.openweathermap.org/data/2.5/weather"
        params = {
            'q': f'{city_name},{country_code}',
            'appid': API_KEY,
            'units': 'metric'
        }
        
        response = requests.get(url, params=params, timeout=10)
        response.raise_for_status()
        
        return response.json()
    except requests.exceptions.RequestException as e:
        logger.error(f"API error for {city_name}: {e}")
        return None
    except Exception as e:
        logger.error(f"Unexpected error for {city_name}: {e}")
        return None

def create_document_key(data, city_name):
    """Create a unique key for MongoDB document"""
    if data and 'dt' in data:
        return f"{city_name.lower()}_{data['dt']}"
    return f"{city_name.lower()}_{int(datetime.now().timestamp())}"

def upsert_to_mongodb(data, city_name, country_code):
    """Upsert weather data into MongoDB"""
    try:
        client = pymongo.MongoClient(MONGO_URI)
        db = client[DATABASE_NAME]
        collection = db[COLLECTION_NAME]
        
        if not data:
            logger.warning(f"No data for {city_name}")
            return False
        
        # Prepare document
        document = {
            '_id': create_document_key(data, city_name),
            'city': city_name,
            'country': country_code,
            'raw_data': data,
            'observed_at': datetime.fromtimestamp(data['dt']),
            'updatedAt': datetime.now()
        }
        
        # Upsert document
        result = collection.update_one(
            {'_id': document['_id']},
            {'$set': document},
            upsert=True
        )
        
        if result.upserted_id:
            logger.info(f"Inserted new record for {city_name}")
        else:
            logger.info(f"Updated existing record for {city_name}")
        
        client.close()
        return True
        
    except pymongo.errors.PyMongoError as e:
        logger.error(f"MongoDB error for {city_name}: {e}")
        return False

def main():
    """Main function to fetch and store weather data"""
    logger.info("Starting weather data ingestion")
    
    success_count = 0
    for city_info in CITIES:
        city_name = city_info["name"]
        country_code = city_info["country"]
        
        logger.info(f"Fetching data for {city_name}, {country_code}")
        
        # Get weather data
        weather_data = get_weather_data(city_name, country_code)
        
        # Store in MongoDB
        if weather_data:
            if upsert_to_mongodb(weather_data, city_name, country_code):
                success_count += 1
    
    logger.info(f"Completed: {success_count}/{len(CITIES)} cities processed")
    return success_count

if __name__ == "__main__":
    main()