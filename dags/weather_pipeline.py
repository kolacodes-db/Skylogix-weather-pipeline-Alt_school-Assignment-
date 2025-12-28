import requests
import json
from datetime import datetime
import os

API_KEY = "e563d30dd50bb0dbab69799cd48bb34f"
CITIES = ["Nairobi,KE", "Lagos,NG", "Accra,GH", "Johannesburg,ZA"]

def collect_weather():
    results = []
    
    for city in CITIES:
        try:
            url = f"https://api.openweathermap.org/data/2.5/weather?q={city}&appid={API_KEY}&units=metric"
            response = requests.get(url, timeout=10)
            
            if response.status_code == 200:
                data = response.json()
                results.append({
                    "city": city.split(",")[0],
                    "country": city.split(",")[1],
                    "timestamp": datetime.now().isoformat(),
                    "temperature": data["main"]["temp"],
                    "feels_like": data["main"]["feels_like"],
                    "humidity": data["main"]["humidity"],
                    "weather": data["weather"][0]["main"],
                    "description": data["weather"][0]["description"],
                    "wind_speed": data["wind"]["speed"]
                })
                print(f"✓ {city}: {data['main']['temp']}°C, {data['weather'][0]['main']}")
            else:
                print(f"✗ {city}: API Error {response.status_code}")
                
        except Exception as e:
            print(f"✗ {city}: {e}")
    
    # Save to JSON file
    filename = f"weather_data_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    with open(filename, 'w') as f:
        json.dump(results, f, indent=2)
    
    print(f"\nData saved to: {filename}")
    print(f"Total records: {len(results)}")
    
    return results

if __name__ == "__main__":
    print("Skylogix Weather Data Collection")
    print("="*50)
    collect_weather()