import requests

def get_weather(api_key=None, city_name="Hadrmout"):
    """جلب بيانات الطقس (درجة الحرارة والرطوبة)"""
    
    # احداثيات مدينة صنعاء (يمكن تغييرها لأي مدينة)
    latitude = 15.3547
    longitude = 44.2066
    
    url = f"https://api.open-meteo.com/v1/forecast?latitude={latitude}&longitude={longitude}&current=temperature_2m,relative_humidity_2m"
    
    try:
        response = requests.get(url, timeout=10)
        if response.status_code == 200:
            data = response.json()
            current = data.get("current", {})
            
            return {
                "city": city_name,
                "temp": current.get("temperature_2m"),
                "humidity": current.get("relative_humidity_2m"),
                "source": "open-meteo"
            }
        else:
            print("Failed to fetch weather data:", response.status_code)
            return None
            
    except Exception as e:
        print("Error fetching weather data:", e)
        return None