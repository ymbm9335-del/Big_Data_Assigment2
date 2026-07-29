import json
import time
import random
import requests
from kafka import KafkaProducer
import sys
import os
from datetime import datetime

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import config

CITY_NAME = config.CITY_NAME
API_KEY = config.API_KEY
TOPIC_NAME = config.TOPIC_NAME

print("Connecting to Kafka...")

try:
    producer = KafkaProducer(
        bootstrap_servers=config.BROKER_ADDRESS,
        value_serializer=lambda data: json.dumps(data).encode("utf-8")
    )
    print("Connected to Kafka Successfully.")
except Exception as e:
    print(f"Kafka Error: {e}")
    exit()

# Real Weather

def get_real_weather():

    if not API_KEY:
        return None

    url = (
        f"https://api.openweathermap.org/data/2.5/weather?"
        f"q={CITY_NAME}&appid={API_KEY}&units=metric"
    )

    try:

        response = requests.get(url, timeout=5)

        if response.status_code == 200:

            weather = response.json()

            return {
                "city": weather["name"],
                "temperature": weather["main"]["temp"],
                "humidity": weather["main"]["humidity"],
                "pressure": weather["main"]["pressure"],
                "weather": weather["weather"][0]["description"],
                "wind_speed": weather["wind"]["speed"],
                "recorded_at": datetime.utcnow().isoformat()
            }

    except Exception:
        pass

    return None

# Fake Weather

def get_fake_weather():

    return {

        "city": CITY_NAME,

        "temperature": round(random.uniform(20, 30), 2),

        "humidity": random.randint(30, 70),

        "pressure": random.randint(1005, 1020),

        "weather": random.choice(
            [
                "Clear",
                "Cloudy",
                "Sunny",
                "Rain",
                "Windy"
            ]
        ),

        "wind_speed": round(random.uniform(1, 8), 2),

        "recorded_at": datetime.utcnow().isoformat()

    }

# Send Messages

simulation = False

while True:

    if simulation:

        data = get_fake_weather()

    else:

        data = get_real_weather()

        if data is None:

            print("API unavailable, switching to simulation.")

            simulation = True

            data = get_fake_weather()

    producer.send(TOPIC_NAME, data)

    producer.flush()

    print("=" * 40)
    print("Weather Sent Successfully")
    print(f"City : {data['city']}")
    print(f"Temp : {data['temperature']} °C")
    print(f"Humidity : {data['humidity']} %")
    print(f"Weather : {data['weather']}")
    print("=" * 40)

    time.sleep(5)