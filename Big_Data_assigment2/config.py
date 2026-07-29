import os
from dotenv import load_dotenv

load_dotenv()

BROKER_ADDRESS = ["localhost:9092"]
TOPIC_NAME = "weather_topic"

API_KEY = os.getenv("API_TOKEN")
CITY_NAME = "Hadrmout"

DB_CONFIG = {
    "dbname": "weatherdb",
    "user": "coin_user",
    "password": "coin_pass",
    "host": "localhost",
    "port": 6432
}
