import os
from dotenv import load_dotenv

load_dotenv()


API_KEY = os.getenv("API_TOKEN")
CITY_NAME = "Hadrmout"

KAFKA_BROKERS = (
    "192.168.8.156",
    "192.168.8.156",
    "192.168.8.156",
)

KAFKA_TOPIC = "weather_topic"

POSTGRES_CONFIG = {
    "host": "localhost",
    "port": 6432,
    "dbname": "weatherdb",
    "user": "coin_user",
    "password": "coin_pass",
}