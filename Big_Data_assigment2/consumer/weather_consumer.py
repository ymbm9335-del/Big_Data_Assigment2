import os
import sys
import json
import time

import psycopg2
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

# Import Config

sys.path.append(
    os.path.abspath(
        os.path.join(os.path.dirname(__file__), "..", "config")
    )
)

import config

# JSON Deserializer

def json_deserializer(message):
    if message is None:
        return None

    try:
        return json.loads(message.decode("utf-8"))
    except Exception as e:
        print(f"JSON Error: {e}")
        return None


# ==========================================
# Kafka Connection
# ==========================================

def create_consumer():

    while True:

        try:

            consumer = KafkaConsumer(

                config.TOPIC_NAME,

                bootstrap_servers=config.BROKER_ADDRESS,

                group_id="weather-group",

                auto_offset_reset="latest",

                enable_auto_commit=True,

                value_deserializer=json_deserializer

            )

            print("Connected to Kafka.")
            return consumer

        except NoBrokersAvailable:

            print("Kafka unavailable... retrying in 5 seconds.")
            time.sleep(5)


def connect_database():

    while True:

        try:

            connection = psycopg2.connect(**config.DB_CONFIG)

            connection.autocommit = False

            print("Connected to PostgreSQL.")

            return connection

        except Exception as e:

            print(f"Database Error: {e}")

            time.sleep(5)


consumer = create_consumer()

conn = connect_database()

cur = conn.cursor()


cur.execute("""

CREATE TABLE IF NOT EXISTS weather_data (

    id SERIAL PRIMARY KEY,

    city TEXT,

    temperature NUMERIC,

    humidity INTEGER,

    pressure INTEGER,

    weather TEXT,

    wind_speed NUMERIC,

    recorded_at TIMESTAMP

);

""")

conn.commit()

print("=" * 60)
print("Weather Consumer Started")
print("=" * 60)


try:

    for message in consumer:

        data = message.value

        if data is None:
            continue

        try:

            cur.execute(

                """

                INSERT INTO weather_data
                (
                    city,
                    temperature,
                    humidity,
                    pressure,
                    weather,
                    wind_speed,
                    recorded_at
                )

                VALUES
                (
                    %s,
                    %s,
                    %s,
                    %s,
                    %s,
                    %s,
                    %s
                );

                """,

                (

                    data["city"],
                    data["temperature"],
                    data["humidity"],
                    data["pressure"],
                    data["weather"],
                    data["wind_speed"],
                    data["recorded_at"]

                )

            )

            conn.commit()

            print("-" * 40)
            print("Weather Saved Successfully")
            print("City :", data["city"])
            print("Temp :", data["temperature"], "°C")
            print("Humidity :", data["humidity"], "%")
            print("Pressure :", data["pressure"])
            print("Weather :", data["weather"])
            print("Wind :", data["wind_speed"], "m/s")
            print("-" * 40)

        except Exception as e:

            conn.rollback()

            print(f"Insert Error: {e}")

except KeyboardInterrupt:

    print("\nConsumer stopped.")

finally:

    try:
        cur.close()
        conn.close()
        consumer.close()
    except:
        pass

    print("Connections Closed.")