# Weather Streaming Project with Kafka

This project streams real-time weather data from the OpenWeatherMap API (or simulated weather if the API is unavailable) using Apache Kafka and stores the data in PostgreSQL.

---

## 1. Start ZooKeeper

```bash
cd E:\bigData\kafka

.\bin\windows\zookeeper-server-start.bat .\config\zookeeper.properties
```

---

## 2. Start Kafka Server

```bash
cd E:\bigData\kafka

.\bin\windows\kafka-server-start.bat .\config\server.properties
```

---

## 3. Create the Kafka Topic

```bash
.\bin\windows\kafka-topics.bat ^
--create ^
--topic weather_topic ^
--bootstrap-server localhost:9092 ^
--partitions 1 ^
--replication-factor 1
```

---

## 4. Verify the Topic

```bash
.\bin\windows\kafka-topics.bat --list --bootstrap-server localhost:9092
```

Expected output:

```text
weather_topic
```

---

## 5. Start PostgreSQL

Make sure PostgreSQL is running and that the database already exists.

Database configuration:

- Database: `weatherdb`
- User: `coin_user`
- Password: `coin_pass`
- Host: `localhost`
- Port: `6432`

---

## 6. Configure Environment Variables

Create a `.env` file in the project root:

```env
API_TOKEN=YOUR_OPENWEATHER_API_KEY
```

---

## 7. Run the Producer

```bash
python producer/weather_producer.py
```

The producer fetches weather information every 5 seconds and publishes it to the `weather_topic`.

If the API is unavailable, it automatically switches to simulated weather data.

---

## 8. Run the Consumer

Open another terminal:

```bash
python consumer/weather_consumer.py
```

The consumer receives weather messages from Kafka and stores them in PostgreSQL.

---

## 9. Verify Stored Data

Connect to PostgreSQL and run:

```sql
SELECT * FROM weather_data;
```

---

## Project Flow

```
OpenWeatherMap API
        │
        ▼
Weather Producer
        │
        ▼
     Kafka Topic
   (weather_topic)
        │
        ▼
Weather Consumer
        │
        ▼
   PostgreSQL
 (weather_data)
```