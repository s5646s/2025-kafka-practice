# Flink Lab

This lab runs an Apache Flink cluster connected to the Kafka setup in `kafka-lab`. It includes a simple Java DataStream job built with Gradle.

## Prerequisites

Start the Kafka services and produce some messages using the tools in `kafka-lab`:

```bash
cd ../kafka-lab
docker-compose up -d
# run a producer from that directory to send test data
```

## Build and run

1. Build the job jar:
   ```bash
   ./gradlew shadowJar
   ```
2. Start the Flink cluster:
   ```bash
   docker-compose up -d
   ```
3. Submit the job which reads from the `user-signups` topic and prints each record:
   ```bash
   docker-compose exec jobmanager \
     flink run -c com.example.KafkaStreamJob /opt/flink/usrlib/flink-lab-*-all.jar
   ```
   The job connects to Kafka at `kafka:29092`.

## Files

- `docker-compose.yml` – Flink JobManager and TaskManager connected to the Kafka network.
- `src/main/java/com/example/KafkaStreamJob.java` – sample DataStream API job.
- `build.gradle` – Gradle configuration.