# Flink Lab

Reproducible environment for trying Apache Flink 1.20 locally.

## Prerequisites
- JDK 17
- Docker Desktop
- `nc` (netcat)

## Quick Start
```bash
make up
make build
# in another terminal
nc -lk 9999
# back to project terminal
make submit-ds
# visit http://localhost:8081
```

## Table API
### Option A: run the application
```bash
./gradlew :jobs:tableapi:shadowJar
flink run -c com.example.tableapi.SimpleTableQuery jobs/tableapi/build/libs/tableapi-all.jar
```

### Option B: SQL Client
```bash
make sql
# inside the client
Flink SQL> SOURCE /opt/flink/sql/tableapi_init.sql;
```

## Make Targets
- `make up`: start Flink mini cluster
- `make down`: stop cluster and remove volumes
- `make build`: build shaded jars
- `make submit-ds`: submit DataStream job to cluster
- `make sql`: open SQL Client
- `make tail`: tail JobManager logs

## Mapping to Documentation
- Local installation: cluster startup/shutdown and UI
- DataStream: `SocketWordCount` example
- Table API: CSV table query via Table API or SQL Client

## Troubleshooting
- Port conflicts: ensure 8081 is free
- `host.docker.internal` issues on Linux: replace with actual host IP
- Java version errors: ensure JDK 17 is in use
