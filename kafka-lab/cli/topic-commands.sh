#!/bin/bash

# Kafka 컨테이너 내에서 실행할 명령어들

# 1. user-signups 토픽 생성 (파티션 3개)
docker-compose exec kafka kafka-topics --create \
  --topic user-signups \
  --partitions 3 \
  --replication-factor 1 \
  --bootstrap-server kafka:29092

echo "Created topic 'user-signups' with 3 partitions."

# 2. 생성된 토픽 목록 확인
docker-compose exec kafka kafka-topics --list \
  --bootstrap-server kafka:29092

# 3. user-signups 토픽 상세 정보 확인
docker-compose exec kafka kafka-topics --describe \
  --topic user-signups \
  --bootstrap-server kafka:29092
