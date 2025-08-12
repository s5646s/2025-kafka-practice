# Flink Lab

이 실습은 `kafka-lab`의 Kafka 설정에 연결된 Apache Flink 클러스터를 실행합니다. Gradle로 빌드된 간단한 Java DataStream 작업이 포함되어 있습니다.

## 코드 분석

### KafkaStreamJob.java

`src/main/java/com/example/flink/KafkaStreamJob.java` 파일은 다음과 같은 기능을 수행합니다:
- Kafka의 'user-signups' 토픽에서 Avro 형식의 메시지를 읽습니다.
- Confluent Schema Registry를 사용하여 Avro 스키마를 관리합니다.
- 읽은 메시지를 문자열로 변환하여 출력합니다.

```java
// 주요 코드 구조
env.fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka Avro Source")
   .map(event -> String.format(
        "User: %s, Email: %s, Timestamp: %d",
        event.getUserId(), event.getEmail(), event.getTimestamp().toEpochMilli()))
   .print();
```

## 사전 준비

### 1. Kafka 환경 시작

`kafka-lab`의 Kafka 서비스를 시작하고 테스트 메시지를 생성합니다:

```bash
# kafka-lab 디렉토리로 이동
cd ../kafka-lab

# Docker Compose로 Kafka 환경 시작
docker-compose up -d

# 토픽 생성
bash cli/topic-commands.sh

# 가상 환경 활성화 (필요한 경우)
source kafka_venv/bin/activate

# Producer 실행하여 테스트 데이터 생성
python producer/producer.py
```

## 빌드 및 실행

1. JAR 파일 빌드:
   ```bash
   ./gradlew shadowJar
   ```

2. Flink 클러스터 시작:
   ```bash
   docker-compose up -d
   ```

3. `user-signups` 토픽에서 레코드를 읽고 출력하는 작업 제출:
   ```bash
   docker-compose exec jobmanager \
     flink run -c com.example.flink.KafkaStreamJob /opt/flink/usrlib/flink-lab-all.jar
   ```
   이 작업은 `kafka:29092`에서 Kafka에 연결합니다.

4. 작업 상태 및 결과 확인:
   - JobManager의 웹 UI(http://localhost:8082)에서 작업 상태를 확인할 수 있습니다.
   - 작업 로그는 다음 명령으로 확인할 수 있습니다:
     ```bash
     docker-compose logs -f jobmanager
     ```

## 다른 Flink 작업 예제

프로젝트에는 다음과 같은 추가 Flink 작업 예제가 있습니다:

### 1. KafkaStreamJobFilterMap.java

필터링과 매핑 작업을 수행하는 예제입니다:
- 'example.com' 도메인의 이메일만 필터링합니다.
- 사용자 ID와 이메일을 대문자로 변환합니다.

```bash
docker-compose exec jobmanager \
  flink run -c com.example.flink.KafkaStreamJobFilterMap /opt/flink/usrlib/flink-lab-all.jar
```

### 2. KafkaStreamJobWindow.java

이벤트 시간 기반 텀블링 윈도우를 사용하는 예제입니다:
- 10초 단위로 이벤트를 집계합니다.
- 윈도우 내 이벤트 수를 계산합니다.

```bash
docker-compose exec jobmanager \
  flink run -c com.example.flink.KafkaStreamJobWindow /opt/flink/usrlib/flink-lab-all.jar
```

### 3. KafkaStreamJobSlidingWindow.java

이벤트 시간 기반 슬라이딩 윈도우를 사용하는 예제입니다:
- 10초 크기의 윈도우를 5초마다 슬라이딩합니다.
- 윈도우 내 이벤트 수를 계산합니다.

```bash
docker-compose exec jobmanager \
  flink run -c com.example.flink.KafkaStreamJobSlidingWindow /opt/flink/usrlib/flink-lab-all.jar
```

## 주의사항

1. **네트워크 설정**: Flink 클러스터는 `kafka-lab_default` 네트워크를 사용하여 Kafka와 통신합니다.
2. **코드와 설정 불일치**: build.gradle의 mainClass는 'com.example.KafkaStreamJob'으로 설정되어 있지만, 실제 클래스는 'com.example.flink.KafkaStreamJob'입니다. 작업 제출 시 정확한 클래스 이름을 지정해야 합니다.
3. **호스트 이름**: Java 코드에서는 Kafka 브로커와 Schema Registry에 접근하기 위해 'localhost'를 사용하지만, Docker 환경에서는 'kafka:29092'와 같은 컨테이너 이름을 사용해야 합니다.

## 파일 구조

- `docker-compose.yml` – Kafka 네트워크에 연결된 Flink JobManager와 TaskManager.
- `src/main/java/com/example/flink/KafkaStreamJob.java` – 기본 DataStream API 작업.
- `src/main/java/com/example/flink/KafkaStreamJobFilterMap.java` – 필터링 및 매핑 예제.
- `src/main/java/com/example/flink/KafkaStreamJobWindow.java` – 텀블링 윈도우 예제.
- `src/main/java/com/example/flink/KafkaStreamJobSlidingWindow.java` – 슬라이딩 윈도우 예제.
- `build.gradle` – Gradle 설정.
- `src/main/avro/UserSignupEvent.avsc` – Avro 스키마 정의.
