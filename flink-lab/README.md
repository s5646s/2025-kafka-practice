# Flink Lab: Kafka Integration Test

이 디렉터리는 기존 Kafka 테스트 환경에 Apache Flink 1.18을 추가하여 간단한 데이터 처리 흐름을 실습하기 위한 구성입니다.

## 구성 내용

- **docker-compose.yml**: Kafka 클러스터와 Flink JobManager/TaskManager 컨테이너를 동시에 실행합니다.
- **job/flink_kafka_job.py**: `user-signups` 토픽의 메시지를 JSON으로 파싱하여 `processed_at` 필드를 추가한 뒤 `user-signups-processed` 토픽으로 내보내는 예제 PyFlink 작업입니다.

## 사용 방법

1. 기존 `kafka-lab` 환경이 준비되어 있다면 동일한 디렉터리에서 다음 명령으로 모든 서비스를 실행합니다.
   ```bash
   docker-compose -f kafka-lab/docker-compose.yml -f flink-lab/docker-compose.yml up -d
   ```
   포트
   - Kafka UI: http://localhost:8080
   - Schema Registry: http://localhost:8081
   - Flink Web UI: http://localhost:8082

2. Flink 작업 실행
   ```bash
   docker exec -it jobmanager \
     flink run -py /opt/flink/job/flink_kafka_job.py
   ```
   위 명령은 PyFlink 스크립트를 실행하여 Kafka로부터 메시지를 읽고 `processed_at` 필드를 추가한 후 `user-signups-processed` 토픽으로 내보냅니다.

3. 실행 중인 서비스 종료
   ```bash
   docker-compose -f kafka-lab/docker-compose.yml -f flink-lab/docker-compose.yml down
   ```

Flink 1.18 기능을 시험해보고 Kafka와의 연동 방식을 익히는 데에 활용할 수 있습니다.
