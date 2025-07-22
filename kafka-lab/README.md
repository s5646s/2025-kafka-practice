# 2주차 실습 프로젝트: Kafka 기반 메시지 파이프라인 구축

## 목표
이 실습 프로젝트는 Kafka 로컬 클러스터를 구성하고, Avro 기반 메시지를 생산(Produce)하고 소비(Consume)하는 기본 파이프라인을 구축하는 것을 목표로 합니다. 이를 통해 Kafka의 핵심 개념(Partition, Delivery Semantics, Schema Registry 등)을 실습하고 이해할 수 있습니다.

## 프로젝트 구조
```
kafka-lab/
├── docker-compose.yml       # Kafka, Zookeeper, Schema Registry, Kafka UI 구성
├── avro/
│   └── user-signup-event.avsc # Avro 스키마 정의
├── producer/
│   └── producer.py          # Kafka Producer 예제
├── consumer/
│   └── consumer.py          # Kafka Consumer 예제
├── cli/
│   └── topic-commands.sh    # CLI 명령어 스크립트 모음
└── README.md                # 실습 가이드
```

## 사용법

### 1. Kafka 클러스터 시작
아래 명령어를 사용하여 Docker Compose로 Kafka 클러스터를 시작합니다.
```bash
docker-compose up -d
```
- **Kafka UI:** http://localhost:8080 에서 클러스터 상태를 확인할 수 있습니다.
- **Schema Registry:** http://localhost:8081 에서 스키마를 관리할 수 있습니다.

### 2. 토픽 생성 및 확인
`cli/topic-commands.sh` 스크립트를 실행하여 `user-signups` 토픽을 생성하고 상태를 확인합니다.
```bash
bash cli/topic-commands.sh
```

### 3. Producer 실행
새 터미널을 열고 아래 명령어를 실행하여 메시지 생산을 시작합니다. `producer.py`는 2초마다 새로운 사용자 가입 이벤트를 생성하여 Kafka 토픽으로 전송합니다.
```bash
python producer/producer.py
```
> **참고:** `producer.py`는 `avro/user-signup-event.avsc` 파일을 참조하므로, `kafka-lab` 디렉토리의 루트에서 실행해야 합니다.

### 4. Consumer 실행
다른 터미널을 열고 아래 명령어를 실행하여 메시지 소비를 시작합니다. `consumer.py`는 `user-signups` 토픽의 메시지를 구독하여 콘솔에 출력합니다.
```bash
python consumer/consumer.py
```
> **참고:** `consumer.py` 또한 `kafka-lab` 디렉토리의 루트에서 실행해야 합니다.

## 실습 시나리오 요약

### 시나리오 1: 파티션과 컨슈머 그룹
- `consumer.py`를 여러 터미널에서 실행하여 컨슈머 그룹 내에서 파티션이 어떻게 분배되는지 관찰합니다.
- Kafka UI에서 각 컨슈머가 어떤 파티션에 할당되었는지 확인합니다.

### 시나리오 2: Delivery Semantics (acks 설정)
- `producer/producer.py` 파일에서 `acks` 설정을 변경하며 메시지 전달 보장 수준을 실험합니다.
  - `acks=1` (기본값): Leader에만 쓰기 성공 시 응답.
  - `acks=all` (또는 `-1`): 모든 ISR(In-Sync Replica)에 쓰기 성공 시 응답. 가장 높은 보장 수준.
  - `acks=0`: 응답을 기다리지 않음. 가장 빠른 속도지만 메시지 유실 가능성 있음.
- 각 설정에 따라 Broker 중단 시나리오(예: `docker-compose stop kafka`)를 시뮬레이션하고 메시지 유실 여부를 확인합니다.

### 시나리오 3: Avro 스키마 관리
- **스키마 등록:** Producer가 처음 실행될 때 `user-signup-event.avsc` 스키마가 자동으로 Schema Registry에 등록됩니다. Kafka UI 또는 Schema Registry API를 통해 등록된 스키마를 확인합니다.
- **스키마 변경:** `avro/user-signup-event.avsc` 파일에 새로운 필드(예: `{"name": "username", "type": ["null", "string"], "default": null}`)를 추가하고, Producer와 Consumer를 재시작하여 스키마 진화(Schema Evolution)가 어떻게 동작하는지 확인합니다.

## 클러스터 종료
실습이 끝나면 아래 명령어로 클러스터를 종료합니다.
```bash
docker-compose down
```
