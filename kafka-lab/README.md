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

## 사전 준비 사항

### 1. Docker 및 Docker Compose 설치
이 실습을 위해서는 Docker와 Docker Compose가 필요합니다.

#### macOS
```bash
# Homebrew를 통한 설치
brew install docker docker-compose

# Docker Desktop 실행 확인
open -a Docker
```

#### Linux (Ubuntu/Debian)
```bash
# Docker 설치
sudo apt-get update
sudo apt-get install docker.io

# Docker Compose 설치
sudo apt-get install docker-compose

# Docker 서비스 시작
sudo systemctl start docker
sudo systemctl enable docker
```

#### Windows
- [Docker Desktop for Windows](https://www.docker.com/products/docker-desktop) 설치

### 2. Python 환경 설정

#### Python 버전 요구 사항
- Python 3.8 이상 권장

#### 가상 환경 설정
```bash
# 가상 환경 생성
python3 -m venv kafka_venv

# 가상 환경 활성화 (macOS/Linux)
source kafka_venv/bin/activate

# 가상 환경 활성화 (Windows)
kafka_venv\Scripts\activate
```

#### 필요한 패키지 설치
```bash
# 기본 패키지 설치
pip install "confluent-kafka[avro]" attrs

# 또는 개별 패키지 설치
pip install confluent-kafka avro-python3 fastavro requests attrs
```

### 3. 시스템 요구 사항
- 최소 4GB RAM
- 최소 10GB 디스크 공간
- 인터넷 연결 (Docker 이미지 다운로드용)

## 사용법

### 1. Kafka 클러스터 시작
아래 명령어를 사용하여 Docker Compose로 Kafka 클러스터를 시작합니다.
```bash
# kafka-lab 디렉토리로 이동
cd kafka-lab

# Docker Compose 실행
docker-compose up -d
```

#### Docker Compose 구성 설명
- **Zookeeper**: Kafka 클러스터의 메타데이터 관리 (포트: 2181)
- **Kafka**: 메시지 브로커 (포트: 9092)
- **Schema Registry**: Avro 스키마 관리 (포트: 8081)
- **Kafka UI**: 클러스터 모니터링 웹 인터페이스 (포트: 8080)

#### 서비스 접근
- **Kafka UI:** http://localhost:8080 에서 클러스터 상태를 확인할 수 있습니다.
- **Schema Registry:** http://localhost:8081 에서 스키마를 관리할 수 있습니다.

### 2. 토픽 생성 및 확인
`cli/topic-commands.sh` 스크립트를 실행하여 `user-signups` 토픽을 생성하고 상태를 확인합니다.
```bash
bash cli/topic-commands.sh
```

#### 스크립트 동작 설명
이 스크립트는 다음 작업을 수행합니다:
1. `user-signups` 토픽을 3개의 파티션으로 생성
2. 생성된 토픽 목록 확인
3. `user-signups` 토픽의 상세 정보 확인

#### 수동으로 토픽 생성하기
```bash
# 토픽 생성
docker-compose exec kafka kafka-topics --create \
  --topic user-signups \
  --partitions 3 \
  --replication-factor 1 \
  --bootstrap-server kafka:29092

# 토픽 목록 확인
docker-compose exec kafka kafka-topics --list \
  --bootstrap-server kafka:29092

# 토픽 상세 정보 확인
docker-compose exec kafka kafka-topics --describe \
  --topic user-signups \
  --bootstrap-server kafka:29092
```

### 3. Producer 실행
새 터미널을 열고 아래 명령어를 실행하여 메시지 생산을 시작합니다. `producer.py`는 2초마다 새로운 사용자 가입 이벤트를 생성하여 Kafka 토픽으로 전송합니다.

```bash
# kafka-lab 디렉토리로 이동
cd kafka-lab

# 가상 환경 활성화 (이미 활성화되어 있지 않은 경우)
source kafka_venv/bin/activate  # macOS/Linux
# 또는
# kafka_venv\Scripts\activate  # Windows

# Producer 실행
python producer/producer.py
```

> **참고:** `producer.py`는 `avro/user-signup-event.avsc` 파일을 참조하므로, `kafka-lab` 디렉토리의 루트에서 실행해야 합니다.

#### Producer 코드 설명
`producer.py`는 다음과 같은 작업을 수행합니다:
- Avro 스키마 파일을 로드
- Schema Registry에 연결하여 스키마 등록
- Kafka 브로커에 연결
- 2초마다 새로운 사용자 가입 이벤트 생성 및 전송

### 4. Consumer 실행
다른 터미널을 열고 아래 명령어를 실행하여 메시지 소비를 시작합니다. `consumer.py`는 `user-signups` 토픽의 메시지를 구독하여 콘솔에 출력합니다.

```bash
# kafka-lab 디렉토리로 이동
cd kafka-lab

# 가상 환경 활성화 (이미 활성화되어 있지 않은 경우)
source kafka_venv/bin/activate  # macOS/Linux
# 또는
# kafka_venv\Scripts\activate  # Windows

# Consumer 실행
python consumer/consumer.py
```

> **참고:** `consumer.py` 또한 `kafka-lab` 디렉토리의 루트에서 실행해야 합니다.

#### Consumer 코드 설명
`consumer.py`는 다음과 같은 작업을 수행합니다:
- Schema Registry에 연결하여 스키마 조회
- Kafka 브로커에 연결
- `user-signups` 토픽 구독
- 메시지 수신 및 콘솔에 출력

## 실습 시나리오 요약

### 시나리오 1: 파티션과 컨슈머 그룹
- `consumer.py`를 여러 터미널에서 실행하여 컨슈머 그룹 내에서 파티션이 어떻게 분배되는지 관찰합니다.
- Kafka UI에서 각 컨슈머가 어떤 파티션에 할당되었는지 확인합니다.

#### 실습 단계
1. 첫 번째 터미널에서 Consumer 실행:
   ```bash
   python consumer/consumer.py
   ```

2. 두 번째 터미널에서 또 다른 Consumer 실행:
   ```bash
   python consumer/consumer.py
   ```

3. 세 번째 터미널에서 또 다른 Consumer 실행:
   ```bash
   python consumer/consumer.py
   ```

4. Kafka UI(http://localhost:8080)에서 Consumer 그룹 정보 확인:
   - Topics > user-signups > Consumers 탭 확인
   - 각 Consumer가 어떤 파티션을 담당하는지 확인

5. 네 번째 Consumer를 추가로 실행하고 변화 관찰:
   ```bash
   python consumer/consumer.py
   ```

### 시나리오 2: Delivery Semantics (acks 설정)
- `producer/producer.py` 파일에서 `acks` 설정을 변경하며 메시지 전달 보장 수준을 실험합니다.
  - `acks=1` (기본값): Leader에만 쓰기 성공 시 응답.
  - `acks=all` (또는 `-1`): 모든 ISR(In-Sync Replica)에 쓰기 성공 시 응답. 가장 높은 보장 수준.
  - `acks=0`: 응답을 기다리지 않음. 가장 빠른 속도지만 메시지 유실 가능성 있음.
- 각 설정에 따라 Broker 중단 시나리오(예: `docker-compose stop kafka`)를 시뮬레이션하고 메시지 유실 여부를 확인합니다.

#### 실습 단계
1. `producer.py` 파일에서 `acks` 설정 변경:
   ```python
   producer_conf = {
       'bootstrap.servers': 'localhost:9092',
       'value.serializer': avro_serializer,
       'acks': 'all'  # 'all', '1', 또는 '0'으로 변경
   }
   ```

2. Producer 실행:
   ```bash
   python producer/producer.py
   ```

3. 별도 터미널에서 Consumer 실행:
   ```bash
   python consumer/consumer.py
   ```

4. Broker 중단 시뮬레이션:
   ```bash
   docker-compose stop kafka
   ```

5. 메시지 전송 상태 관찰 후 Broker 재시작:
   ```bash
   docker-compose start kafka
   ```

6. 다른 `acks` 설정으로 반복 실험

### 시나리오 3: Avro 스키마 관리
- **스키마 등록:** Producer가 처음 실행될 때 `user-signup-event.avsc` 스키마가 자동으로 Schema Registry에 등록됩니다. Kafka UI 또는 Schema Registry API를 통해 등록된 스키마를 확인합니다.
- **스키마 변경:** `avro/user-signup-event.avsc` 파일에 새로운 필드(예: `{"name": "username", "type": ["null", "string"], "default": null}`)를 추가하고, Producer와 Consumer를 재시작하여 스키마 진화(Schema Evolution)가 어떻게 동작하는지 확인합니다.

#### 실습 단계
1. Schema Registry에 등록된 스키마 확인:
   - Kafka UI(http://localhost:8080)에서 Schema Registry 탭 확인
   - 또는 API로 직접 확인:
     ```bash
     curl -X GET http://localhost:8081/subjects/user-signups-value/versions/latest
     ```

2. 스키마 변경:
   ```bash
   # avro/user-signup-event.avsc 파일 편집
   # 다음 필드 추가:
   # {"name": "username", "type": ["null", "string"], "default": null}
   ```

3. Producer 코드 수정:
   ```python
   message = {
       'user_id': user_id,
       'email': email,
       'timestamp': int(time.time() * 1000),
       'username': f'user_{user_id[:6]}'  # 새 필드 추가
   }
   ```

4. Producer와 Consumer 재시작 후 동작 확인

## 문제 해결 가이드

### 1. Docker 관련 문제

#### Docker 컨테이너가 시작되지 않는 경우
```bash
# 컨테이너 상태 확인
docker-compose ps

# 로그 확인
docker-compose logs

# 특정 서비스 로그 확인
docker-compose logs kafka
docker-compose logs schema-registry
```

#### 포트 충돌 문제
다른 애플리케이션이 이미 필요한 포트(8080, 8081, 9092 등)를 사용 중인 경우:
```bash
# 사용 중인 포트 확인 (macOS/Linux)
lsof -i :8080
lsof -i :9092

# docker-compose.yml 파일에서 포트 매핑 변경
# 예: "8080:8080" -> "8088:8080"
```

### 2. Python 관련 문제

#### ModuleNotFoundError
필요한 패키지가 설치되지 않은 경우:
```bash
# 가상 환경이 활성화되어 있는지 확인
# 패키지 설치
pip install "confluent-kafka[avro]" attrs

# 설치된 패키지 확인
pip list
```

#### confluent_kafka 모듈을 찾을 수 없는 경우
```bash
# zsh에서 대괄호 문제 해결
pip install "confluent-kafka[avro]"

# 또는 개별 패키지 설치
pip install confluent-kafka avro-python3 fastavro requests attrs
```

#### attrs 모듈을 찾을 수 없는 경우
```bash
pip install attrs
```

### 3. Kafka 관련 문제

#### 토픽 생성 실패
```bash
# Kafka 브로커 상태 확인
docker-compose logs kafka

# 수동으로 토픽 생성 시도
docker-compose exec kafka kafka-topics --create \
  --topic user-signups \
  --partitions 3 \
  --replication-factor 1 \
  --bootstrap-server kafka:29092
```

#### Producer/Consumer 연결 문제
```bash
# Kafka 브로커 접근성 확인
docker-compose exec kafka kafka-topics --list \
  --bootstrap-server kafka:29092

# 호스트 네트워크에서 접근성 확인
nc -zv localhost 9092
```

## 심화 학습 주제

### 1. 멀티 브로커 클러스터 구성
- docker-compose.yml 파일을 수정하여 여러 Kafka 브로커 실행
- 복제 팩터 증가 및 고가용성 테스트

### 2. 커스텀 파티셔닝 전략
- Producer 코드에 커스텀 파티셔너 구현
- 특정 키 기반 파티셔닝 테스트

### 3. 트랜잭션 메시징
- 정확히 한 번(Exactly-Once) 전송 시맨틱스 구현
- 트랜잭션 API 활용

### 4. 스트림 프로세싱
- Kafka Streams API 활용
- 실시간 데이터 처리 파이프라인 구축

## 클러스터 종료
실습이 끝나면 아래 명령어로 클러스터를 종료합니다.
```bash
docker-compose down
```

컨테이너와 네트워크를 포함한 모든 리소스를 삭제하려면:
```bash
docker-compose down -v --remove-orphans
```

## 참고 자료
- [Apache Kafka 공식 문서](https://kafka.apache.org/documentation/)
- [Confluent Kafka Python 클라이언트](https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html)
- [Avro 스키마 문서](https://avro.apache.org/docs/current/spec.html)
- [Schema Registry 문서](https://docs.confluent.io/platform/current/schema-registry/index.html)
