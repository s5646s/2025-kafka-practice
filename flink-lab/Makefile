COMPOSE = docker compose

up:
	$(COMPOSE) -f compose/docker-compose.yml up -d

down:
	$(COMPOSE) -f compose/docker-compose.yml down -v

build:
	./gradlew clean build

submit-ds:
	scripts/submit_datastream.sh docker

sql:
	scripts/sql_client.sh

tail:
	$(COMPOSE) -f compose/docker-compose.yml logs -f jobmanager
