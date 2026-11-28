.PHONY: up down ps logs clean kafka-topics

up:
	docker compose up -d

down:
	docker compose down

ps:
	docker compose ps

logs:
	docker compose logs -f

clean: down
	docker compose down -v

kafka-topics:
	docker compose exec kafka kafka-topics.sh \
		--create --if-not-exists \
		--topic raw.transit.vehicle_positions \
		--bootstrap-server kafka:9092 \
		--partitions 3 \
		--replication-factor 1
	docker compose exec kafka kafka-topics.sh \
		--create --if-not-exists \
		--topic processed.vehicle_positions \
		--bootstrap-server kafka:9092 \
		--partitions 3 \
		--replication-factor 1
