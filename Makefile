.PHONY: build up down restart logs ps clean shell-airflow shell-db test-data

build:
	docker compose build

up:
	docker compose up -d

down:
	docker compose down

restart:
	docker compose restart

logs:
	docker compose logs -f

ps:
	docker compose ps

shell-airflow:
	docker compose exec airflow-spark bash

shell-db:
	docker compose exec postgres psql -U postgres -d warehouse

test-data:
	python3 spark/jobs/generator.py --days 3 --sessions 100

clean:
	docker compose down -v
	rm -rf data/raw/*.json data/lake/bronze/* data/lake/silver/* data/lake/gold/* spark/jobs/__pycache__ dashboard/__pycache__ airflow/dags/__pycache__
