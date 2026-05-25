.PHONY: install init-airflow run-airflow run-spark

install:
	pip install -r requirements.txt

init-airflow:
	airflow db init
	airflow users create \
		--username admin \
		--firstname Admin \
		--lastname User \
		--role Admin \
		--email admin@example.com \
		--password admin

run-airflow:
	# Run webserver and scheduler in the background (use separate terminals in practice)
	airflow webserver -p 8080 &
	airflow scheduler &

run-spark:
	# Pass GCP variables via env or .env file
	spark-submit spark/jobs/process_data.py $(GCP_PROJECT_ID) $(GCP_DATASET)
