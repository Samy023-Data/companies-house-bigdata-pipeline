.PHONY: demo-local cockpit api test up down etl-silver etl-dq etl-gold stream-produce stream-consume

demo-local:
	python3 src/local_runner.py --input data/sample/companies_house_sample.csv

cockpit:
	streamlit run app/streamlit_app.py

api:
	uvicorn api.main:app --reload --port 8000

test:
	python3 -m unittest discover -s tests -v

up:
	docker compose up -d

down:
	docker compose down -v

etl-silver:
	python3 -m src.etl.bronze_to_silver

etl-dq:
	python3 -m src.etl.data_quality

etl-gold:
	python3 -m src.etl.silver_to_gold_mysql

stream-produce:
	python3 -m src.streaming.kafka_producer --limit 100 --delay 0.1

stream-consume:
	python3 -m src.streaming.spark_kafka_consumer
