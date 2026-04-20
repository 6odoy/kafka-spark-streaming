up:
	docker compose up -d --build

down:
	docker compose down -v

stream:
	docker compose exec spark-master spark-submit \
	  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,io.delta:delta-spark_2.12:3.1.0 \
	  /app/consumer.py

logs:
	docker compose logs -f producer