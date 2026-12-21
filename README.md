# crypto-market-pipeline

real-time crypto market data pipeline. streams live trades from coinbase, builds candles and volatility stats, flags unusual price moves and serves it through an api.

## stack
kafka, spark, bigquery, dbt, airflow, spring boot, docker

## run it locally
needs docker desktop running

    docker compose up -d
    docker ps

kafka is then reachable on localhost:9092

quick test

    docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic test --partitions 3 --replication-factor 1
    docker exec -it kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic test
    docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic test --from-beginning --timeout-ms 5000

stop everything

    docker compose down

## status
- [x] kafka running in docker (kraft mode)
- [ ] coinbase websocket ingest
- [ ] spark candles and alerts
- [ ] warehouse and dbt models
- [ ] airflow
- [ ] api and alerts