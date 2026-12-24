import json

from confluent_kafka import Producer


class TradeProducer:
    def __init__(self, bootstrap="localhost:9092", topic="trades.raw"):
        self.topic = topic
        self.sent = 0
        self.failed = 0
        self.producer = Producer({
            "bootstrap.servers": bootstrap,
            "acks": "all",               # wait until kafka has stored it
            "enable.idempotence": True,  # retries never create duplicates
            "linger.ms": 20,             
        })

    def _on_delivery(self, err, msg):
        if err is not None:
            self.failed += 1
            print(f"delivery failed: {err}")
        else:
            self.sent += 1

    def send(self, trade):
        # key by product so each coin stays in order in one partition
        self.producer.produce(
            self.topic,
            key=trade["product_id"],
            value=json.dumps(trade),
            on_delivery=self._on_delivery,
        )
        self.producer.poll(0)  # handling delivery reports

    def close(self):
        self.producer.flush(10)  # send anything still in the buffer