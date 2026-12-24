import asyncio
import json
from datetime import datetime, timezone
import websockets
from producer import TradeProducer

WS_URL = "wss://advanced-trade-ws.coinbase.com"
PRODUCTS = ["BTC-USD", "ETH-USD", "SOL-USD"]


async def stream(producer):
    count = 0
    async with websockets.connect(WS_URL, max_size=None) as ws:
        # one subscribe message per channel
        for channel in ("market_trades", "heartbeats"):
            await ws.send(json.dumps({
                "type": "subscribe",
                "product_ids": PRODUCTS,
                "channel": channel,
            }))

        async for raw in ws:
            msg = json.loads(raw)
            if msg.get("channel") != "market_trades":
                continue
            for event in msg.get("events", []):
                for t in event.get("trades", []):
                    # keep when we received it, separate from when it traded
                    t["received_at"] = datetime.now(timezone.utc).isoformat()
                    producer.send(t)
                    count += 1
                    if count % 100 == 0:
                        print(f"produced {count} trades")

def main():
    producer = TradeProducer()
    try:
        asyncio.run(stream(producer))
    except KeyboardInterrupt:
        print("stopping")
    finally:
        producer.close()
        print(f"delivered {producer.sent}, failed {producer.failed}")

if __name__ == "__main__":
    main()