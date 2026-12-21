import asyncio
import json

import websockets

WS_URL = "wss://advanced-trade-ws.coinbase.com"
PRODUCTS = ["BTC-USD", "ETH-USD", "SOL-USD"]


async def main():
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
                    print(t["product_id"], t["side"], t["price"], t["size"], t["time"])


if __name__ == "__main__":
    asyncio.run(main())