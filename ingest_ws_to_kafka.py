import asyncio
import json
import os
from datetime import datetime, timezone

from dotenv import load_dotenv
from confluent_kafka import Producer
import websockets

load_dotenv()

API_KEY = os.environ["TWELVE_DATA_API_KEY"]
SYMBOLS = [s.strip().upper() for s in os.environ.get("SYMBOLS", "AAPL").split(",") if s.strip()]

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.environ.get("TICKS_TOPIC", "ticks")

# Twelve Data WS endpoint for tick price stream
# If TWELVE_WS_URL is set, it should include {api_key}. Otherwise we use the canonical endpoint.
WS_URL_TEMPLATE = os.environ.get(
    "TWELVE_WS_URL",
    "wss://ws.twelvedata.com/v1/quotes/price?apikey={api_key}"
)
WS_URL = WS_URL_TEMPLATE.format(api_key=API_KEY)

producer = Producer({"bootstrap.servers": BOOTSTRAP})

def to_kafka(symbol: str, payload: dict):
    producer.produce(TOPIC, key=symbol, value=json.dumps(payload))
    producer.poll(0)

async def main():
    print("Connecting to Twelve Data WS:", WS_URL)
    print("Subscribing symbols:", SYMBOLS)

    async with websockets.connect(WS_URL, ping_interval=20, ping_timeout=20) as ws:
        # Subscribe message per Twelve Data support docs
        # {"action":"subscribe","params":{"symbols":"AAPL,TRP,QQQ,..."}}
        sub = {
            "action": "subscribe",
            "params": {"symbols": ",".join(SYMBOLS)}
        }
        await ws.send(json.dumps(sub))
        print("Sent subscribe:", sub)

        # Read messages forever
        while True:
            msg = await ws.recv()
            try:
                data = json.loads(msg)
            except json.JSONDecodeError:
                # unexpected non-json message
                continue

            # Common message patterns:
            # - data may contain "symbol" and "price"
            # - errors may contain "status"/"message" etc.
            if isinstance(data, dict) and ("status" in data and data.get("status") == "error"):
                print("WS error:", data)
                continue

            # Normalize to our internal tick schema:
            # Ensure fields: sym, p, ts
            if isinstance(data, dict):
                sym = (data.get("symbol") or data.get("sym") or "").upper()
                price = data.get("price") or data.get("p")

                # If Twelve sends a list/batch, handle it below; here is dict case:
                if sym:
                    out = dict(data)
                    out["sym"] = sym
                    # price may come as string in some feeds
                    try:
                        out["p"] = float(price) if price is not None else out.get("p")
                    except Exception:
                        pass
                    out["ts_iso"] = datetime.now(timezone.utc).isoformat()
                    to_kafka(sym, out)
                    producer.flush(0.5)
                else:
                    # Some meta/ack messages may not have symbol
                    # Print once if you want:
                    # print("WS meta:", data)
                    pass

            # If the API ever sends lists, handle them too
            elif isinstance(data, list):
                for item in data:
                    if not isinstance(item, dict):
                        continue
                    sym = (item.get("symbol") or item.get("sym") or "").upper()
                    if not sym:
                        continue
                    out = dict(item)
                    out["sym"] = sym
                    try:
                        out["p"] = float(out.get("price")) if out.get("price") is not None else out.get("p")
                    except Exception:
                        pass
                    out["ts_iso"] = datetime.now(timezone.utc).isoformat()
                    to_kafka(sym, out)
                producer.flush(0.5)

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("Stopping…")