import os
import json
import asyncio
import time
from typing import Optional, Set

from dotenv import load_dotenv
from fastapi import FastAPI, Query
from fastapi.responses import StreamingResponse
from confluent_kafka import Consumer

load_dotenv()

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
SIGNALS_TOPIC = os.environ.get("SIGNALS_TOPIC", "signals")

app = FastAPI()

def make_consumer(group_id: str):
    c = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": group_id,
        "auto.offset.reset": "latest",
        "enable.auto.commit": True,
    })
    c.subscribe([SIGNALS_TOPIC])
    return c

def parse_csv_set(s: Optional[str], upper: bool = False) -> Optional[Set[str]]:
    if not s:
        return None
    items = [x.strip() for x in s.split(",") if x.strip()]
    if upper:
        items = [x.upper() for x in items]
    return set(items) if items else None

@app.get("/stream")
async def stream(
    symbols: str | None = Query(default=None, description="Comma-separated symbols e.g. AAPL,MSFT"),
    styles: str | None = Query(default=None, description="Comma-separated styles e.g. trend_following,mean_reversion"),
    heartbeat_sec: int = Query(default=15, ge=5, le=120, description="SSE heartbeat interval seconds"),
):
    symbol_set = parse_csv_set(symbols, upper=True)
    style_set = parse_csv_set(styles, upper=False)

    # Unique consumer group per connection so each client gets live updates independently
    group_id = f"notifier-{int(time.time() * 1000)}"
    consumer = make_consumer(group_id)

    async def event_gen():
        loop = asyncio.get_running_loop()
        last_heartbeat = time.time()

        try:
            # Initial comment to open stream fast
            yield ": connected\n\n"

            while True:
                # Heartbeat to keep connections alive
                now = time.time()
                if now - last_heartbeat >= heartbeat_sec:
                    yield ": heartbeat\n\n"
                    last_heartbeat = now

                # Poll Kafka in a thread to avoid blocking event loop
                msg = await loop.run_in_executor(None, consumer.poll, 1.0)
                if msg is None:
                    continue
                if msg.error():
                    # Skip noisy broker errors; keep stream alive
                    continue

                try:
                    payload = json.loads(msg.value().decode("utf-8"))
                except Exception:
                    continue

                sym = (payload.get("symbol") or payload.get("sym") or "").upper()
                sty = payload.get("style")

                if symbol_set is not None and sym not in symbol_set:
                    continue
                if style_set is not None and sty not in style_set:
                    continue

                # SSE event
                yield f"event: signal\ndata: {json.dumps(payload)}\n\n"

        finally:
            consumer.close()

    return StreamingResponse(event_gen(), media_type="text/event-stream")

@app.get("/health")
def health():
    return {"ok": True, "kafka": BOOTSTRAP, "topic": SIGNALS_TOPIC}