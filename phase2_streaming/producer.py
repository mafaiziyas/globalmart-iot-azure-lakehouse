import asyncio
import csv
import json
import os
import signal
from datetime import datetime, timezone
from pathlib import Path
from dotenv import load_dotenv
from azure.eventhub import EventData
from azure.eventhub.aio import EventHubProducerClient

#Load
load_dotenv()

CONN_STR = os.getenv("EVENTHUB_CONNECTION_STRING", "").strip().strip('"')
EVENTHUB_NAME = os.getenv("EVENTHUB_NAME", "warehouse-iot-events").strip().strip('"')
CSV_PATH = Path("data/raw/warehouse_iot_dataset.csv")
RATE_PER_SEC = float(os.getenv("EVENTS_PER_SEC", "10"))  # spec: 5-20 events/sec
SEED = 42

#Setting boundaries to avoid bad data streaming
def clamp(val: float, low: float, high: float) -> float:
    return max(low, min(high, val))

#rule-based classifier; alert, pick, pack, routine scan
def classify_event_type(stock_risk: float, delay_sec: float) -> str:
    if stock_risk >= 0.75 or delay_sec >= 600:
        return "alert"
    if stock_risk >= 0.40:
        return "pick"
    if delay_sec >= 120:
        return "pack"
    return "rfid_scan"

#Normalize a raw warehouse CSV row into the streaming JSON event contract
def build_event(row: dict, idx: int, replay_start: datetime) -> dict:
    stock = float(row.get("Current_Stock_Level") or 0)
    capacity = float(row.get("Stock_Capacity") or 0)
    delay_sec = float(row.get("Transport_Delay_sec") or 0)
    raw_ts = row.get("Timestamp", "")

    stock_risk = 0.0 if capacity <= 0 else clamp(1.0 - (stock / capacity), 0.0, 1.0)
    replay_ts = datetime.now(timezone.utc).isoformat()

    return {
        "event_id": f"evt-{SEED}-{idx:05d}",
        "product_id": str(row.get("Product_ID", "")),
        "category": str(row.get("Warehouse_ID", "")),
        "event_type": classify_event_type(stock_risk, delay_sec),
        "metric_value": round(stock_risk, 4),
        "latency_ms": round(delay_sec * 1000.0, 2),
        "event_timestamp": replay_ts,
        "provenance": {
            "origin": "replayed_source_telemetry",
            "track": "EVEN",
            "seed": SEED,
            "source_timestamp": raw_ts,
            "replay_start_utc": replay_start.isoformat(),
        },
    }

# # Replay CSV rows into Azure Event Hubs at a clamped rate (5-20/s) with graceful shutdown, retries and delivery counters.
async def run_producer() -> None:
    if not CONN_STR:
        raise RuntimeError("Missing EVENTHUB_CONNECTION_STRING in .env")
    if not CSV_PATH.exists():
        raise FileNotFoundError(f"Missing raw dataset at {CSV_PATH}")

    rate = clamp(RATE_PER_SEC, 5.0, 20.0)
    interval = 1.0 / rate
    replay_start = datetime.now(timezone.utc)
    stop_event = asyncio.Event()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    with CSV_PATH.open(newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))

    sent_count = 0
    failed_count = 0

    client = EventHubProducerClient.from_connection_string(
        conn_str=CONN_STR,
        eventhub_name=EVENTHUB_NAME,
    )

    print(f"Starting producer -> hub={EVENTHUB_NAME}, rate={rate:.1f}/s, rows={len(rows)}")
    try:
        async with client:
            idx = 0
            while not stop_event.is_set() and idx < len(rows):
                payload = build_event(rows[idx], idx, replay_start)
                batch = await client.create_batch()
                batch.add(EventData(json.dumps(payload)))

                delivered = False
                for attempt in range(1, 4):
                    try:
                        await client.send_batch(batch)
                        delivered = True
                        break
                    except Exception as exc:
                        print(f"[WARN] send attempt {attempt} failed on {payload['event_id']}: {exc}")
                        await asyncio.sleep(0.5 * attempt)

                if delivered:
                    sent_count += 1
                    if sent_count % 25 == 0:
                        print(f"[INFO] sent={sent_count} failed={failed_count} last={payload['event_id']}")
                else:
                    failed_count += 1

                idx += 1
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=interval)
                except asyncio.TimeoutError:
                    pass
    finally:
        print(f"Shutdown complete -> sent={sent_count}, failed={failed_count}")


if __name__ == "__main__":
    try:
        asyncio.run(run_producer())
    except KeyboardInterrupt:
        print("Interrupted by user.")
