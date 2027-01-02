import json
import logging
import azure.functions as func

app = func.FunctionApp()

ALERT_THRESHOLD = 0.75  # Coursework threshold (Track EVEN), not operational policy


@app.blob_trigger(
    arg_name="blob",
    path="gold/{name}",
    connection="GOLD_STORAGE_CONNECTION",
)
def validate_gold_window(blob: func.InputStream) -> None:
    logging.info(
        "Blob trigger fired | name=%s size_bytes=%s",
        blob.name,
        blob.length,
    )

    raw_text = blob.read().decode("utf-8", errors="replace")
    lines = [line.strip() for line in raw_text.splitlines() if line.strip()]

    for idx, line in enumerate(lines):
        try:
            record = json.loads(line)
        except json.JSONDecodeError as exc:
            logging.warning(
                "Malformed JSON line | blob=%s line=%d error=%s",
                blob.name,
                idx,
                exc,
            )
            continue

        category = record.get("category")
        window_end = record.get("WindowEndUtc")
        event_volume = record.get("EventVolume")
        avg_metric = record.get("AvgMetricValue")
        max_latency = record.get("MaxLatencyMs")

        alert_triggered = isinstance(avg_metric, (int, float)) and avg_metric > ALERT_THRESHOLD

        if alert_triggered:
            logging.warning(
                "COURSEWORK_ALERT_HIGH_RISK | blob=%s category=%s window_end=%s "
                "event_volume=%s avg_metric_value=%s max_latency_ms=%s threshold=%s",
                blob.name,
                category,
                window_end,
                event_volume,
                avg_metric,
                max_latency,
                ALERT_THRESHOLD,
            )
        else:
            logging.info(
                "WINDOW_VALIDATED | blob=%s category=%s window_end=%s "
                "event_volume=%s avg_metric_value=%s max_latency_ms=%s",
                blob.name,
                category,
                window_end,
                event_volume,
                avg_metric,
                max_latency,
            )
