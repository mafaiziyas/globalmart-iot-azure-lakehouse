import os
import statistics
import time

from azure.cosmos import CosmosClient
from dotenv import load_dotenv

load_dotenv()

ENDPOINT = os.getenv("COSMOS_ENDPOINT", "").strip()
KEY = os.getenv("COSMOS_KEY", "").strip()
DB_NAME = os.getenv("COSMOS_DATABASE", "globalmart_db").strip()
CONTAINER_NAME = os.getenv("COSMOS_CONTAINER", "products").strip()

RUNS = 5


def last_ru(client: CosmosClient) -> float:
    headers = client.client_connection.last_response_headers or {}
    return float(headers.get("x-ms-request-charge", 0.0))


def summarize(name: str, rus: list[float], elapsed_ms: list[float], count: int) -> None:
    print(
        f"[{name}] count={count} runs={len(rus)} "
        f"ru_min={min(rus):.2f} ru_avg={statistics.mean(rus):.2f} ru_max={max(rus):.2f} "
        f"ms_avg={statistics.mean(elapsed_ms):.2f}"
    )


def main() -> None:
    if not ENDPOINT or not KEY:
        raise RuntimeError("Missing COSMOS_ENDPOINT or COSMOS_KEY in .env")

    client = CosmosClient(ENDPOINT, credential=KEY)
    container = client.get_database_client(DB_NAME).get_container_client(CONTAINER_NAME)

    # (a) Point read by id and partition key (/product_id)
    rus_a, ms_a, cnt_a = [], [], 0
    for _ in range(RUNS):
        t0 = time.perf_counter()
        item = container.read_item(item="W1_P100", partition_key="P100")
        ms_a.append((time.perf_counter() - t0) * 1000)
        rus_a.append(last_ru(client))
        cnt_a = 1 if item else 0
    summarize("A_POINT_READ", rus_a, ms_a, cnt_a)

    # (b) Projected single-partition query
    query_b = (
        "SELECT c.id, c.product_id, c.category, c.primary_metric, c.secondary_metric "
        "FROM c WHERE c.product_id = @pid AND c.category = @cat"
    )
    params_b = [
        {"name": "@pid", "value": "P100"},
        {"name": "@cat", "value": "W1"},
    ]
    rus_b, ms_b, cnt_b = [], [], 0
    for _ in range(RUNS):
        t0 = time.perf_counter()
        rows = list(
            container.query_items(
                query=query_b,
                parameters=params_b,
                partition_key="P100",
            )
        )
        ms_b.append((time.perf_counter() - t0) * 1000)
        rus_b.append(last_ru(client))
        cnt_b = len(rows)
    summarize("B_SINGLE_PART_PROJ", rus_b, ms_b, cnt_b)

    # (c) Cross-partition query filtering on secondary_metric
    query_c = (
        "SELECT c.id, c.product_id, c.category, c.secondary_metric "
        "FROM c WHERE c.secondary_metric > @min_sec"
    )
    params_c = [{"name": "@min_sec", "value": 300.0}]
    rus_c, ms_c, cnt_c = [], [], 0
    for _ in range(RUNS):
        t0 = time.perf_counter()
        rows = list(
            container.query_items(
                query=query_c,
                parameters=params_c,
                enable_cross_partition_query=True,
            )
        )
        ms_c.append((time.perf_counter() - t0) * 1000)
        rus_c.append(last_ru(client))
        cnt_c = len(rows)
    summarize("C_CROSS_PART_FILTER", rus_c, ms_c, cnt_c)


if __name__ == "__main__":
    main()