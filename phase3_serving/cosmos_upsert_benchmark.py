
import argparse
import csv
import json
import os
import time
from pathlib import Path
#Azure Cosmos DB SDK and .env loader for credentials
from azure.cosmos import CosmosClient, PartitionKey
from azure.cosmos.exceptions import CosmosHttpResponseError
from dotenv import load_dotenv

load_dotenv()
# Default input CSV, output JSON path, and Cosmos DB upload cap (brief allows up to 1,000 docs)
RAW_CSV = Path("data/raw/warehouse_iot_dataset.csv")
CURATED_JSON = Path("data/curated/cosmos_products.json")
MAX_DOCS = 1000


def build_curated_docs(csv_path: Path = RAW_CSV, max_docs: int = MAX_DOCS) -> list[dict]:
    # Stop early with a clear error if the source CSV is missing
    if not csv_path.exists():
        raise FileNotFoundError(f"Missing raw dataset at {csv_path}")

    # Group raw rows by (Warehouse_ID, Product_ID) so we can compute Gold-style averages
    groups: dict[tuple[str, str], dict] = {}
    with csv_path.open(newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            # Map Track EVEN identifiers: Warehouse_ID -> category, Product_ID -> product_id
            product_id = (row.get("Product_ID") or "").strip()
            category = (row.get("Warehouse_ID") or "").strip()
            if not product_id or not category:
                continue

            # Pull the three numeric fields needed for the metrics and target rate
            key = (category, product_id)
            stock = float(row["Current_Stock_Level"])
            fulfill = float(row["Order_Fulfillment_Time_sec"])
            target = int(float(row["Target"]))

            # Accumulate sums and row counts for this warehouse/product pair
            bucket = groups.setdefault(
                key,
                {
                    "count": 0,
                    "stock_sum": 0.0,
                    "fulfill_sum": 0.0,
                    "target_sum": 0,
                },
            )
            bucket["count"] += 1
            bucket["stock_sum"] += stock
            bucket["fulfill_sum"] += fulfill
            bucket["target_sum"] += target

    # Convert grouped totals into Cosmos DB JSON docs matching the /product_id partition key
    docs: list[dict] = []
    for (category, product_id), b in sorted(groups.items()):
        if len(docs) >= max_docs:
            break
        rate = b["target_sum"] / b["count"]
        docs.append(
            {
                "id": f"{category}_{product_id}",
                "product_id": product_id,
                "category": category,
                "primary_metric": round(b["stock_sum"] / b["count"], 4),
                "secondary_metric": round(b["fulfill_sum"] / b["count"], 4),
                "target_label": int(round(rate)),
                "positive_target_rate": round(rate, 4),
                "record_count": b["count"],
                "track": "EVEN",
                "source_layer": "gold_warehouse_iot",
            }
        )
    return docs


def bulk_upsert(docs: list[dict]) -> None:
    # Read Cosmos DB connection settings from environment variables
    endpoint = os.getenv("COSMOS_ENDPOINT", "").strip()
    key = os.getenv("COSMOS_KEY", "").strip()
    db_name = os.getenv("COSMOS_DATABASE", "globalmart_db").strip()
    container_name = os.getenv("COSMOS_CONTAINER", "products").strip()

    # Fail fast if credentials aren't configured
    if not endpoint or not key:
        raise RuntimeError("Missing COSMOS_ENDPOINT or COSMOS_KEY in .env")

    # Connect to Cosmos DB and make sure the database and /product_id container exist
    client = CosmosClient(endpoint, credential=key)
    db = client.create_database_if_not_exists(id=db_name)
    container = db.create_container_if_not_exists(
        id=container_name,
        partition_key=PartitionKey(path="/product_id"),
    )

    # Track totals, success/failure counts, and wall-clock time for the upload
    total_ru = 0.0
    ok = 0
    failed = 0
    t0 = time.perf_counter()

    # Insert or overwrite each document and sum the reported Request Units (RUs)
    for doc in docs:
        try:
            container.upsert_item(body=doc)
            charge = float(client.client_connection.last_response_headers.get("x-ms-request-charge", 0.0))
            total_ru += charge
            ok += 1
        except CosmosHttpResponseError as exc:
            failed += 1
            print(f"[ERROR] id={doc['id']} status={exc.status_code} msg={exc.message}")

    # Print the final ingestion summary for logs/screenshots
    elapsed_s = time.perf_counter() - t0
    print(
        f"[UPSERT DONE] upserted={ok} failed={failed} "
        f"total_ru={total_ru:.2f} elapsed={elapsed_s:.2f}s"
    )


def main() -> None:
    # Parse CLI flags (currently just --upsert to control whether we push to Azure)
    parser = argparse.ArgumentParser()
    parser.add_argument("--upsert", action="store_true", help="Push curated docs to Cosmos DB")
    args = parser.parse_args()

    # Build the curated JSON file locally and preview the first document
    docs = build_curated_docs()
    CURATED_JSON.parent.mkdir(parents=True, exist_ok=True)
    CURATED_JSON.write_text(json.dumps(docs, indent=2), encoding="utf-8")
    print(f"[EXPORTED] {len(docs)} docs -> {CURATED_JSON}")
    print("[SAMPLE]", json.dumps(docs[0], indent=2))

    # Only upload to Cosmos DB when --upsert is explicitly passed
    if args.upsert:
        bulk_upsert(docs)


# Run main() only when executed directly as a script
if __name__ == "__main__":
    main()