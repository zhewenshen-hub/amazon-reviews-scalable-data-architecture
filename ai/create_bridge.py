import os
import json
from pathlib import Path

import duckdb
import pandas as pd
from pymongo import MongoClient, ReplaceOne

ROOT = Path(__file__).resolve().parents[1]

# 1. Load classification results
df = pd.read_csv(
    ROOT / "results/ai_classified_reviews.csv"
)

# Exact Claude model version was not recorded.
df["model_version"] = "claude_desktop_unspecified"
df["taxonomy_version"] = "v1.0"

df["issue_type"] = df["primary_issue"]

keys = [
    "review_key",
    "model_version",
    "issue_type"
]

assert len(df) == 300
assert df["review_key"].is_unique
assert not df.duplicated(keys).any()
assert df["predicted_label"].between(1, 10).all()

# 2. Validate foreign keys against source AI sample
con = duckdb.connect()

samples = con.execute("""
    SELECT review_key, category, parent_asin
    FROM read_json_auto(
        'exports/ai_sample/part-*.json'
    )
""").df()

assert len(samples) == 300
assert samples["review_key"].is_unique

matched = df.merge(
    samples,
    on=["review_key", "category", "parent_asin"],
    how="inner",
    validate="one_to_one"
)

assert len(matched) == 300

print("Source key validation: PASSED")

# 3. Create persistent Parquet table
output = ROOT / "processed/bridge_review_issue.parquet"
output.parent.mkdir(parents=True, exist_ok=True)

con.register("bridge_df", df)

con.execute(f"""
    COPY bridge_df TO '{output}'
    (FORMAT PARQUET, COMPRESSION SNAPPY)
""")

parquet_count = con.execute(f"""
    SELECT COUNT(*)
    FROM read_parquet('{output}')
""").fetchone()[0]

assert parquet_count == 300

print("Parquet table:", output)
print("Parquet rows:", parquet_count)

# 4. Connect to MongoDB
uri = os.environ.get("MONGODB_URI")

if not uri:
    raise RuntimeError("MONGODB_URI is not configured")

client = MongoClient(
    uri,
    serverSelectionTimeoutMS=15000
)

client.admin.command("ping")

db = client["amazon_reviews"]
collection = db["bridge_review_issue"]

# 5. Idempotent import
records = json.loads(
    df.to_json(orient="records")
)

operations = []

for record in records:
    record["_id"] = json.dumps(
        [record[k] for k in keys],
        separators=(",", ":")
    )

    operations.append(
        ReplaceOne(
            {"_id": record["_id"]},
            record,
            upsert=True
        )
    )

collection.bulk_write(
    operations,
    ordered=False
)

# 6. Create indexes
collection.create_index(
    [
        ("review_key", 1),
        ("model_version", 1),
        ("issue_type", 1)
    ],
    unique=True
)

collection.create_index([
    ("category", 1),
    ("issue_type", 1)
])

collection.create_index([
    ("category", 1),
    ("parent_asin", 1)
])

# 7. Validate MongoDB records
mongo_records = list(
    collection.find(
        {"model_version": "claude_desktop_unspecified"},
        {"_id": 0, "review_key": 1, "issue_type": 1}
    )
)

mongo_count = len(mongo_records)

assert mongo_count == 300

assert {
    (r["review_key"], r["issue_type"])
    for r in mongo_records
} == set(zip(df["review_key"], df["issue_type"]))

# 8. Save validation summary
summary = pd.DataFrame([{
    "table_name": "bridge_review_issue",
    "source_rows": len(df),
    "parquet_rows": parquet_count,
    "mongodb_rows": mongo_count,
    "matched_source_keys": len(matched),
    "duplicate_keys": int(df.duplicated(keys).sum()),
    "status": "PASSED"
}])

summary.to_csv(
    ROOT / "results/bridge_validation.csv",
    index=False
)

print("\n=== BRIDGE VALIDATION ===")
print(summary.to_string(index=False))

print("\nBRIDGE TABLE COMPLETED")
