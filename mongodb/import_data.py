import os
import json
import csv
from pathlib import Path
from pymongo import MongoClient, ReplaceOne

client = MongoClient(
    os.environ["MONGODB_URI"],
    serverSelectionTimeoutMS=30000
)

client.admin.command("ping")
db = client["amazon_reviews"]

configs = {
    "priority_products": ["category", "parent_asin"],
    "product_month": ["category", "parent_asin", "review_month"],
    "review_evidence": ["review_key"],
    "ai_sample": ["review_key"],
    "validation_reviews": ["review_key"]
}

summary = []

for name, keys in configs.items():
    print("\n" + "=" * 60)
    print("Importing:", name)

    files = sorted(
        Path("exports", name).glob("part-*.json")
    )

    assert files, f"No JSON files found: {name}"

    docs = []

    for file in files:
        with file.open(encoding="utf-8") as f:
            for line in f:
                if line.strip():
                    docs.append(json.loads(line))

    assert docs, f"Empty dataset: {name}"

    ids = set()

    for doc in docs:
        assert all(
            k in doc and doc[k] is not None for k in keys
        ), f"Missing key in {name}"

        doc["_id"] = json.dumps(
            [doc[k] for k in keys],
            separators=(",", ":")
        )

        assert doc["_id"] not in ids, \
            f"Duplicate key in {name}"

        ids.add(doc["_id"])

    collection = db[name]

    # Idempotent import: reruns do not create duplicates.
    for start in range(0, len(docs), 1000):
        batch = docs[start:start + 1000]

        operations = [
            ReplaceOne(
                {"_id": doc["_id"]},
                doc,
                upsert=True
            )
            for doc in batch
        ]

        collection.bulk_write(
            operations,
            ordered=False
        )

    actual = collection.count_documents({})

    print("Source documents:", len(docs))
    print("MongoDB documents:", actual)
    print("Fields:", list(docs[0].keys()))

    assert actual == len(docs), \
        f"Document count mismatch: {name}"

    summary.append({
        "collection": name,
        "source_documents": len(docs),
        "mongodb_documents": actual,
        "difference": actual - len(docs),
        "status": "PASS"
    })

with open(
    "results/mongodb_import_summary.csv",
    "w",
    newline=""
) as f:
    writer = csv.DictWriter(
        f,
        fieldnames=list(summary[0].keys())
    )
    writer.writeheader()
    writer.writerows(summary)

print("\n=== IMPORT SUMMARY ===")

for row in summary:
    print(row)

print("\nALL COLLECTIONS IMPORTED SUCCESSFULLY")

client.close()
