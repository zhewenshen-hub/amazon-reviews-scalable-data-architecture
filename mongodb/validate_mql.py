import os
import csv
import math
from pathlib import Path
from pymongo import MongoClient

client = MongoClient(os.environ["MONGODB_URI"])
db = client["amazon_reviews"]

pipeline = [
    {
        "$group": {
            "_id": {
                "category": "$category",
                "parent_asin": "$parent_asin",
                "review_month": "$review_month"
            },
            "review_count": {"$sum": 1},
            "low_rating_count": {
                "$sum": {
                    "$cond": [
                        {"$lte": ["$rating", 2]},
                        1, 0
                    ]
                }
            }
        }
    },
    {
        "$set": {
            "low_rating_rate": {
                "$divide": [
                    "$low_rating_count",
                    "$review_count"
                ]
            }
        }
    }
]

actual = {}

for doc in db.validation_reviews.aggregate(pipeline):
    key = tuple(doc["_id"][k] for k in [
        "category", "parent_asin", "review_month"
    ])
    actual[key] = doc

expected = {}

for file in Path("exports/validation_expected").glob("part-*.csv"):
    with file.open() as f:
        for row in csv.DictReader(f):
            key = tuple(row[k] for k in [
                "category", "parent_asin", "review_month"
            ])
            expected[key] = row

comparison = []

for key in sorted(set(actual) | set(expected)):
    s = expected.get(key)
    m = actual.get(key)

    passed = (
        s is not None and m is not None
        and int(s["review_count"]) == m["review_count"]
        and int(s["low_rating_count"]) == m["low_rating_count"]
        and math.isclose(
            float(s["low_rating_rate"]),
            m["low_rating_rate"],
            rel_tol=0,
            abs_tol=1e-8
        )
    )

    comparison.append({
        "category": key[0],
        "parent_asin": key[1],
        "review_month": key[2],
        "spark_review_count": s["review_count"] if s else None,
        "mongodb_review_count": m["review_count"] if m else None,
        "spark_low_count": s["low_rating_count"] if s else None,
        "mongodb_low_count": m["low_rating_count"] if m else None,
        "spark_low_rate": s["low_rating_rate"] if s else None,
        "mongodb_low_rate": m["low_rating_rate"] if m else None,
        "status": "PASS" if passed else "FAIL"
    })

assert comparison, "Empty validation results"

with open("results/mongodb_validation_detail.csv", "w",
          newline="") as f:
    writer = csv.DictWriter(
        f, fieldnames=list(comparison[0].keys())
    )
    writer.writeheader()
    writer.writerows(comparison)

passed = sum(r["status"] == "PASS" for r in comparison)
failed = len(comparison) - passed

summary = {
    "compared_keys": len(comparison),
    "passed_keys": passed,
    "failed_keys": failed,
    "mongodb_total_reviews": sum(
        d["review_count"] for d in actual.values()
    ),
    "mongodb_total_low_ratings": sum(
        d["low_rating_count"] for d in actual.values()
    )
}

with open("results/mongodb_validation_summary.csv",
          "w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=list(summary.keys()))
    writer.writeheader()
    writer.writerow(summary)

print("\n=== MQL VALIDATION SUMMARY ===")

for key, value in summary.items():
    print(f"{key}: {value}")

assert failed == 0, "Validation mismatch"
assert len(comparison) == 20, "Unexpected key count"

print("\nMQL VALIDATION PASSED")
client.close()
