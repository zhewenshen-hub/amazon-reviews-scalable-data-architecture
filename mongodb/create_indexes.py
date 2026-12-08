import os
from pymongo import MongoClient, ASCENDING, DESCENDING

client = MongoClient(os.environ["MONGODB_URI"])
db = client["amazon_reviews"]

indexes = {
    "priority_products": [
        [
            ("category", ASCENDING),
            ("priority_rank", ASCENDING)
        ],
        [
            ("category", ASCENDING),
            ("parent_asin", ASCENDING)
        ],
        [
            ("category", ASCENDING),
            ("max_streak", DESCENDING)
        ]
    ],
    "product_month": [
        [
            ("category", ASCENDING),
            ("parent_asin", ASCENDING),
            ("review_month", ASCENDING)
        ]
    ],
    "review_evidence": [
        [
            ("category", ASCENDING),
            ("parent_asin", ASCENDING),
            ("review_month", DESCENDING)
        ]
    ],
    "ai_sample": [
        [
            ("split", ASCENDING),
            ("category", ASCENDING),
            ("rating", ASCENDING)
        ]
    ],
    "validation_reviews": [
        [
            ("category", ASCENDING),
            ("review_month", ASCENDING),
            ("parent_asin", ASCENDING)
        ]
    ]
}

for name, definitions in indexes.items():
    print("\nCollection:", name)

    for definition in definitions:
        index_name = db[name].create_index(definition)
        print("Created:", index_name)

    print("Existing indexes:")
    for index in db[name].list_indexes():
        print(index["name"], dict(index["key"]))

print("\nALL STANDARD INDEXES CREATED")

client.close()
