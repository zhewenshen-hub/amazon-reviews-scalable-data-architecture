import os
import json
from pymongo import MongoClient

client = MongoClient(os.environ["MONGODB_URI"])
db = client["amazon_reviews"]

queries = [
    ("Electronics", "battery"),
    ("Electronics", "stopped working"),
    ("Home_and_Kitchen", "broken"),
    ("Clothing_Shoes_and_Jewelry", "too small")
]

results = []

for category, keyword in queries:
    pipeline = [
        {
            "$search": {
                "index": "review_text_search",
                "compound": {
                    "must": [{
                        "text": {
                            "query": keyword,
                            "path": ["title", "text"]
                        }
                    }],
                    "filter": [{
                        "equals": {
                            "path": "category",
                            "value": category
                        }
                    }, {
                        "range": {
                            "path": "rating",
                            "lte": 2
                        }
                    }]
                }
            }
        },
        {"$limit": 5},
        {"$project": {
            "_id": 0,
            "category": 1,
            "parent_asin": 1,
            "rating": 1,
            "review_month": 1,
            "title": 1,
            "text": 1,
            "score": {"$meta": "searchScore"}
        }}
    ]

    docs = list(db.review_evidence.aggregate(pipeline))

    print("\n" + "=" * 60)
    print("Category:", category)
    print("Query:", keyword)
    print("Returned documents:", len(docs))

    for doc in docs:
        print("Product:", doc.get("parent_asin"))
        print("Rating:", doc.get("rating"))
        print("Score:", round(doc.get("score", 0), 3))
        print("Text:", doc.get("text", "")[:250])
        print()

    results.append({
        "category": category,
        "query": keyword,
        "returned_documents": len(docs),
        "results": docs
    })

with open("results/atlas_search_results.json",
          "w", encoding="utf-8") as f:
    json.dump(results, f, indent=2, ensure_ascii=False)

assert any(r["returned_documents"] > 0 for r in results), \
    "No search results returned"

print("\nATLAS SEARCH TEST COMPLETED")
client.close()
