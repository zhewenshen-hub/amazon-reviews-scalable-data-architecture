import duckdb
import pandas as pd

LABELS = {
    1: "functional_failure",
    2: "durability_quality",
    3: "fit_sizing",
    4: "performance",
    5: "shipping_damage",
    6: "description_mismatch",
    7: "service_value",
    8: "missing_or_incomplete",
    9: "usability_setup",
    10: "other_unclear"
}

con = duckdb.connect()

samples = con.execute("""
    SELECT *
    FROM read_json_auto('exports/ai_sample/part-*.json')
""").df()

predictions = pd.read_csv(
    "ai/claude_all_predictions.csv"
)

# Validate source and prediction coverage
assert len(samples) == 300
assert len(predictions) == 300
assert samples["review_key"].is_unique
assert predictions["review_key"].is_unique

assert set(samples["review_key"]) == set(
    predictions["review_key"]
), "Review key mismatch"

assert predictions["predicted_label"].isin(
    LABELS.keys()
).all()

# Join source samples and predictions
df = samples.merge(
    predictions,
    on=["review_key", "split"],
    how="inner",
    validate="one_to_one"
)

assert len(df) == 300

df["primary_issue"] = df[
    "predicted_label"
].map(LABELS)

# Verify evidence against original text
def check_evidence(row):
    source = (
        str(row["title"]) + " " + str(row["text"])
    ).casefold()

    evidence = str(row["evidence"]).strip().casefold()

    return bool(evidence) and evidence in source

df["evidence_exact_match"] = df.apply(
    check_evidence, axis=1
)

# Save review-level classification results
columns = [
    "review_key",
    "category",
    "parent_asin",
    "review_month",
    "rating",
    "split",
    "predicted_label",
    "primary_issue",
    "evidence",
    "evidence_exact_match"
]

df[columns].to_csv(
    "results/ai_classified_reviews.csv",
    index=False
)

# Overall complaint distribution
overall = (
    df.groupby("primary_issue")
    .size()
    .reset_index(name="review_count")
)

overall["share"] = (
    overall["review_count"] / len(df)
)

overall = overall.sort_values(
    "review_count", ascending=False
)

overall.to_csv(
    "results/ai_issue_overall.csv",
    index=False
)

# Category-level complaint distribution
category = (
    df.groupby(["category", "primary_issue"])
    .size()
    .reset_index(name="review_count")
)

category["share"] = (
    category["review_count"] /
    category.groupby("category")[
        "review_count"
    ].transform("sum")
)

category.to_csv(
    "results/ai_issue_by_category.csv",
    index=False
)

# Category and rating distribution
rating = (
    df.groupby([
        "category", "rating", "primary_issue"
    ])
    .size()
    .reset_index(name="review_count")
)

rating["share"] = (
    rating["review_count"] /
    rating.groupby(["category", "rating"])[
        "review_count"
    ].transform("sum")
)

rating.to_csv(
    "results/ai_issue_by_rating.csv",
    index=False
)

# Data quality summary
summary = pd.DataFrame([{
    "source_reviews": len(samples),
    "classified_reviews": len(df),
    "unique_review_keys": df["review_key"].nunique(),
    "development_reviews": (
        df["split"] == "development"
    ).sum(),
    "evaluation_reviews": (
        df["split"] == "evaluation"
    ).sum(),
    "exact_evidence_matches": (
        df["evidence_exact_match"].sum()
    ),
    "evidence_match_rate": (
        df["evidence_exact_match"].mean()
    )
}])

summary.to_csv(
    "results/ai_classification_summary.csv",
    index=False
)

print("\n=== DATA QUALITY ===")
print(summary.to_string(index=False))

print("\n=== OVERALL COMPLAINT DISTRIBUTION ===")
print(overall.to_string(index=False))

print("\n=== CATEGORY COMPLAINT DISTRIBUTION ===")
print(
    category.sort_values(
        ["category", "review_count"],
        ascending=[True, False]
    ).to_string(index=False)
)

print("\nAI ANALYSIS COMPLETED")
