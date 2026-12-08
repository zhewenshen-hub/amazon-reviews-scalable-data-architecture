from pathlib import Path

import pandas as pd
from sklearn.metrics import (
    accuracy_score,
    f1_score,
    classification_report,
    confusion_matrix,
)

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "results"
RESULTS.mkdir(exist_ok=True)

reference = pd.read_csv(ROOT / "ai/human_evaluation.csv")
predictions = pd.read_csv(ROOT / "ai/claude_all_predictions.csv")

assert len(reference) == 60
assert len(predictions) == 300
assert reference["review_key"].is_unique
assert predictions["review_key"].is_unique

evaluation = predictions[
    predictions["split"] == "evaluation"
].copy()

assert len(evaluation) == 60
assert set(reference["review_key"]) == set(evaluation["review_key"])

df = reference.merge(
    evaluation,
    on="review_key",
    how="inner",
    validate="one_to_one"
)

labels = list(range(1, 11))

assert df["human_label"].isin(labels).all()
assert df["predicted_label"].isin(labels).all()

y_true = df["human_label"].astype(int)
y_pred = df["predicted_label"].astype(int)

observed_labels = sorted(set(y_true) | set(y_pred))

agreement = accuracy_score(y_true, y_pred)

macro_f1_observed = f1_score(
    y_true,
    y_pred,
    labels=observed_labels,
    average="macro",
    zero_division=0
)

macro_f1_all = f1_score(
    y_true,
    y_pred,
    labels=labels,
    average="macro",
    zero_division=0
)

weighted_f1 = f1_score(
    y_true,
    y_pred,
    average="weighted",
    zero_division=0
)

summary = pd.DataFrame([{
    "evaluation_reviews": len(df),
    "correct_predictions": int((y_true == y_pred).sum()),
    "incorrect_predictions": int((y_true != y_pred).sum()),
    "reference_label_agreement": agreement,
    "macro_f1_observed_labels": macro_f1_observed,
    "macro_f1_all_10_labels": macro_f1_all,
    "weighted_f1": weighted_f1,
    "observed_labels": len(observed_labels)
}])

summary.to_csv(
    RESULTS / "ai_evaluation_summary.csv",
    index=False
)

report = pd.DataFrame(
    classification_report(
        y_true,
        y_pred,
        labels=labels,
        output_dict=True,
        zero_division=0
    )
).transpose()

report.to_csv(
    RESULTS / "ai_classification_report.csv",
    index_label="label"
)

matrix = pd.DataFrame(
    confusion_matrix(y_true, y_pred, labels=labels),
    index=labels,
    columns=labels
)

matrix.to_csv(
    RESULTS / "ai_confusion_matrix.csv",
    index_label="reference_label"
)

df["correct"] = y_true == y_pred

category_summary = (
    df.groupby("category")
    .agg(
        evaluation_reviews=("correct", "size"),
        correct_predictions=("correct", "sum"),
        agreement=("correct", "mean")
    )
    .reset_index()
)

category_summary.to_csv(
    RESULTS / "ai_evaluation_by_category.csv",
    index=False
)

print("=== AI EVALUATION SUMMARY ===")
print(summary.to_string(index=False))

print("\n=== CATEGORY-LEVEL AGREEMENT ===")
print(category_summary.to_string(index=False))

print("\n=== CONFUSION MATRIX ===")
print(matrix)

print("\nAI evaluation completed successfully.")
