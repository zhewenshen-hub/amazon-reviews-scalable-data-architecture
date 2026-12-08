from pathlib import Path

import duckdb
import pandas as pd
import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
from matplotlib.ticker import PercentFormatter, StrMethodFormatter

# --------------------------------------------------
# Configuration
# --------------------------------------------------

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "eda_results"
OUTPUT = ROOT / "figures"

OUTPUT.mkdir(exist_ok=True)

con = duckdb.connect()

CATEGORY_NAMES = {
    "Electronics": "Electronics",
    "Home_and_Kitchen": "Home & Kitchen",
    "Clothing_Shoes_and_Jewelry": "Clothing, Shoes & Jewelry"
}

plt.rcParams.update({
    "figure.figsize": (11, 6),
    "figure.dpi": 120,
    "savefig.dpi": 300,
    "font.size": 11,
    "axes.titlesize": 16,
    "axes.labelsize": 12,
    "axes.spines.top": False,
    "axes.spines.right": False
})


def load(name):
    path = str(DATA / name / "*.parquet")

    df = con.execute(
        "SELECT * FROM read_parquet(?)",
        [path]
    ).df()

    if "category" in df.columns:
        df["category"] = df["category"].replace(CATEGORY_NAMES)

    print(f"Loaded {name}: {len(df):,} rows")
    return df


def finish(fig, ax, title, ylabel, filename, percent=False):
    ax.set_title(title, pad=18, fontweight="bold")
    ax.set_ylabel(ylabel)
    ax.set_xlabel("")
    ax.grid(axis="y", alpha=0.2)
    ax.set_axisbelow(True)

    if percent:
        ax.yaxis.set_major_formatter(PercentFormatter(1))

    fig.tight_layout()
    fig.savefig(OUTPUT / filename, bbox_inches="tight")
    plt.close(fig)

    print(f"Saved {filename}")


# --------------------------------------------------
# Load EDA results
# --------------------------------------------------

overview = load("category_overview")
ratings = load("rating_distribution")
monthly = load("monthly_trends")
text = load("text_length_profile")
volume = load("product_volume_profile")
outliers = load("volume_outliers")
metadata = load("metadata_profile")
audit = load("cleaning_audit")
quality = load("raw_data_quality")

overview = overview.sort_values("category")
monthly["review_month"] = pd.to_datetime(
    monthly["review_month"].astype(str)
)

monthly = monthly.sort_values(
    ["category", "review_month"]
)

# --------------------------------------------------
# Figure 1: Review volume by category
# --------------------------------------------------

fig, ax = plt.subplots()

values = overview["review_count"] / 1_000_000

bars = ax.bar(
    overview["category"],
    values
)

ax.bar_label(
    bars,
    labels=[f"{v:.2f}M" for v in values],
    padding=4
)

ax.set_ylim(0, values.max() * 1.15)

finish(
    fig, ax,
    "Review Volume by Category",
    "Reviews (Millions)",
    "01_review_volume.png"
)

# --------------------------------------------------
# Figure 2: Rating distribution
# --------------------------------------------------

ratings["share"] = (
    ratings["count"]
    / ratings.groupby("category")["count"].transform("sum")
)

rating_pivot = ratings.pivot_table(
    index="rating",
    columns="category",
    values="share",
    aggfunc="sum",
    fill_value=0
).sort_index()

fig, ax = plt.subplots()

rating_pivot.plot(
    kind="bar",
    ax=ax,
    width=0.8
)

ax.set_xlabel("Star Rating")
ax.tick_params(axis="x", rotation=0)
ax.legend(title="Category")

finish(
    fig, ax,
    "Rating Distribution by Category",
    "Share of Reviews",
    "02_rating_distribution.png",
    percent=True
)

# --------------------------------------------------
# Figure 3: Low-rating share
# --------------------------------------------------

low = overview.sort_values(
    "low_rating_rate",
    ascending=False
)

fig, ax = plt.subplots()

bars = ax.bar(
    low["category"],
    low["low_rating_rate"]
)

ax.bar_label(
    bars,
    labels=[
        f"{v:.2%}"
        for v in low["low_rating_rate"]
    ],
    padding=4
)

ax.set_ylim(
    0,
    low["low_rating_rate"].max() * 1.2
)

finish(
    fig, ax,
    "Low-Rating Share by Category (1-2 Stars)",
    "Share of Reviews",
    "03_low_rating_share.png",
    percent=True
)

# --------------------------------------------------
# Figure 4: Monthly review volume
# --------------------------------------------------

fig, ax = plt.subplots()

for category, group in monthly.groupby("category"):
    ax.plot(
        group["review_month"],
        group["review_count"] / 1_000_000,
        label=category,
        linewidth=1.5
    )

ax.legend()

finish(
    fig, ax,
    "Monthly Review Volume",
    "Reviews (Millions)",
    "04_monthly_volume.png"
)

# --------------------------------------------------
# Figure 5: Monthly low-rating trends
# Focus on 2022-2023
# --------------------------------------------------

recent = monthly[
    (monthly["review_month"] >= "2022-01-01")
    & (monthly["review_month"] <= "2023-09-01")
]

fig, ax = plt.subplots()

for category, group in recent.groupby("category"):
    ax.plot(
        group["review_month"],
        group["low_rating_rate"],
        label=category,
        marker="o",
        markersize=3,
        linewidth=1.8
    )

ax.legend()

finish(
    fig, ax,
    "Monthly Low-Rating Trends (2022-2023)",
    "Low-Rating Share",
    "05_monthly_low_rating.png",
    percent=True
)

# --------------------------------------------------
# Figure 6: Review text length
# --------------------------------------------------

text_plot = text.set_index("category")[
    ["median_length", "p95_length", "p99_length"]
].rename(columns={
    "median_length": "Median",
    "p95_length": "95th Percentile",
    "p99_length": "99th Percentile"
})

fig, ax = plt.subplots()

text_plot.plot(
    kind="bar",
    ax=ax
)

ax.tick_params(axis="x", rotation=0)
ax.legend()

finish(
    fig, ax,
    "Review Text Length Profile",
    "Characters",
    "06_text_length.png"
)

# --------------------------------------------------
# Figure 7: Product review volume distribution
# --------------------------------------------------

volume_plot = volume.set_index("category")[
    ["median_reviews", "mean_reviews", "p99_reviews"]
].rename(columns={
    "median_reviews": "Median",
    "mean_reviews": "Mean",
    "p99_reviews": "99th Percentile"
})

fig, ax = plt.subplots()

volume_plot.plot(
    kind="bar",
    ax=ax,
    logy=True
)

ax.tick_params(axis="x", rotation=0)
ax.legend()

finish(
    fig, ax,
    "Product Review Volume: Median, Mean and P99",
    "Reviews per Product (Log Scale)",
    "07_product_volume.png"
)

# --------------------------------------------------
# Figure 8: Top review-volume outliers
# --------------------------------------------------

top = (
    outliers
    .sort_values(
        ["category", "review_count"],
        ascending=[True, False]
    )
    .groupby("category")
    .head(5)
    .copy()
)

top["product_label"] = (
    top["category"] + " | " + top["parent_asin"]
)

top = top.sort_values("review_count")

fig, ax = plt.subplots(figsize=(12, 8))

ax.barh(
    top["product_label"],
    top["review_count"]
)

ax.xaxis.set_major_formatter(
    StrMethodFormatter("{x:,.0f}")
)

ax.set_title(
    "Top Review-Volume Outliers by Category",
    fontweight="bold",
    pad=18
)

ax.set_xlabel("Review Count")
ax.grid(axis="x", alpha=0.2)

fig.tight_layout()
fig.savefig(
    OUTPUT / "08_volume_outliers.png",
    bbox_inches="tight"
)

plt.close(fig)

# --------------------------------------------------
# Figure 9: Metadata missingness
# --------------------------------------------------

# Detect missing-count column names from Spark output.

def find_column(df, candidates):
    for name in candidates:
        if name in df.columns:
            return name

    raise KeyError(
        f"Expected one of {candidates}; "
        f"available columns: {list(df.columns)}"
    )


title_col = find_column(
    metadata,
    ["missing_title", "null_title",
     "missing_product_title", "null_product_title",
     "missing_title_count", "null_title_count"]
)

price_col = find_column(
    metadata,
    ["missing_price", "null_price",
     "missing_price_numeric", "null_price_numeric",
     "missing_price_count", "null_price_count"]
)

store_col = find_column(
    metadata,
    ["missing_store", "null_store",
     "missing_store_count", "null_store_count"]
)

missing = metadata.set_index("category")[
    [title_col, price_col, store_col]
].div(
    metadata.set_index("category")["product_count"],
    axis=0
)

missing.columns = [
    "Product Title",
    "Price",
    "Store"
]

fig, ax = plt.subplots()

missing.plot(
    kind="bar",
    ax=ax
)

ax.tick_params(axis="x", rotation=0)
ax.legend()

finish(
    fig, ax,
    "Product Metadata Missingness",
    "Missing Share",
    "09_metadata_missingness.png",
    percent=True
)

# --------------------------------------------------
# Figure 10: Duplicate removal
# --------------------------------------------------

audit["duplicate_rate"] = (
    audit["duplicate_rows_removed"]
    / audit["valid_before_dedup"]
)

fig, ax = plt.subplots()

bars = ax.bar(
    audit["category"],
    audit["duplicate_rate"]
)

ax.bar_label(
    bars,
    labels=[
        f"{v:.2%}"
        for v in audit["duplicate_rate"]
    ],
    padding=4
)

ax.set_ylim(
    0,
    audit["duplicate_rate"].max() * 1.2
)

finish(
    fig, ax,
    "Exact Duplicate Removal by Category",
    "Duplicate Share",
    "10_duplicate_removal.png",
    percent=True
)

# --------------------------------------------------
# Export EDA summary tables
# --------------------------------------------------

tables = {
    "category_overview": overview,
    "rating_distribution": ratings,
    "monthly_trends": monthly,
    "text_length_profile": text,
    "product_volume_profile": volume,
    "metadata_profile": metadata,
    "cleaning_audit": audit,
    "raw_data_quality": quality
}

for name, df in tables.items():
    df.to_csv(
        DATA / f"{name}.csv",
        index=False
    )

print("\nCATEGORY OVERVIEW")
print(overview.to_string(index=False))

print("\nTEXT LENGTH PROFILE")
print(text.to_string(index=False))

print("\nPRODUCT VOLUME PROFILE")
print(volume.to_string(index=False))

print("\nMETADATA PROFILE")
print(metadata.to_string(index=False))

print("\nCLEANING AUDIT")
print(audit.to_string(index=False))

print("\nALL EDA VISUALIZATIONS COMPLETED")

con.close()
