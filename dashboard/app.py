import os
import glob
from pathlib import Path

import duckdb
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from pymongo import MongoClient

# =====================================================
# Configuration
# =====================================================

ROOT = Path(__file__).resolve().parents[1]

st.set_page_config(
    page_title="Amazon Product Risk Monitor",
    page_icon="📊",
    layout="wide"
)

MAROON = "#862633"

COLORS = [
    "#862633",
    "#527D9B",
    "#639B85",
    "#C07959",
    "#786D9B",
    "#A8A8A8"
]

CATEGORY_NAMES = {
    "Electronics": "Electronics",
    "Home_and_Kitchen": "Home & Kitchen",
    "Clothing_Shoes_and_Jewelry":
        "Clothing, Shoes & Jewelry"
}

CATEGORIES = list(CATEGORY_NAMES.keys())

ISSUE_NAMES = {
    "functional_failure": "Functional Failure",
    "durability_quality": "Durability / Quality",
    "fit_sizing": "Fit / Sizing",
    "performance": "Performance",
    "shipping_damage": "Shipping Damage",
    "description_mismatch": "Description Mismatch",
    "service_value": "Service / Value",
    "missing_or_incomplete": "Missing Components",
    "usability_setup": "Usability / Setup",
    "other_unclear": "Other / Unclear"
}

st.markdown("""
<style>
.block-container {
    padding-top: 2rem;
    padding-bottom: 2rem;
}
[data-testid="stMetricValue"] {
    color: #862633;
}
</style>
""", unsafe_allow_html=True)


# =====================================================
# Data access
# =====================================================

@st.cache_data
def load_export(name):
    con = duckdb.connect()

    folder = ROOT / "exports" / name

    json_path = str(folder / "part-*.json")
    csv_path = str(folder / "part-*.csv")

    try:
        if glob.glob(json_path):
            return con.read_json(json_path).df()

        if glob.glob(csv_path):
            return con.read_csv(csv_path).df()

        raise FileNotFoundError(str(folder))

    finally:
        con.close()


@st.cache_data
def load_result(name):
    return pd.read_csv(ROOT / "results" / name)


@st.cache_resource
def get_database():
    uri = os.environ.get("MONGODB_URI")

    if not uri:
        return None

    client = MongoClient(
        uri,
        serverSelectionTimeoutMS=10000
    )

    client.admin.command("ping")

    return client["amazon_reviews"]


def get_collection_data(collection, category):
    db = get_database()

    if db is None:
        raise RuntimeError(
            "MONGODB_URI is not configured."
        )

    records = list(
        db[collection].find(
            {"category": category},
            {"_id": 0}
        )
    )

    return pd.DataFrame(records)


def format_category(df):
    df = df.copy()

    df["category_name"] = df["category"].map(
        CATEGORY_NAMES
    )

    return df


def style_chart(fig):
    fig.update_layout(
        template="plotly_white",
        margin=dict(l=20, r=20, t=45, b=20),
        legend_title_text="",
        font=dict(size=13)
    )

    return fig


# =====================================================
# Sidebar
# =====================================================

st.sidebar.title("Risk Monitor")

page = st.sidebar.radio(
    "Navigation",
    [
        "Overview",
        "Product Risk Ranking",
        "Review Evidence Search",
        "AI Complaint Insights"
    ]
)

st.sidebar.divider()

st.sidebar.caption(
    "Amazon Reviews 2023 | McAuley Lab"
)

st.sidebar.caption(
    "Scalable Data Architecture"
)

st.sidebar.caption(
    "University of Chicago"
)

st.sidebar.divider()

try:
    db = get_database()

    if db is not None:
        st.sidebar.success("MongoDB Atlas connected")
    else:
        st.sidebar.warning("MongoDB URI not configured")

except Exception:
    db = None
    st.sidebar.error("MongoDB connection unavailable")


# =====================================================
# Page 1: Overview
# =====================================================

if page == "Overview":

    st.title("Amazon Product Risk Monitor")

    st.markdown(
        "Identify products with persistent negative "
        "feedback and support targeted quality investigations."
    )

    overview = format_category(
        load_export("category_overview")
    )

    monthly = format_category(
        load_export("monthly_trends")
    )

    validation = load_export("query_validation")

    priority = load_export("priority_products")

    total_reviews = int(
        overview["review_count"].sum()
    )

    total_products = int(
        overview["product_count"].sum()
    )

    total_low = int(
        overview["low_rating_count"].sum()
    )

    risk_count = int(
        validation["actual_count"].sum()
    )

    c1, c2, c3, c4 = st.columns(4)

    c1.metric("Raw Data Processed", "116.83 GB")
    c2.metric("Clean Reviews", f"{total_reviews/1e6:.2f}M")
    c3.metric("Products", f"{total_products/1e6:.2f}M")
    c4.metric(
        "Overall Low-rating Share",
        f"{total_low/total_reviews:.2%}"
    )

    st.divider()

    st.subheader("Category Overview")

    left, right = st.columns(2)

    with left:
        fig = px.bar(
            overview,
            x="category_name",
            y="review_count",
            color="category_name",
            color_discrete_sequence=COLORS,
            title="Review Volume by Category",
            labels={
                "category_name": "Category",
                "review_count": "Reviews"
            }
        )

        fig.update_layout(showlegend=False)

        st.plotly_chart(
            style_chart(fig),
            use_container_width=True
        )

    with right:
        fig = px.bar(
            overview,
            x="category_name",
            y="low_rating_rate",
            color="category_name",
            color_discrete_sequence=COLORS,
            title="Historical Low-rating Share",
            labels={
                "category_name": "Category",
                "low_rating_rate": "Low-rating Share"
            }
        )

        fig.update_yaxes(tickformat=".0%")
        fig.update_layout(showlegend=False)

        st.plotly_chart(
            style_chart(fig),
            use_container_width=True
        )

    st.subheader("Historical Review Trends")

    monthly["review_month"] = pd.to_datetime(
        monthly["review_month"]
    )

    monthly = monthly.sort_values("review_month")

    period = st.radio(
        "Time window",
        ["Analysis Period", "Full History"],
        horizontal=True
    )

    if period == "Analysis Period":
        monthly = monthly[
            monthly["review_month"].between(
                "2022-01-01", "2023-08-31"
            )
        ]

    fig = px.line(
        monthly,
        x="review_month",
        y="review_count",
        color="category_name",
        color_discrete_sequence=COLORS,
        title="Monthly Review Volume",
        labels={
            "review_month": "Month",
            "review_count": "Reviews",
            "category_name": "Category"
        }
    )

    st.plotly_chart(
        style_chart(fig),
        use_container_width=True
    )

    fig = px.line(
        monthly,
        x="review_month",
        y="low_rating_rate",
        color="category_name",
        color_discrete_sequence=COLORS,
        title="Monthly Low-rating Share",
        labels={
            "review_month": "Month",
            "low_rating_rate": "Low-rating Share",
            "category_name": "Category"
        }
    )

    fig.update_yaxes(tickformat=".0%")

    st.plotly_chart(
        style_chart(fig),
        use_container_width=True
    )

    st.divider()

    st.subheader("Risk Screening Results")

    a, b, c = st.columns(3)

    a.metric("Flagged Products", f"{risk_count:,}")
    b.metric("Priority Products", len(priority))
    c.metric("Searchable Reviews", "6,000")

    st.caption(
        "Risk screening uses January 2022 through "
        "August 2023. Low ratings are 1–2 stars. "
        "Flagged products are screening candidates, "
        "not verified defective products."
    )


# =====================================================
# Page 2: Product Risk Ranking
# =====================================================

elif page == "Product Risk Ranking":

    st.title("Product Risk Ranking")

    st.markdown(
        "Investigate products with persistent "
        "high low-rating shares."
    )

    st.caption(
        "Screening rules: at least 20 reviews per month, "
        "at least 20% low ratings, at least three "
        "consecutive qualifying months, and at least "
        "100 reviews during the analysis period."
    )

    category = st.selectbox(
        "Product Category",
        CATEGORIES,
        format_func=lambda x: CATEGORY_NAMES[x]
    )

    if db is not None:
        try:
            products = get_collection_data(
                "priority_products",
                category
            )
            st.caption("Data source: MongoDB Atlas")

        except Exception:
            products = load_export("priority_products")
            products = products[
                products["category"] == category
            ]
            st.warning("Using exported snapshot.")
    else:
        products = load_export("priority_products")
        products = products[
            products["category"] == category
        ]
        st.warning("Using exported snapshot.")

    if products.empty:
        st.warning("No products available.")
        st.stop()

    products = products.sort_values("priority_rank")

    top_n = st.slider(
        "Products to display",
        min_value=10,
        max_value=100,
        value=20,
        step=10
    )

    display = products.head(top_n)[[
        "priority_rank",
        "parent_asin",
        "product_title",
        "max_streak",
        "total_reviews",
        "total_low_ratings",
        "low_rating_rate"
    ]].copy()

    display["low_rating_rate"] *= 100

    st.dataframe(
        display,
        hide_index=True,
        use_container_width=True,
        column_config={
            "priority_rank": "Rank",
            "parent_asin": "Product ID",
            "product_title": "Product",
            "max_streak": "Consecutive Months",
            "total_reviews": "Total Reviews",
            "total_low_ratings": "Low Ratings",
            "low_rating_rate":
                st.column_config.NumberColumn(
                    "Low-rating Share",
                    format="%.2f%%"
                )
        }
    )

    st.divider()

    st.subheader("Product Investigation")

    options = products.set_index(
        "parent_asin"
    ).to_dict("index")

    selected = st.selectbox(
        "Select a product",
        list(options.keys()),
        format_func=lambda x: (
            f"#{options[x]['priority_rank']} | "
            f"{str(options[x].get('product_title', x))[:90]}"
            f" | {x}"
        )
    )

    product = options[selected]

    st.write(
        product.get("product_title", selected)
    )

    c1, c2, c3, c4 = st.columns(4)

    c1.metric(
        "Priority Rank",
        int(product["priority_rank"])
    )

    c2.metric(
        "Longest Risk Streak",
        f"{int(product['max_streak'])} months"
    )

    c3.metric(
        "Total Reviews",
        f"{int(product['total_reviews']):,}"
    )

    c4.metric(
        "Low-rating Share",
        f"{float(product['low_rating_rate']):.2%}"
    )

    st.caption(
        f"Longest streak: {product['streak_start']} "
        f"to {product['streak_end']}"
    )

    if db is not None:
        trend = pd.DataFrame(list(
            db["product_month"].find(
                {
                    "category": category,
                    "parent_asin": selected
                },
                {"_id": 0}
            )
        ))
    else:
        trend = load_export("product_month")
        trend = trend[
            (trend["category"] == category) &
            (trend["parent_asin"] == selected)
        ]

    if not trend.empty:

        trend["review_month"] = pd.to_datetime(
            trend["review_month"]
        )

        trend = trend.sort_values("review_month")

        fig = go.Figure()

        fig.add_trace(go.Scatter(
            x=trend["review_month"],
            y=trend["low_rating_rate"],
            mode="lines+markers",
            name="Low-rating Share",
            line=dict(color=MAROON, width=3)
        ))

        fig.add_hline(
            y=0.20,
            line_dash="dash",
            line_color="gray",
            annotation_text="20% screening threshold"
        )

        fig.update_yaxes(tickformat=".0%")

        fig.update_layout(
            title="Product Monthly Low-rating Share",
            xaxis_title="Month",
            yaxis_title="Low-rating Share"
        )

        st.plotly_chart(
            style_chart(fig),
            use_container_width=True
        )

        fig = px.bar(
            trend,
            x="review_month",
            y="review_count",
            title="Product Monthly Review Volume",
            color_discrete_sequence=[MAROON]
        )

        fig.add_hline(
            y=20,
            line_dash="dash",
            annotation_text="Minimum 20 reviews"
        )

        st.plotly_chart(
            style_chart(fig),
            use_container_width=True
        )

    st.subheader("Supporting Review Evidence")

    if db is not None:
        evidence = pd.DataFrame(list(
            db["review_evidence"].find(
                {
                    "category": category,
                    "parent_asin": selected
                },
                {"_id": 0}
            ).sort("review_month", -1).limit(20)
        ))
    else:
        evidence = load_export("review_evidence")
        evidence = evidence[
            (evidence["category"] == category) &
            (evidence["parent_asin"] == selected)
        ].sort_values(
            "review_month",
            ascending=False
        ).head(20)

    st.caption(
        "Bounded negative-review evidence, "
        "not all reviews for the product."
    )

    if evidence.empty:
        st.info("No exported evidence available.")
    else:
        for _, r in evidence.iterrows():

            title = str(r.get("title", "Review"))

            with st.expander(
                f"{r['rating']} stars | "
                f"{r['review_month']} | {title[:100]}"
            ):
                st.write(r.get("text", ""))


# =====================================================
# Page 3: MongoDB Atlas Search
# =====================================================

elif page == "Review Evidence Search":

    st.title("Review Evidence Search")

    st.markdown(
        "Search negative-review evidence using "
        "MongoDB Atlas Search."
    )

    st.caption(
        "Search corpus: 6,000 bounded review documents "
        "from the 300 priority products."
    )

    category = st.selectbox(
        "Category",
        CATEGORIES,
        format_func=lambda x: CATEGORY_NAMES[x]
    )

    examples = {
        "Electronics": "battery",
        "Home_and_Kitchen": "broken",
        "Clothing_Shoes_and_Jewelry": "too small"
    }

    query = st.text_input(
        "Complaint keywords",
        value=examples[category],
        key=f"search_{category}"
    )

    limit = st.slider(
        "Maximum results",
        5, 30, 10, 5
    )

    if st.button("Search Reviews", type="primary"):

        if db is None:
            st.error(
                "MongoDB Atlas connection is required "
                "for live full-text search."
            )

        elif not query.strip():
            st.warning("Enter a search term.")

        else:

            pipeline = [
                {
                    "$search": {
                        "index": "review_text_search",
                        "compound": {
                            "must": [
                                {
                                    "text": {
                                        "query": query,
                                        "path": [
                                            "title", "text"
                                        ]
                                    }
                                }
                            ],
                            "filter": [
                                {
                                    "equals": {
                                        "path": "category",
                                        "value": category
                                    }
                                },
                                {
                                    "range": {
                                        "path": "rating",
                                        "lte": 2
                                    }
                                }
                            ]
                        }
                    }
                },
                {"$limit": limit},
                {
                    "$project": {
                        "_id": 0,
                        "parent_asin": 1,
                        "rating": 1,
                        "review_month": 1,
                        "title": 1,
                        "text": 1,
                        "score": {
                            "$meta": "searchScore"
                        }
                    }
                }
            ]

            try:
                matches = list(
                    db["review_evidence"].aggregate(
                        pipeline
                    )
                )

                st.success(
                    f"{len(matches)} results returned "
                    "by MongoDB Atlas Search."
                )

                for i, r in enumerate(matches, 1):

                    with st.container(border=True):

                        st.markdown(
                            f"**{i}. "
                            f"{r.get('title', 'Review')}**"
                        )

                        st.caption(
                            f"Product: {r['parent_asin']} | "
                            f"Rating: {r['rating']} | "
                            f"Month: {r['review_month']} | "
                            f"Search score: {r['score']:.2f}"
                        )

                        st.write(r.get("text", ""))

            except Exception:
                st.error(
                    "Atlas Search failed. Check the "
                    "connection and search index."
                )


# =====================================================
# Page 4: AI Complaint Insights
# =====================================================

elif page == "AI Complaint Insights":

    st.title("AI Complaint Insights")

    st.markdown(
        "Claude-assisted complaint classification "
        "using MongoDB MCP."
    )

    overall = load_result("ai_issue_overall.csv")

    category_df = format_category(
        load_result("ai_issue_by_category.csv")
    )

    classified = load_result(
        "ai_classified_reviews.csv"
    )

    summary = load_result(
        "ai_classification_summary.csv"
    ).iloc[0]

    c1, c2, c3, c4 = st.columns(4)

    c1.metric(
        "Classified Reviews",
        int(summary["classified_reviews"])
    )

    c2.metric(
        "Classification Agreement",
        "78.33%"
    )

    c3.metric(
        "Macro F1 (9 Classes)",
        "0.797"
    )

    c4.metric(
        "Evidence Match",
        f"{summary['evidence_match_rate']:.0%}"
    )

    st.caption(
        "Evaluation: 60 held-out samples with "
        "LLM-assisted, human-reviewed reference labels. "
        "Agreement is not independently established "
        "human-label accuracy."
    )

    st.divider()

    overall["issue_name"] = overall[
        "primary_issue"
    ].map(ISSUE_NAMES)

    overall = overall.sort_values("review_count")

    fig = px.bar(
        overall,
        x="review_count",
        y="issue_name",
        orientation="h",
        title="Overall Complaint Themes",
        color_discrete_sequence=[MAROON],
        labels={
            "review_count": "Sample Reviews",
            "issue_name": "Complaint Theme"
        }
    )

    st.plotly_chart(
        style_chart(fig),
        use_container_width=True
    )

    category_df["issue_name"] = category_df[
        "primary_issue"
    ].map(ISSUE_NAMES)

    fig = px.bar(
        category_df,
        x="category_name",
        y="share",
        color="issue_name",
        barmode="stack",
        title="Complaint Themes by Category",
        labels={
            "category_name": "Category",
            "share": "Sample Share",
            "issue_name": "Complaint Theme"
        }
    )

    fig.update_yaxes(tickformat=".0%")

    st.plotly_chart(
        style_chart(fig),
        use_container_width=True
    )

    st.subheader("Business Interpretation")

    c1, c2, c3 = st.columns(3)

    with c1:
        st.metric("Electronics", "36%")
        st.write("Functional failure")
        st.caption("Investigate product reliability.")

    with c2:
        st.metric("Home & Kitchen", "40%")
        st.write("Durability / Quality")
        st.caption("Investigate materials and workmanship.")

    with c3:
        st.metric("Clothing", "38%")
        st.write("Fit / Sizing")
        st.caption("Review sizing and product descriptions.")

    st.divider()

    st.subheader("Explore Classified Evidence")

    category = st.selectbox(
        "Category",
        CATEGORIES,
        format_func=lambda x: CATEGORY_NAMES[x]
    )

    subset = classified[
        classified["category"] == category
    ].copy()

    subset["issue_name"] = subset[
        "primary_issue"
    ].map(ISSUE_NAMES)

    issue = st.selectbox(
        "Complaint Theme",
        ["All"] + sorted(
            subset["issue_name"].unique().tolist()
        )
    )

    if issue != "All":
        subset = subset[
            subset["issue_name"] == issue
        ]

    st.dataframe(
        subset[[
            "parent_asin",
            "rating",
            "issue_name",
            "evidence",
            "evidence_exact_match"
        ]],
        hide_index=True,
        use_container_width=True
    )

    st.warning(
        "These findings describe 300 stratified "
        "negative-review samples from priority products. "
        "They are not population-wide complaint estimates."
    )


# =====================================================
# Footer
# =====================================================

st.divider()

st.caption(
    "Amazon Reviews 2023 · Spark · GCS · Parquet · "
    "MongoDB Atlas Search · DuckDB · Claude MCP"
)
