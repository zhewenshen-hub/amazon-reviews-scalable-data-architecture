# Identifying Persistent Negative Feedback in Amazon Reviews

*A Scalable Data Architecture for Product Risk Screening and Investigation Support*

University of Chicago | MS in Applied Data Science

Scalable Data Architecture - Final Project

## 1. Business Problem

E-commerce category managers and product quality teams need to identify products with persistent negative customer feedback and prioritize limited investigation resources.

**Business question:** How can category managers identify products with persistent negative customer feedback and prioritize them for further investigation?

The system supports three decisions:

- Identify products with sustained negative rating signals.
- Prioritize candidates for quality investigation and seller follow-up.
- Retrieve selected review evidence and explore complaint patterns.

Negative ratings are screening signals, not verified defects, sales or return rates. The system supports investigation rather than automated root-cause diagnosis.

## 2. Data Sources

Source: Amazon Reviews 2023, McAuley Lab.

https://amazon-reviews-2023.github.io/

Three categories are included:

- Electronics
- Home and Kitchen
- Clothing, Shoes and Jewelry

Both review records and corresponding product metadata
are used.

| Dataset | Size |
|---|---:|
| Review JSONL files | 81.84 GB |
| Product metadata JSONL files | 35.00 GB |
| Total raw data | 116.83 GB |

The most difficult acquisition challenge was transferring
more than 116 GB of data without depending on local
laptop storage.

A Compute Engine loader was used for direct cloud
acquisition and transfer to Google Cloud Storage.

The dataset is historical rather than a live review feed.
Raw review data is not redistributed in this repository.

## 3. Architecture and Technology Choices

See [Architecture and Pipeline](docs/architecture.md).

The system separates large-scale batch processing
from lightweight business-facing queries.

| Technology | Role and justification |
|---|---|
| GCS | Persistent storage independent of compute resources |
| Spark on Dataproc | Distributed processing of large datasets |
| Parquet | Columnar analytical storage and partition pruning |
| MongoDB Atlas | Flexible document storage and indexed serving |
| Atlas Search | Text search over review evidence |
| DuckDB | Independent SQL validation without a separate server |
| Claude MCP | Classification of unstructured complaint text |
| Streamlit | Interactive business-facing application |

Four course technologies are used: Spark, MongoDB Atlas,
DuckDB and Claude with MongoDB MCP.

## 4. Distributed Data Engineering

The Dataproc cluster used:

- One master and two worker nodes
- n2-standard-4 machines
- 4 vCPUs and 16 GB RAM per machine
- Spark 3.5.3
- Dataproc 2.2 Debian 12 image

Raw JSONL data was converted into projected Parquet
datasets totaling approximately 30.28 GB.

The reduction reflects both field projection and the
change in storage format, not compression alone.

| Layer | Main datasets |
|---|---|
| Bronze | Raw JSONL and staged Parquet |
| Silver | fact_review and dim_product |
| Gold | Product-month aggregates, enriched records, priority products, AI issue classifications and serving exports |

Logical schemas are documented in
[sql/data_model.sql](sql/data_model.sql).

### Cleaning Results

| Metric | Result |
|---|---:|
| Raw review records | 177,330,234 |
| Invalid rating records | 2 |
| Exact duplicates removed | 1,837,073 |
| Cleaned reviews | 175,493,159 |
| Product-month records | 59,469,564 |

Missing review text is retained for rating-based analysis
but excluded from text evidence and AI sampling.

Product metadata is joined using category and parent_asin.

Category-level review totals reconcile before and after
aggregation.

## 5. Exploratory Data Analysis

EDA covers:

- Review volume and rating distributions
- Monthly review trends
- Missing values
- Review text length
- Product review volume distributions
- Metadata price distributions
- Outliers and long-tail behavior
- Threshold sensitivity and temporal persistence

EDA informed the risk screening design.

Low-volume products have unstable negative rating rates.
Minimum review counts reduce this instability.

Price is excluded from core screening because of
substantial missingness.

September 2023 is excluded from the main risk analysis
because it is an incomplete observation month.

EDA scripts are in spark/ and visualization/.

## 6. Complex Analytical Queries

Spark SQL and DataFrame operations implement aggregation,
joins, conditional metrics, window functions and
gaps-and-islands analysis.

The main analysis period is January 2022 to August 2023.

A product is flagged when it has:

- At least 20 reviews per qualifying month
- At least 20% one-star or two-star reviews
- At least three consecutive qualifying months
- At least 100 reviews across the analysis period

These thresholds are EDA-informed screening heuristics,
not statistically validated defect criteria.

| Category | Flagged products |
|---|---:|
| Electronics | 1,494 |
| Home and Kitchen | 2,540 |
| Clothing, Shoes and Jewelry | 1,803 |
| Total | 5,837 |

Within each category, products are ranked by longest qualifying streak, total low-rating count and overall low-rating rate (all descending), with parent_asin as a deterministic tie-breaker.

Representative queries are documented in
[sql/analytical_queries.sql](sql/analytical_queries.sql).

The production implementation is in
spark/05_complex_queries.py.

## 7. MongoDB Serving and Search

The serving database contains bounded datasets rather
than the complete raw review corpus.

| Collection | Documents |
|---|---:|
| priority_products | 300 |
| product_month | 5,987 |
| review_evidence | 6,000 |
| ai_sample | 300 |
| validation_reviews | 15,951 |
| bridge_review_issue | 300 |

The top 100 priority products from each category
are selected for the interactive application.

Atlas Search indexes review titles and text,
with category and rating filters.

The index definition is stored in
mongodb/atlas_search_index.json.

## 8. AI-Assisted Complaint Classification

Claude Desktop accesses MongoDB through a read-only
MongoDB MCP server.

The AI sample contains 300 negative reviews balanced
across three categories and two rating levels.

- Development split: 240 reviews
- Held-out evaluation split: 60 reviews
- Complaint taxonomy: 10 classes

The taxonomy was refined using development examples
and frozen before evaluation.

| Evaluation metric | Result |
|---|---:|
| Reference label agreement | 78.33% |
| Matched reference labels | 47/60 |
| Macro F1, observed 9 classes | 0.797 |
| Macro F1, all 10 classes | 0.717 |
| Weighted F1 | 0.800 |
| Exact evidence substring match, all 300 reviews | 99.00% |

Reference labels were AI-assisted and human-reviewed,
rather than independently human-annotated.

The exact Claude model version was not recorded.

See [Classification Protocol](ai/classification_prompt.md).

## 9. Independent Validation

The same validation subset was analyzed using Spark SQL,
DuckDB SQL and MongoDB MQL.

The subset contains 20 Electronics product-month keys
from January 2023.

| Metric | Spark | DuckDB | MongoDB |
|---|---:|---:|---:|
| Review count | 15,951 | 15,951 | 15,951 |
| Low-rating count | 2,455 | 2,455 | 2,455 |
| Product-month keys | 20 | 20 | 20 |

All 20 keys passed the comparisons against Spark.
Count discrepancies were zero.

This validates the selected subset rather than every
record in the complete dataset.

Aggregate validation results are available in results/.

## 10. Business Findings

Electronics has the highest overall negative rating
share among the three categories.

Home and Kitchen has the largest number of products
meeting the persistent risk screening rule. This is an absolute count, not a comparable product risk incidence rate across categories.

Within the balanced AI classification sample:

- Electronics complaints emphasize functional failure.
- Home and Kitchen complaints emphasize durability
  and material quality.
- Clothing complaints emphasize sizing and fit.

These findings suggest different investigation
priorities for category managers.

AI complaint frequencies describe the selected sample,
not the full review population.

## 11. Dashboard

| Page | Data coverage |
|---|---|
| Overview | Aggregates from 175.49 million cleaned reviews |
| Risk Ranking | Top 300 products from 5,837 flagged products |
| Evidence Search | 6,000 selected negative reviews |
| AI Insights | 300 classified negative reviews |

Spark provides quantitative risk detection.
Claude provides complementary complaint interpretation.

## 12. Repository Structure

    spark/          Distributed processing and EDA
    sql/            Logical schemas and representative queries
    mongodb/        Import, indexing, search and MQL validation
    duckdb/         Independent SQL validation
    ai/             Classification and evaluation
    dashboard/      Streamlit application
    visualization/  EDA visualization code
    scripts/        Pipeline execution scripts
    results/        Aggregate analytical and validation results
    docs/           Architecture diagrams

## 13. Reproduction Instructions

### Prerequisites

- Google Cloud project with available trial credits
- Google Cloud CLI
- GCS bucket and Dataproc permissions
- Python 3
- MongoDB Atlas free-tier cluster
- Claude Desktop with MongoDB MCP support

Do not upgrade to paid resources solely to reproduce
this project. Monitor available trial credits.

### Step 1: Environment

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

export PROJECT_ID="YOUR_PROJECT_ID"
export BUCKET="YOUR_BUCKET_NAME"
export REGION="us-central1"
export CLUSTER="amazon-reviews-spark"

gcloud config set project "$PROJECT_ID"
```

### Step 2: Source Data

Acquire the three review files and corresponding
metadata files from the original dataset source.

Upload them using the directory structure required by `spark/01_ingest.py`:

```text
gs://YOUR_BUCKET_NAME/amazon-reviews/raw/
  review_categories/
    Electronics.jsonl
    Home_and_Kitchen.jsonl
    Clothing_Shoes_and_Jewelry.jsonl
  meta_categories/
    meta_Electronics.jsonl
    meta_Home_and_Kitchen.jsonl
    meta_Clothing_Shoes_and_Jewelry.jsonl
```

Direct cloud acquisition is recommended because of
the dataset size.

The source acquisition step requires manual setup.

### Step 3: Distributed Processing

```bash
bash scripts/create_cluster.sh
bash scripts/run_pipeline.sh
```

The pipeline writes staged data, cleaned tables,
analytical results and serving exports to GCS.

Existing outputs can be reused to avoid expensive
full-scale recomputation.

### Step 4: MongoDB and DuckDB

Configure an Atlas database user with appropriate
permissions for amazon_reviews.

Configure the Atlas network access list.

Set MONGODB_URI securely in the shell environment.
Never commit the connection string.

```bash
read -rsp "MongoDB URI: " MONGODB_URI
echo
export MONGODB_URI

bash scripts/run_serving.sh
```

### Step 5: Atlas Search

Create a search index in MongoDB Atlas:

- Database: amazon_reviews
- Collection: review_evidence
- Index name: review_text_search
- Definition: mongodb/atlas_search_index.json

Wait until the index is ready.

```bash
python mongodb/search_reviews.py
```

### Step 6: Claude MCP and AI Evaluation

Configure MongoDB MCP in Claude Desktop with
read-only access.

Follow ai/classification_prompt.md.

Prepare these local files:

    ai/human_evaluation.csv
    ai/claude_all_predictions.csv

The reference file requires review_key, category and
human_label. The prediction file requires review_key,
split, predicted_label and evidence.

Review-level files are excluded from version control.

```bash
bash scripts/run_ai_postprocessing.sh
```

This evaluates classification, generates issue statistics
and materializes the issue bridge table.

### Step 7: Dashboard

For a quick demonstration using existing outputs, skip cluster creation and distributed processing if the original GCS exports and Atlas collections remain available. Restore the local exports with:

```bash
mkdir -p exports
gcloud storage cp --recursive "gs://${BUCKET}/amazon-reviews/exports/*" exports/
```

Restore the local AI input files and run the AI postprocessing step if the AI results are missing. The repository alone does not contain all review-level inputs required for the full dashboard or exact AI reproduction.

```bash
streamlit run dashboard/app.py
```

MongoDB connectivity is required for live Atlas Search.

Local analytical exports and AI results must be
generated before launching the full dashboard.

### Step 8: Resource Cleanup

Delete unused Dataproc clusters to avoid unnecessary
charges.

```bash
gcloud dataproc clusters delete "$CLUSTER"     --region="$REGION"     --project="$PROJECT_ID"
```

The original workflow also configured idle deletion.
GCS data persists independently of the cluster.

## 14. Reproducibility and Limitations

Individual processing modules were executed successfully
during project development.

Shell and Python syntax checks were completed.

The consolidated execution scripts were assembled from
working modules, but a fresh-clone full end-to-end
rerun has not been performed.

Atlas Search configuration and Claude classification
include manual steps.

Additional limitations:

- Historical rather than real-time data
- Heuristic product risk thresholds
- Restricted evidence search coverage
- Small, non-representative AI sample
- AI-assisted evaluation reference labels
- Limited support for rare complaint classes
- No direct observation of defects, sales or returns
- No systematic detection of the same complaint type recurring across months for an individual product

Future work: extend validated complaint classification to the product-month-issue level, with product-oriented sampling and broader evidence coverage.

## 15. Security and Data Handling

Credentials are supplied through environment variables
or local application configuration.

Raw datasets, review-level evidence, credentials,
temporary files and local environments are excluded
from version control.

The repository contains source code, documentation
and selected aggregate analytical results.


### Raw Data Directory Structure

Upload review and metadata JSONL files to their respective GCS directories:

- `gs://${BUCKET}/amazon-reviews/raw/review_categories/`
- `gs://${BUCKET}/amazon-reviews/raw/meta_categories/`


### Key Analytical Queries

| Query | Implementation | Result |
|---|---|---|
| Product-month aggregation | `spark/04_join_aggregate.py` | 59,469,564 product-month records |
| Metadata join | `spark/04_join_aggregate.py` | 100% metadata coverage by cleaned review volume; zero category-level reconciliation differences |
| Threshold stability | `spark/03c_threshold_eda.py`, `spark/05_complex_queries.py` | 5,837 baseline candidates; sensitivity analysis across alternative thresholds |
| Persistent-risk streak detection | `spark/05_complex_queries.py` | 5,837 flagged products; 300 prioritized products |
| Atlas Search | `mongodb/search_reviews.py` | Four keyword queries returned five documents each |
| Cross-engine validation | `duckdb/validate.py`, `mongodb/validate_mql.py` | 20/20 keys matched Spark; 15,951 reviews and 2,455 low-rating reviews |
