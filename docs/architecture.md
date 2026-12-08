# System Architecture

## End-to-End Pipeline

```mermaid
flowchart TD
    A[Amazon Reviews 2023] --> B[Compute Engine Acquisition]
    B --> C[Google Cloud Storage]
    C --> D[Spark Ingestion]
    D --> E[Cleaning and Deduplication]
    E --> F[EDA]
    E --> G[Product-Month Aggregation and Join]
    G --> H[Threshold Analysis]
    F -. Design Decisions .-> I[Risk Screening]
    H -. Threshold Selection .-> I
    G --> I
    I --> J[Serving and Validation Exports]
    J --> K[MongoDB Atlas]
    J --> L[DuckDB Validation]
    J --> M[Local Analytical Results]
    K --> N[Atlas Search]
    K --> O[MQL Validation]
    K --> P[Claude via MongoDB MCP]
    P --> Q[AI Evaluation and Postprocessing]
    Q --> R[Issue Bridge Table]
    Q --> S[AI Summary Statistics]
    R --> K
    L --> T[Cross-Engine Validation]
    O --> T
    J --> T
    K --> U[Streamlit Dashboard]
    N --> U
    M --> U
    S --> U
    U --> V[Category Manager Decisions]
```

## Data Layers

```mermaid
flowchart TD
    subgraph Bronze
        A[Raw JSONL - 116.83 GB]
        A --> B[Staged Parquet - 30.28 GB]
    end
    subgraph Silver
        C[fact_review - 175.49M reviews]
        D[dim_product]
    end
    subgraph Gold
        E[agg_product_month - 59.47M rows]
        F[enriched_product_month]
        G[Priority Products]
        H[bridge_review_issue]
        I[Serving Exports]
    end
    B --> C
    B --> D
    C --> E
    E --> F
    D --> F
    F --> G
    G --> I
    C --> I
    I --> J[MongoDB Atlas]
    J --> K[Claude MCP]
    K --> H
    H --> J
```

Bronze, Silver and Gold are logical layers implemented
through GCS prefixes and Parquet datasets.

## Technology Responsibilities

| Technology | Responsibility |
|---|---|
| Compute Engine | Direct cloud data acquisition |
| GCS | Persistent object storage |
| Spark / Dataproc | Distributed batch processing |
| MongoDB Atlas | Document serving and indexed queries |
| Atlas Search | Full-text evidence retrieval |
| DuckDB | Independent SQL validation and local analytics |
| Claude MCP | AI-assisted complaint classification |
| Streamlit | Interactive business dashboard |

Atlas Search configuration and Claude classification
include manual steps.
