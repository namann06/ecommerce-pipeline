# E-Commerce End-to-End Medallion Lakehouse Pipeline on Databricks & PySpark

An enterprise-grade, end-to-end data engineering project implementing a Medallion Lakehouse Architecture on Databricks. The pipeline cleanses, standardizes, and structures multi-currency e-commerce order transactions and dimension datasets, building a BI-ready star schema reporting database.

---

## 1. Project Architecture

This project is built around the **Medallion Architecture (Bronze -> Silver -> Gold)**, managing transactional data lifecycle, data quality enforcement, and denormalization.

```
+---------------------------------------------------------------------------------+
|                                  LANDING ZONE                                   |
|                          (Raw CSV Files in UC Volumes)                          |
+---------------------------------------------------------------------------------+
                                         |
                                         v
+---------------------------------------------------------------------------------+
|                     BRONZE LAYER (Raw Ingestion / Append-Only)                  |
|  - Raw CSV data ingested exactly as-is into Delta tables                        |
|  - All fields read as String to guarantee ingestion robustness                  |
|  - Auditing metadata added (`_source_file`, `ingested_at` lineage)              |
+---------------------------------------------------------------------------------+
                                         |
                                         v
+---------------------------------------------------------------------------------+
|               SILVER LAYER (Cleaned / Conformed / Validated)                    |
|  - Strict schema casting & datatype validation                                  |
|  - String cleaning, unit removal ("305g" -> 305), decimal fix ("22,2" -> 22.2)  |
|  - Composite business key deduplication (`order_id` + `item_seq`)                |
|  - Casing normalization & spelling correction maps                              |
|  - Advanced Date & Timestamp parsing (coalescing fallback patterns)             |
+---------------------------------------------------------------------------------+
                                         |
                                         v
+---------------------------------------------------------------------------------+
|                   GOLD LAYER (BI & Analytics Ready Star Schema)                 |
|  - Denormalized lookup tables (Products joined with Brands and Categories)      |
|  - Geographical customer grouping (States mapped to Sales Reporting Regions)    |
|  - Time-Intelligence dimensions with weekend flags and surrogate keys           |
|  - Financial computations (gross, discount, tax, net sale amounts)              |
|  - Currency standardization (standardizing USD, AUD, GBP, SGD to INR base)      |
+---------------------------------------------------------------------------------+
```

---

## 2. Core Technologies & Concepts Demonstrated

* **Apache Spark & PySpark SQL API**: Used for scalable, distributed data processing, projections, conditional waterfalls, and date-time manipulation.
* **Databricks Unity Catalog**: Implementing a three-level namespace governance model (`catalog.schema.table`) separating environment catalogs from `bronze`, `silver`, and `gold` database namespaces.
* **Delta Lake Internals**:
  * **ACID Transactions**: Atomic schema-overwrite tables.
  * **Schema Evolution**: Using `mergeSchema` configurations.
  * **Deletion Vectors**: Performance updates bypassing expensive file-rewrite copies.
* **Spark Optimization & Query Planning**:
  * **Logical vs. Physical Plans**: Analysing physical nodes via `.explain("formatted")`.
  * **Shuffle Elimination**: Partitioning by key (`.repartition(N, key)`) to bypass shuffles for downstream window partition functions and aggregates.
  * **Broadcast Hash Join (BHJ)**: Broadcasting tiny lookups (like exchange rates) to eliminate network shuffles across executors.
  * **Photon Engine**: Vectorized C++ engine utilization on Databricks runtimes (`PhotonScan`, `PhotonShuffleExchangeSink`).

---

## 3. Repository Directory Structure

```directory
└── project_assets/
    └── project_assets/
        ├── 0_data/                            # Mock raw data feeds (CSV formats)
        ├── 1_codes/
        │   └── project_ecommerce/
        │       ├── 1_setup/
        │       │   └── setup_catalog.ipynb    # Unity Catalog & Medallion schema DDL
        │       ├── 2_medallion_processing_dim/
        │       │   ├── 1_dim_bronze.ipynb     # Dimension Bronze ingestion
        │       │   ├── 2_dim_silver.ipynb     # Dimension cleansing and validation
        │       │   └── 3_dim_gold.ipynb       # Dimension denormalization & geo-region mapping
        │       └── 3_medallion_processing_fact/
        │           ├── 1_fact_bronze.ipynb    # Fact transactional raw ingestion
        │           ├── 2_fact_silver.ipynb    # Fact timestamp coalesce & quantity fixes
        │           └── 3_fact_gold.ipynb      # Fact financial metric calculations & currency standardization
        └── resources/                         # Diagram resources and documentation assets
```

---

## 4. Setup & Deployment Guide

To run this pipeline inside your own Databricks Workspace:

### Step 1: Clone or Import to Databricks
1. Go to your Databricks Workspace.
2. Select **Workspace** -> **Users** -> **[Your User]** -> right-click -> **Import**.
3. Import this repository folder (either as a Git Repo integration or upload a ZIP file of the notebooks).

### Step 2: Establish the Catalogs
1. Attach your cluster (Runtime 13.x+ recommended for best Unity Catalog support).
2. Execute [setup_catalog.ipynb](project_assets/project_assets/1_codes/project_ecommerce/1_setup/setup_catalog.ipynb) to create the `ecommerce` catalog and the `bronze`, `silver`, and `gold` schemas.

### Step 3: Populate landing source files
1. Upload the mock data files located under `0_data/` to a Unity Catalog volume (e.g. `/Volumes/ecommerce/source_data/raw/`).

### Step 4: Run the Medallion Pipeline
1. Run the dimensions notebooks under `2_medallion_processing_dim/` in order (1 -> 2 -> 3).
2. Run the facts notebooks under `3_medallion_processing_fact/` in order (1 -> 2 -> 3).
3. Validate results in `ecommerce.gold` schema via SQL query:
   ```sql
   SELECT * FROM ecommerce.gold.gld_fact_order_items LIMIT 10;
   ```
