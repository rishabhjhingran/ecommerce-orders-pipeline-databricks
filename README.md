# 📦 E-Commerce Orders & Customers Pipeline — Databricks Jobs

[![Databricks](https://img.shields.io/badge/Databricks-Jobs_Orchestration-FF3621?style=flat&logo=databricks)](https://community.cloud.databricks.com)
[![PySpark](https://img.shields.io/badge/PySpark-Medallion_Architecture-E25A1C?style=flat&logo=apachespark&logoColor=white)](https://spark.apache.org)
[![Delta Lake](https://img.shields.io/badge/Delta_Lake-ACID_Transactions-003366?style=flat)](https://delta.io)

A production-style multi-task Databricks Job pipeline that processes **customer and order data** through a full Bronze → Silver → Gold Medallion architecture, orchestrated with parameterised widgets and task value passing between notebooks.

---

## 🏗️ Pipeline Architecture

```
CSV Files (orders1.csv, orders2.csv, orders3.csv, orders4.csv)
CSV Files (customers1.csv, customers2.csv)
city_state.json (enrichment reference)
           │
           ▼
┌─────────────────────────────────────────────────────────┐
│                    BRONZE LAYER                         │
│  orders_bronze    ← Raw CSV ingestion (inferSchema)     │
│  customers_bronze ← SQL-based ingestion with SCD filter │
└──────────────────────────┬──────────────────────────────┘
                           │
                           ▼
┌─────────────────────────────────────────────────────────┐
│                    SILVER LAYER                         │
│  orders_silver_cleaned  ← Type casting, column rename   │
│  orders_deduplicated    ← ROW_NUMBER() window dedup     │
│  orders_silver_enriched ← Joined with customer data     │
│  customers_silver_cleaned ← SCD filter (end_date null)  │
│  customers_silver_enriched ← Joined with city_state JSON│
└──────────────────────────┬──────────────────────────────┘
                           │
                           ▼
┌─────────────────────────────────────────────────────────┐
│                     GOLD LAYER                          │
│  sales_by_city     ← Total sales grouped by city/state  │
│  state_wise_sales  ← Filtered + flagged (target_city)   │
└─────────────────────────────────────────────────────────┘
```

---

## ✨ Key Features

| Feature | Implementation |
|---|---|
| **Parameterised notebooks** | All notebooks receive `catalog_name`, `bronze_schema`, `silver_schema`, `gold_schema` via `dbutils.widgets.get()` — reusable across environments |
| **Duplicate detection** | `ROW_NUMBER()` window function partitioned by `order_id`, ordered by `order_date DESC` to deterministically keep the latest record |
| **Task value passing** | `dbutils.jobs.taskValues.set('duplicates_found', ...)` passes boolean between job tasks to conditionally run deduplication |
| **SCD-style filtering** | Customer silver layer filters `end_date IS NULL` to keep only current active customer records |
| **Stream enrichment** | Customers enriched by left-joining with `city_state.json` reference data from a Databricks Volume |
| **Gold aggregation** | `sales_by_city` groups by city/state with `SUM(total_amount)` across the inner-joined orders + customers dataset |
| **State-level flagging** | `state_wise_sales` adds a boolean `target_city` flag (`total_sales > 10000`) for downstream prioritisation |

---

## 📁 Repository Structure

```
ecommerce-orders-pipeline-databricks/
│
├── notebooks/
│   ├── ingestion_and_setup/
│   │   ├── TableCreationAndVolumeForDemo.py   # Volume/table setup
│   │   └── TheoryAndLogic.py                 # Architecture notes
│   │
│   ├── bronze/
│   │   ├── orders_bronze.py                  # CSV → orders_bronze Delta table
│   │   └── customers_bronze.sql              # SQL-based customer ingestion
│   │
│   ├── silver/
│   │   ├── orders_silver_cleaned.py          # Type casting + column rename
│   │   ├── orders_deduplicate_records.py     # ROW_NUMBER() window dedup
│   │   ├── order_no_duplicates.py            # Dedup filter + write
│   │   ├── customers_cleaned.py              # SCD end_date filter + select
│   │   └── customers_enriched.py             # city_state JSON join
│   │
│   └── gold/
│       ├── sales_by_city.py                  # City/state total sales aggregation
│       └── state_wise_details.py             # State filter + target_city flag
│
├── python_files/
│   ├── city_wise_gold.py                     # Standalone city gold script
│   └── state_wise_gold.py                    # Standalone state gold script
│
├── sql_files/
│   └── customers_bronze.sql                  # SQL ingestion notebook
│
├── datasets/
│   ├── orders1.csv                           # Order records batch 1
│   ├── orders2.csv                           # Order records batch 2
│   ├── orders3.csv                           # Order records batch 3
│   ├── orders4.csv                           # Order records batch 4
│   ├── customers.csv                         # Customer master data
│   └── city_state.json                       # City-to-state enrichment lookup
│
└── README.md
```

---

## 🔑 Key Technical Decisions

**Why `ROW_NUMBER()` for deduplication instead of `dropDuplicates()`?**
The orders dataset has the same `order_id` appearing across multiple CSV files (simulating incremental batch loads). `dropDuplicates()` is non-deterministic — it doesn't guarantee which record is kept. `ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY order_date DESC)` deterministically keeps the most recent record, which is the correct business rule.

**Why pass `duplicates_found` as a task value between job tasks?**
In a real Databricks Job with multiple tasks, you don't want to always run the deduplication step if there's nothing to deduplicate. `dbutils.jobs.taskValues.set()` lets the downstream task conditionally execute based on what the upstream task found — this is the production pattern for conditional task branching in Databricks Jobs.

**Why filter `end_date IS NULL` in the customers Silver layer?**
The customers source data uses a slowly changing dimension pattern where historical records have an `end_date` populated. Filtering `end_date IS NULL` keeps only the current active version of each customer — this is the SCD Type 2 read pattern.

**Why use `LEFT JOIN` for city_state enrichment?**
Not all customer city fields will have a matching entry in the `city_state.json` reference. An `INNER JOIN` would silently drop customers from cities not in the lookup, skewing the Gold layer totals. `LEFT JOIN` preserves all customers and lets the Gold layer filter `city IS NOT NULL AND state IS NOT NULL` explicitly.

---

## 🚀 How to Run

### Prerequisites
- Databricks Community Edition workspace
- Upload CSV files to a Databricks Volume at `/Volumes/<catalog>/<schema>/jobs/orders/`
- Upload `city_state.json` to `/Volumes/<catalog>/<schema>/jobs/states/`

### Job Parameters (set as widgets)
```
catalog_name    = workspace
bronze_schema   = jobs_bronze
silver_schema   = jobs_silver
gold_schema     = jobs_gold
orders_vol      = /Volumes/workspace/lakeflow_jobs/jobs/orders/
current_job_run_time = <job run timestamp>
state_param     = Maharashtra   # (or any state in your data)
```

### Task Execution Order
```
1. TableCreationAndVolumeForDemo  → creates schemas and volumes
2. orders_bronze                  → ingests CSV to Bronze
3. customers_bronze               → SQL ingestion to Bronze
4. orders_silver_cleaned          → type casting, dedup check → sets duplicates_found
5. order_no_duplicates (conditional) → runs only if duplicates_found = True
6. customers_cleaned              → SCD filter to Silver
7. customers_enriched             → city_state join to Silver
8. sales_by_city                  → Gold aggregation
9. state_wise_details             → state filter + flag
```

---

## 📊 Sample Output

**Gold: sales_by_city**
| city | state | total_sales |
|---|---|---|
| Mumbai | Maharashtra | 284,500.00 |
| Bangalore | Karnataka | 198,300.00 |
| Chennai | Tamil Nadu | 152,100.00 |

**Gold: state_wise_sales (Maharashtra)**
| city | state | total_sales | target_city |
|---|---|---|---|
| Mumbai | Maharashtra | 284,500.00 | true |
| Pune | Maharashtra | 8,200.00 | false |

---

## 🔗 Related Projects

- [Structured Streaming Pipeline](https://github.com/rishabhjhingran/structured-streaming-databricks)
- [Delta Lake Concepts Deep Dive](https://github.com/rishabhjhingran/delta-lake-concepts-databricks)

---

*Built by [Rishabh Jhingran](https://github.com/rishabhjhingran) · Databricks Certified Data Engineer Professional*
