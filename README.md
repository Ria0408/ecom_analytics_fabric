# E-Commerce Medallion Pipeline on Microsoft Fabric

An end-to-end analytics pipeline for a synthetic e-commerce business. Messy daily batch files (duplicates, late-arriving updates, late refunds, changing prices and customer tiers) are landed in a **Bronze** layer, cleaned into **Silver**, modelled into a **Gold star schema with SCD Type 2 history**, tested with 30 automated data tests, and reported in **Power BI**.

**Stack:** Microsoft Fabric (OneLake Lakehouse, Fabric Data Warehouse) · PySpark notebook · dbt-core 1.12 with dbt-fabric 1.10 · Power BI · Python

![Executive dashboard](powerbi/dashboard.png)

---

## Architecture

```mermaid
flowchart LR
    G[Python generator<br/>daily batches] --> F[OneLake Files<br/>raw/entity/dt=date]
    F --> N[Fabric notebook<br/>nb_bronze_ingest]
    N --> B[(Bronze<br/>Lakehouse Delta tables)]
    B --> S[(Silver<br/>dbt staging models<br/>incremental merge)]
    S --> I[Intermediate<br/>int_order_items_enriched]
    I --> Gd[(Gold star schema<br/>Fabric Warehouse)]
    Gd --> P[Power BI]
```

| Layer | Where it lives | What happens here |
|---|---|---|
| **Bronze** | Lakehouse `lh_ecom_bronze_silver`, tables `bronze_*` | Raw data exactly as received. All columns stay strings. Adds `_ingested_at`, `_source_file`, `_batch_date`. Duplicates are kept on purpose (audit trail). |
| **Silver** | Warehouse `wh_ecom_gold`, schema `silver` | Type casting, timestamp and currency standardisation, deduplication. Built by dbt as **incremental merge** models, so re-runs never create duplicates. |
| **Gold** | Warehouse `wh_ecom_gold`, schema `gold` | Star schema: one fact table and three dimensions, with SCD Type 2 on customers and products. |

> **Design note:** the dbt-fabric adapter targets the Fabric *Warehouse*, not the Lakehouse. So Bronze stays in the Lakehouse, and dbt reads it with a cross-database query (`lh_ecom_bronze_silver.dbo.bronze_*`) and writes Silver and Gold into the Warehouse.

---

## Star schema (Gold)

```mermaid
erDiagram
    dim_customer ||--o{ fact_order_items : customer_key
    dim_product  ||--o{ fact_order_items : product_key
    dim_date     ||--o{ fact_order_items : order_date_key
```

| Table | Grain (one row per...) | Notes |
|---|---|---|
| `fact_order_items` | **order line item** (`order_item_id`) | Gross, refund and net amount in INR. Dimension keys resolved *as of order time*. Currently 1,263 rows. |
| `dim_customer` | customer **per period in which tier and city were constant** | SCD Type 2: `valid_from`, `valid_to`, `is_current`. |
| `dim_product` | product **per period in which category and price were constant** | SCD Type 2, so "Top Categories" uses the category at the time of sale. |
| `dim_date` | calendar day | 1,000-day spine generated in SQL. |

Supporting models: `stg_orders` (one row per order), `stg_order_items` (per line item), `stg_refunds` (per refund), `stg_customers` and `stg_products` (per version, history kept), `int_order_items_enriched` (items joined to orders and refunds, converted to INR).

![SCD Type 2 example](pipeline_docs/scd2_example.png)

*Customer `C00010` was Gold until 2026-12-16, then Bronze. Orders placed before that date stay linked to the Gold row.*

---

## Data problems injected, and how each is handled

The generator (`data_generator/generate_data.py`) is deterministic: a fixed seed plus the run date produce byte-identical files, so every batch is reproducible.

| Problem in the source data | Handled by |
|---|---|
| Duplicate order, item and refund rows | `ROW_NUMBER()` partitioned by the business key, newest row wins (Silver) |
| Late order status updates (orders from 1-3 days earlier re-sent) | Incremental **merge** on `order_id`: the newer version replaces the old row |
| Refunds arriving 1-14 days after the order, some partial | Joined to the line item by `order_item_id`, never by date |
| Two timestamp formats (`2026-12-01 10:00:00` and ISO `...T...Z`) | Normalised in staging with `TRY_CAST` |
| Mixed currencies (INR and USD) | Converted to INR in the intermediate layer (rate is a dbt variable) |
| Null and mixed-case emails | Trimmed, blanks to NULL, lower-cased |
| Customer tier / city and product price / category changing over time | SCD Type 2 dimensions |

### Edge cases worth calling out

1. **Late refunds.** A refund can land 10 days after the order. Because it is attached through `order_item_id` and the fact table is rebuilt on every run, the net amount of the original order line is corrected automatically.
2. **Order placed before the customer record was stamped.** On a customer's signup day an order can have an earlier timestamp than the customer row, which would produce an orphaned key. The first version of every SCD2 customer and product is therefore valid from `1900-01-01`, and the `relationships` tests confirm no orphans.
3. **Late status update overwriting an old order.** Handled by the incremental merge key plus the "newest `updated_at` wins" rule. `unique` tests on every Silver key prove no duplicates survive.

---

## Data quality

30 dbt tests, all passing:

- `unique` and `not_null` on every key (staging and Gold)
- `relationships`: every fact row has a valid customer, product and date key (no orphans)
- `accepted_values` on `order_status` and customer `tier`
- Custom singular tests (`dbt_project/tests/`):
  - `assert_net_equals_gross_minus_refund`: net amount = gross - refund (within 1 paisa)
  - `assert_no_negative_net_revenue`: a refund can never exceed the sale
  - `assert_one_current_row_per_customer`: exactly one `is_current = 1` row per customer

---

## Metrics (Power BI)

| Metric | Definition |
|---|---|
| Gross Revenue | Sum of line amounts in INR, excluding cancelled orders |
| Refunds | Sum of refund amounts in INR |
| Net Revenue | Gross Revenue - Refunds |
| Refund Rate % | Refunds / Gross Revenue |
| New vs Repeat Customer Revenue | Split on `is_first_order` (customer's first order vs later orders) |

All revenue is attributed to the **order date**: a refund issued 10 days later reduces the revenue of the day the order was placed. Cancelled orders stay in the fact table with `is_cancelled = 1` and are excluded in the measures.

![Power BI model](powerbi/model.png)

---

## Repository layout

```
fabric-ecom-analytics/
├── data_generator/       # deterministic synthetic batch generator
├── notebooks/            # bronze_ingest.py - Fabric PySpark notebook (raw files -> Bronze Delta)
├── dbt_project/
│   ├── models/
│   │   ├── staging/      # Silver: cleaned, typed, deduplicated (incremental)
│   │   ├── intermediate/ # order items + refunds + currency conversion
│   │   └── marts/        # Gold: dim_customer, dim_product, dim_date, fact_order_items
│   ├── macros/           # schema naming (silver / gold)
│   └── tests/            # custom singular SQL tests
├── pipeline_docs/        # screenshots and design notes
└── powerbi/              # .pbix report and screenshots
```

---

## How to run it

**1. Generate data** (backfill, then one batch per day):

```bash
cd data_generator
python generate_data.py --start-date 2026-12-01 --end-date 2026-12-16 --out-dir ./output
python generate_data.py --run-date 2026-12-17 --out-dir ./output
```

**2. Land and load Bronze.** Upload `output/raw/...` to the Lakehouse under `Files/raw/<entity>/dt=YYYY-MM-DD/`, then run `notebooks/bronze_ingest.py` as a Fabric notebook with the Lakehouse attached. Set `BATCH_DATE` to load one day, or leave it as `None` to load everything. The load is idempotent: a batch is deleted and re-inserted, never doubled.

**3. Build Silver and Gold with dbt:**

```bash
pip install dbt-fabric
az login --allow-no-subscriptions
cd dbt_project
dbt build          # runs 10 models and 30 tests
```

Requires ODBC Driver 18 for SQL Server and a `~/.dbt/profiles.yml` pointing at the Warehouse SQL endpoint with `authentication: CLI`.

---

## Orchestration

A Fabric Data Factory pipeline (`p1_ecom_daily`) processes one day end to end. It takes a `Run_date` parameter and runs two activities in order:

1. **Ingest Bronze**: runs the `nb_bronze_ingest` notebook with `BATCH_DATE = Run_date`, loading that day's raw files into the Bronze Delta tables.
2. **dbt build**: runs only if ingestion succeeded. It starts the Fabric dbt job (`dbt_ecom1`), which builds all 10 models and runs all 30 tests.

If ingestion fails (for example, the day's files are missing), the dbt step is not started, so missing or broken input never reaches Silver or Gold.

![Successful pipeline run](pipeline_docs/pipeline_run.png)

![Failed ingestion stops the pipeline before dbt](pipeline_docs/pipeline_failure.png)

---

## Design decisions

- **Why Bronze keeps everything as strings.** Bronze must not reinterpret data. Typing and cleaning belong in staging, so any bug can be traced back to the untouched source file.
- **Why Silver is incremental but Gold is rebuilt.** A refund arriving today changes the net amount of an order placed up to 14 days ago, so old fact rows have to be recomputed. Silver processes only new batches, and Gold is small enough to rebuild on every run.
- **Why SCD2 is derived from full history.** Customer and product versions are kept in staging and collapsed into validity ranges with `LAG` / `LEAD` in the dimension, so a full rebuild gives the same result every time.
- **Why the exchange rate is a variable.** `usd_to_inr` is set in `dbt_project.yml` and matches the rate the generator uses.

## Limitations and next steps

- Synthetic data only; the exchange rate is fixed rather than date-specific.
- Email changes are not tracked as history (only tier, city, category and price are).
- Possible extensions: date-based FX rates, an incremental fact table with a refund look-back window, dbt source freshness checks, and CI that runs `dbt build` on every pull request.
