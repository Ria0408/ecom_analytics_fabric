# Fabric notebook: raw files -> Bronze Delta tables
# Paste each "# %% CELL" block into its own notebook cell.
# Attach lakehouse lh_ecom_bronze_silver as the DEFAULT lakehouse before running.

# %% CELL 1 (mark this as the "parameter cell" via the cell's ... menu -> Toggle parameter cell)
BATCH_DATE = None   # None = load every dt= folder; or "2026-12-17" to load one day

# %% CELL 2 - ingest
from pyspark.sql import functions as F

RAW = "Files/raw"
ENTITIES = {            # entity folder -> file format
    "orders": "csv",
    "order_items": "json",
    "customers": "csv",
    "products": "csv",
    "refunds": "csv",
}
dt_glob = BATCH_DATE if BATCH_DATE else "*"


def read_raw(entity, fmt):
    path = f"{RAW}/{entity}/dt={dt_glob}/*"
    if fmt == "csv":
        # inferSchema off -> every column stays a string (raw payload is not reinterpreted)
        return spark.read.option("header", True).option("inferSchema", False).csv(path)
    # NDJSON; primitivesAsString keeps numbers exactly as written in the file
    return spark.read.option("primitivesAsString", "true").json(path)


for entity, fmt in ENTITIES.items():
    df = (read_raw(entity, fmt)
          .withColumn("_ingested_at", F.current_timestamp())
          .withColumn("_source_file", F.input_file_name())
          .withColumn("_batch_date",
                      F.regexp_extract(F.input_file_name(), r"dt=(\d{4}-\d{2}-\d{2})", 1)))

    table = f"bronze_{entity}"
    if spark.catalog.tableExists(table):
        # idempotent reload: remove the batch(es) we are about to write, then append
        dates = [r[0] for r in df.select("_batch_date").distinct().collect()]
        in_list = ",".join(f"'{d}'" for d in dates)
        spark.sql(f"DELETE FROM {table} WHERE _batch_date IN ({in_list})")
        df.write.format("delta").mode("append").saveAsTable(table)
    else:
        df.write.format("delta").mode("overwrite").saveAsTable(table)

    print(f"{table}: loaded {df.count()} rows")

# %% CELL 3 - verify (row counts per table and per batch day)
for entity in ENTITIES:
    print(entity)
    spark.sql(f"""
        SELECT _batch_date, COUNT(*) AS row_count
        FROM bronze_{entity}
        GROUP BY _batch_date
        ORDER BY _batch_date
    """).show(30, truncate=False)

# %% CELL 4 - prove Bronze kept the raw mess (duplicates must still be here)
spark.sql("""
    SELECT order_id, COUNT(*) AS copies
    FROM bronze_orders
    GROUP BY order_id
    HAVING COUNT(*) > 1
    ORDER BY copies DESC
""").show(10, truncate=False)
