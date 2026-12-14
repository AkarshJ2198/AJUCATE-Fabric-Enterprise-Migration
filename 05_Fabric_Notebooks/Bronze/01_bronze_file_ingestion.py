# Fabric notebook starter – Day 2 Bronze file ingestion
# Copy these cells into a Fabric notebook attached to lh_manufacturing_bronze.
# Paths below assume the uploaded files are under the attached Lakehouse Files area.

from pyspark.sql import functions as F
from pyspark.sql.types import *
from datetime import datetime, timezone

SOURCE_DIR = "Files/Source/Initial_Load"
BATCH_ID = "BATCH_INITIAL_001"

SOURCE_TABLES = {
    "Customer.csv": "bronze_customer",
    "Product.csv": "bronze_product",
    "Supplier.csv": "bronze_supplier",
    "Plant.csv": "bronze_plant",
    "SalesOrder.csv": "bronze_salesorder",
    "SalesOrderDetail.csv": "bronze_salesorderdetail",
    "InventoryMovement.csv": "bronze_inventorymovement",
    "Production.csv": "bronze_production",
}

def ingest_csv_to_bronze(file_name: str, table_name: str, batch_id: str = BATCH_ID):
    """Read one CSV, attach lineage metadata, and write an initial Bronze Delta table."""
    source_path = f"{SOURCE_DIR}/{file_name}"

    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)  # Training convenience; use explicit schemas in production.
        .csv(source_path)
    )

    enriched = (
        df.withColumn("_source_file", F.lit(file_name))
          .withColumn("_ingestion_timestamp", F.current_timestamp())
          .withColumn("_batch_id", F.lit(batch_id))
    )

    # Overwrite is intentionally used only for this initial-load lab.
    enriched.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table_name)

    return enriched.count()

# Run the initial ingestion for all eight files.
load_results = []
for file_name, table_name in SOURCE_TABLES.items():
    row_count = ingest_csv_to_bronze(file_name, table_name)
    load_results.append((file_name, table_name, row_count))

display(spark.createDataFrame(load_results, ["source_file", "target_table", "row_count"]))

# Validation: compare with dataset pack v1.0.0.
expected_counts = {
    "bronze_customer": 20,
    "bronze_product": 12,
    "bronze_supplier": 8,
    "bronze_plant": 4,
    "bronze_salesorder": 25,
    "bronze_salesorderdetail": 50,
    "bronze_inventorymovement": 30,
    "bronze_production": 20,
}

actual_counts = {
    table_name: spark.table(table_name).count()
    for table_name in SOURCE_TABLES.values()
}

for table_name, expected in expected_counts.items():
    actual = actual_counts[table_name]
    print(f"{table_name}: expected={expected}, actual={actual}, pass={actual == expected}")

# Key checks – these are training assertions, not a complete production quality framework.
customer_null_keys = spark.table("bronze_customer").filter(F.col("CustomerID").isNull() | (F.trim(F.col("CustomerID")) == "")).count()
order_duplicate_keys = (
    spark.table("bronze_salesorder")
    .groupBy("SalesOrderID").count()
    .filter(F.col("count") > 1).count()
)

assert customer_null_keys == 0, f"Customer null/blank keys found: {customer_null_keys}"
assert order_duplicate_keys == 0, f"Duplicate SalesOrderID groups found: {order_duplicate_keys}"

print("Day 2 Bronze ingestion and basic validation completed.")
