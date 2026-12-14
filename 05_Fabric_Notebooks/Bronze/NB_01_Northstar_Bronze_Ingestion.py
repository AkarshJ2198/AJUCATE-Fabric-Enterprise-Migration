# Fabric Notebook: NB_01_Northstar_Bronze_Ingestion
# Attach lh_northstar_manufacturing before running.
# Source files must be uploaded to Files/Source/Initial_Load.

from pyspark.sql import functions as F

SOURCE_DIR = "Files/Source/Initial_Load"
BATCH_ID = "NORTHSTAR_INITIAL_001"

SOURCE_TABLES = {
    "Customer.csv": "bronze_customer",
    "Product.csv": "bronze_product",
    "Supplier.csv": "bronze_supplier",
    "Plant.csv": "bronze_plant",
    "SalesOrder.csv": "bronze_salesorder",
    "SalesOrderDetail.csv": "bronze_salesorderdetail",
    "InventoryMovement.csv": "bronze_inventorymovement",
    "Production.csv": "bronze_production"
}

# Cell 1 – Inspect landing files
from notebookutils import mssparkutils
display(mssparkutils.fs.ls(SOURCE_DIR))

# Cell 2 – Preview one source file
customer_preview = (
    spark.read.option("header", True)
    .option("inferSchema", True)
    .csv(f"{SOURCE_DIR}/Customer.csv")
)
print("Customer rows:", customer_preview.count())
customer_preview.printSchema()
display(customer_preview.limit(10))

# Cell 3 – Generic Bronze ingestion function
def load_bronze(file_name: str, table_name: str, batch_id: str = BATCH_ID) -> int:
    source_df = (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .csv(f"{SOURCE_DIR}/{file_name}")
    )
    bronze_df = (
        source_df
        .withColumn("_source_file", F.lit(file_name))
        .withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_ingestion_timestamp", F.current_timestamp())
    )
    (bronze_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table_name))
    return source_df.count()

# Cell 4 – Execute the initial load
load_summary = []
for source_file, target_table in SOURCE_TABLES.items():
    row_count = load_bronze(source_file, target_table)
    load_summary.append((source_file, target_table, row_count))

display(spark.createDataFrame(
    load_summary, ["SourceFile", "BronzeTable", "RowsLoaded"]
).orderBy("BronzeTable"))

# Cell 5 – Validate expected counts for compact dataset v1.0.0
EXPECTED_COUNTS = {
    "bronze_customer": 20,
    "bronze_product": 12,
    "bronze_supplier": 8,
    "bronze_plant": 4,
    "bronze_salesorder": 25,
    "bronze_salesorderdetail": 50,
    "bronze_inventorymovement": 30,
    "bronze_production": 20
}
count_results = []
for table_name, expected in EXPECTED_COUNTS.items():
    actual = spark.table(table_name).count()
    count_results.append((table_name, expected, actual, expected == actual))

count_df = spark.createDataFrame(
    count_results, ["TableName", "ExpectedRows", "ActualRows", "Passed"]
)
display(count_df.orderBy("TableName"))
failed = count_df.filter(~F.col("Passed")).count()
assert failed == 0, f"{failed} Bronze count checks failed."

# Cell 6 – Validate lineage and key conditions
display(
    spark.table("bronze_customer")
    .select("_source_file", "_batch_id", "_ingestion_timestamp")
    .distinct()
)

null_customer_keys = spark.table("bronze_customer").filter(
    F.col("CustomerID").isNull() | (F.trim("CustomerID") == "")
).count()

duplicate_order_groups = (
    spark.table("bronze_salesorder")
    .groupBy("SalesOrderID").count()
    .filter(F.col("count") > 1).count()
)

assert null_customer_keys == 0, f"Customer null/blank keys: {null_customer_keys}"
assert duplicate_order_groups == 0, f"Duplicate order key groups: {duplicate_order_groups}"

print("Bronze ingestion and validation completed.")
