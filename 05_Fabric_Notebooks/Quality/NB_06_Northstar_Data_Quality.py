# Fabric Notebook: NB_06_Northstar_Data_Quality
# Attach lh_northstar_manufacturing. Run Bronze/Silver/Gold notebooks first.
from pyspark.sql import functions as F
from datetime import datetime

RUN_ID = "DQ_20260401_001"

# Cell 1 – Initialize validation results table
if not spark.catalog.tableExists("etl_validation_results"):
    schema = """
    RunID STRING, EntityName STRING, RuleName STRING, Severity STRING,
    Passed BOOLEAN, ActualValue STRING, ExpectedValue STRING,
    RunTimestamp TIMESTAMP
    """
    spark.createDataFrame([], schema).write.format("delta").saveAsTable(
        "etl_validation_results"
    )

# Cell 2 – Load invalid records and classify them
invalid = (
    spark.read.option("header", True).option("inferSchema", True)
    .csv("Files/Source/Invalid_Records/Customer_Invalid_20260401.csv")
    .withColumn("CreditLimit", F.col("CreditLimit").cast("decimal(12,2)"))
)
quarantine = (
    invalid.withColumn(
        "DQReason",
        F.when(F.col("CustomerID").isNull() | (F.trim("CustomerID") == ""),
               "MISSING_CUSTOMER_ID")
         .when(F.col("CreditLimit").isNull() | (F.col("CreditLimit") < 0),
               "INVALID_CREDIT_LIMIT")
         .otherwise("OTHER")
    )
)
(quarantine.write.format("delta").mode("overwrite")
 .option("overwriteSchema", "true")
 .saveAsTable("silver_quarantine_customer_day6"))
display(quarantine)

# Cell 3 – Define reusable rule result helper
results = []
def record(entity, rule, severity, passed, actual, expected):
    results.append((
        RUN_ID, entity, rule, severity, bool(passed),
        str(actual), str(expected), datetime.utcnow()
    ))

# Cell 4 – Null and uniqueness checks
customer = spark.table("silver_customer")
null_keys = customer.filter(F.col("CustomerID").isNull()).count()
duplicate_keys = customer.groupBy("CustomerID").count().filter(F.col("count") > 1).count()
record("Customer", "CUSTOMER_ID_NOT_NULL", "ERROR", null_keys == 0, null_keys, 0)
record("Customer", "CUSTOMER_ID_UNIQUE", "ERROR", duplicate_keys == 0, duplicate_keys, 0)

# Cell 5 – Product validity check
product = spark.table("silver_product")
bad_price = product.filter(
    F.col("UnitCost").isNull() | F.col("ListPrice").isNull()
    | (F.col("UnitCost") < 0) | (F.col("ListPrice") < 0)
).count()
record("Product", "PRICE_VALIDITY", "ERROR", bad_price == 0, bad_price, 0)

# Cell 6 – Referential integrity check
orders = spark.table("silver_salesorder")
details = spark.table("silver_salesorderdetail")
orphan_lines = (
    details.select("SalesOrderID").distinct()
    .join(orders.select("SalesOrderID").distinct(), "SalesOrderID", "left_anti")
    .count()
)
record("SalesOrderDetail", "ORDER_HEADER_EXISTS", "ERROR",
       orphan_lines == 0, orphan_lines, 0)

# Cell 7 – Reconciliation checks
pairs = [
    ("Customer", "bronze_customer", "silver_customer"),
    ("Product", "bronze_product", "silver_product"),
    ("Supplier", "bronze_supplier", "silver_supplier"),
    ("Plant", "bronze_plant", "silver_plant"),
    ("SalesOrder", "bronze_salesorder", "silver_salesorder"),
    ("SalesOrderDetail", "bronze_salesorderdetail", "silver_salesorderdetail"),
    ("InventoryMovement", "bronze_inventorymovement", "silver_inventorymovement"),
    ("Production", "bronze_production", "silver_production")
]
for entity, source_table, target_table in pairs:
    source_count = spark.table(source_table).count()
    target_count = spark.table(target_table).count()
    # Count parity is a warning-style rule; cleansing/quarantine can legitimately reduce Silver.
    record(entity, "BRONZE_SILVER_COUNT_PARITY", "WARN",
           source_count == target_count, target_count, source_count)

# Cell 8 – Persist results
result_schema = """
RunID STRING, EntityName STRING, RuleName STRING, Severity STRING,
Passed BOOLEAN, ActualValue STRING, ExpectedValue STRING, RunTimestamp TIMESTAMP
"""
result_df = spark.createDataFrame(results, result_schema)
(result_df.write.format("delta").mode("append").saveAsTable("etl_validation_results"))
display(result_df.orderBy("Severity", "EntityName", "RuleName"))

# Cell 9 – Fail the run if any ERROR rule failed
critical_failures = result_df.filter(
    (F.col("Severity") == "ERROR") & (~F.col("Passed"))
).count()
assert critical_failures == 0, f"{critical_failures} critical data quality checks failed."

# Cell 10 – Inspect a query plan
sales = spark.table("gold_fact_sales")
plan_df = (
    sales.filter(F.col("OrderDate") >= F.lit("2026-02-01"))
    .groupBy("PlantID")
    .agg(F.sum("NetSalesAmount").alias("NetSales"))
)
plan_df.explain("formatted")
display(plan_df)
print("Data quality checks completed.")
