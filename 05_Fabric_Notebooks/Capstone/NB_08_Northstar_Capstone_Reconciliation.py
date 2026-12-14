# Fabric Notebook: NB_08_Northstar_Capstone_Reconciliation
# Attach lh_northstar_manufacturing. Execute after the full capstone pipeline.
from pyspark.sql import functions as F
from datetime import datetime

CAPSTONE_RUN_ID = "NORTHSTAR_CAPSTONE_001"

# Cell 1 – Confirm required medallion assets
required = [
    "bronze_customer", "bronze_product", "bronze_supplier", "bronze_plant",
    "bronze_salesorder", "bronze_salesorderdetail",
    "bronze_inventorymovement", "bronze_production",
    "silver_customer", "silver_product", "silver_salesorder",
    "silver_salesorderdetail", "silver_inventorymovement", "silver_production",
    "gold_dim_customer", "gold_dim_product", "gold_dim_plant",
    "gold_dim_supplier", "gold_dim_date",
    "gold_fact_sales", "gold_fact_inventory", "gold_fact_production"
]
missing = [name for name in required if not spark.catalog.tableExists(name)]
print("Missing assets:", missing)
assert len(missing) == 0, "Required capstone assets are missing."

# Cell 2 – Bronze/Silver count reconciliation
entity_pairs = [
    ("Customer", "bronze_customer", "silver_customer"),
    ("Product", "bronze_product", "silver_product"),
    ("Supplier", "bronze_supplier", "silver_supplier"),
    ("Plant", "bronze_plant", "silver_plant"),
    ("SalesOrder", "bronze_salesorder", "silver_salesorder"),
    ("SalesOrderDetail", "bronze_salesorderdetail", "silver_salesorderdetail"),
    ("InventoryMovement", "bronze_inventorymovement", "silver_inventorymovement"),
    ("Production", "bronze_production", "silver_production")
]
recon = []
for entity, bronze_table, silver_table in entity_pairs:
    bronze_count = spark.table(bronze_table).count()
    silver_count = spark.table(silver_table).count()
    recon.append((entity, bronze_count, silver_count, bronze_count - silver_count))
recon_df = spark.createDataFrame(
    recon, ["Entity", "BronzeRows", "SilverRows", "Difference"]
)
display(recon_df)

# Cell 3 – Gold expected grains
grain_checks = [
    ("Sales", "gold_fact_sales", "SalesOrderDetailID"),
    ("Inventory", "gold_fact_inventory", "InventoryMovementID"),
    ("Production", "gold_fact_production", "ProductionID")
]
grain_results = []
for entity, table_name, key_col in grain_checks:
    df = spark.table(table_name)
    total = df.count()
    distinct_keys = df.select(key_col).distinct().count()
    grain_results.append((entity, total, distinct_keys, total == distinct_keys))
grain_df = spark.createDataFrame(
    grain_results, ["Fact", "Rows", "DistinctGrainKeys", "Passed"]
)
display(grain_df)
assert grain_df.filter(~F.col("Passed")).count() == 0

# Cell 4 – Business KPI outputs
sales_kpi = spark.table("gold_fact_sales").agg(
    F.countDistinct("SalesOrderID").alias("OrderCount"),
    F.sum("Quantity").alias("UnitsSold"),
    F.round(F.sum("GrossAmount"), 2).alias("GrossSales"),
    F.round(F.sum("DiscountAmount"), 2).alias("DiscountAmount"),
    F.round(F.sum("NetSalesAmount"), 2).alias("NetSales")
)
production_kpi = spark.table("gold_fact_production").agg(
    F.sum("PlannedUnits").alias("PlannedUnits"),
    F.sum("ProducedUnits").alias("ProducedUnits"),
    F.sum("RejectedUnits").alias("RejectedUnits")
)
display(sales_kpi)
display(production_kpi)

# Cell 5 – SCD Type 2 current-row check, when table exists
if spark.catalog.tableExists("silver_customer_scd2"):
    current_rows = spark.table("silver_customer_scd2").filter(F.col("IsCurrent") == True)
    current_duplicates = current_rows.groupBy("CustomerID").count().filter(F.col("count") != 1)
    display(current_duplicates)
    assert current_duplicates.count() == 0

# Cell 6 – Save capstone evidence snapshot
evidence = [(
    CAPSTONE_RUN_ID,
    int(spark.table("gold_fact_sales").count()),
    int(spark.table("gold_fact_inventory").count()),
    int(spark.table("gold_fact_production").count()),
    "RECONCILED",
    datetime.utcnow()
)]
evidence_df = spark.createDataFrame(
    evidence,
    "RunID STRING, SalesFactRows LONG, InventoryFactRows LONG, "
    "ProductionFactRows LONG, OverallStatus STRING, CapturedAt TIMESTAMP"
)
(evidence_df.write.format("delta").mode("append")
 .saveAsTable("capstone_evidence_log"))
display(spark.table("capstone_evidence_log").orderBy(F.col("CapturedAt").desc()))

print("Capstone reconciliation completed. Review any count differences before sign-off.")
