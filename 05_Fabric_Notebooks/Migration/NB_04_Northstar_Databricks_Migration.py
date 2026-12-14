# Fabric Notebook: NB_04_Northstar_Databricks_Migration
# Attach lh_northstar_manufacturing. Run Day 2 first.
from pyspark.sql import functions as F
from delta.tables import DeltaTable

# Cell 1 – Fabric notebook parameters (mark this cell as Parameters in the UI if available)
process_date = "2026-04-01"
batch_id = "BATCH_20260401"
print(process_date, batch_id)

# Cell 2 – Initialize SCD Type 2 target once
if not spark.catalog.tableExists("silver_customer_scd2"):
    seed = (
        spark.table("bronze_customer")
        .withColumn("StartDate", F.to_date("EffectiveDate"))
        .withColumn("EndDate", F.lit(None).cast("date"))
        .withColumn("IsCurrent", F.lit(True))
    )
    (seed.write.format("delta").mode("overwrite")
     .option("overwriteSchema", "true")
     .saveAsTable("silver_customer_scd2"))

# Cell 3 – Read incoming customer changes
changes = (
    spark.read.option("header", True).option("inferSchema", True)
    .csv("Files/Source/Incremental_Load/Customer_Changes_20260401.csv")
    .withColumn("CreditLimit", F.col("CreditLimit").cast("decimal(12,2)"))
    .withColumn("EffectiveDate", F.to_date("EffectiveDate"))
    .withColumn("IsActive", F.col("IsActive").cast("boolean"))
)

current = spark.table("silver_customer_scd2").filter(F.col("IsCurrent") == True)
comparison = changes.alias("s").join(current.alias("t"), "CustomerID", "left")

tracked_diff = (
    F.col("t.CustomerID").isNull()
    | (F.coalesce(F.col("s.CustomerName") != F.col("t.CustomerName"), F.lit(False)))
    | (F.coalesce(F.col("s.Segment") != F.col("t.Segment"), F.lit(False)))
    | (F.coalesce(F.col("s.City") != F.col("t.City"), F.lit(False)))
    | (F.coalesce(F.col("s.State") != F.col("t.State"), F.lit(False)))
    | (F.coalesce(F.col("s.CreditLimit") != F.col("t.CreditLimit"), F.lit(False)))
    | (F.coalesce(F.col("s.IsActive") != F.col("t.IsActive"), F.lit(False)))
)
changed = comparison.filter(tracked_diff).select("s.*").dropDuplicates(["CustomerID"])
display(changed)

# Cell 4 – Expire current version for changed existing keys
changed_keys = changed.select("CustomerID", "EffectiveDate").distinct()
target = DeltaTable.forName(spark, "silver_customer_scd2")
(target.alias("t")
 .merge(changed_keys.alias("s"),
        "t.CustomerID = s.CustomerID AND t.IsCurrent = true")
 .whenMatchedUpdate(set={
     "EndDate": "date_sub(s.EffectiveDate, 1)",
     "IsCurrent": "false"
 })
 .execute())

# Cell 5 – Build rows matching the complete target schema, including lineage columns
target_columns = spark.table("silver_customer_scd2").columns
new_versions = (
    changed
    .withColumn("StartDate", F.col("EffectiveDate"))
    .withColumn("EndDate", F.lit(None).cast("date"))
    .withColumn("IsCurrent", F.lit(True))
    .withColumn("_source_file", F.lit("Customer_Changes_20260401.csv"))
    .withColumn("_batch_id", F.lit(batch_id))
    .withColumn("_ingestion_timestamp", F.current_timestamp())
)
# Select only target columns to prevent schema mismatch from ChangeType/BatchID fields.
new_versions = new_versions.select(*target_columns)

# Idempotency guard: append only if this batch has not already created a current version.
already_loaded = (
    spark.table("silver_customer_scd2")
    .filter(F.col("_batch_id") == batch_id)
    .select("CustomerID").distinct()
)
to_insert = new_versions.join(already_loaded, "CustomerID", "left_anti")
(to_insert.write.format("delta").mode("append").saveAsTable("silver_customer_scd2"))

# Cell 6 – Validate exactly one current version per customer
current_counts = (
    spark.table("silver_customer_scd2")
    .filter(F.col("IsCurrent") == True)
    .groupBy("CustomerID").count()
)
duplicate_current = current_counts.filter(F.col("count") != 1)
display(duplicate_current)
assert duplicate_current.count() == 0, "A customer has zero or multiple current records."

display(
    spark.table("silver_customer_scd2")
    .filter(F.col("CustomerID").isin(changed.select("CustomerID").rdd.flatMap(lambda x: x).collect()))
    .orderBy("CustomerID", "StartDate")
)

# Cell 7 – Inspect Product schema drift in an isolated table
product_v2 = (
    spark.read.option("header", True).option("inferSchema", True)
    .csv("Files/Source/Schema_Drift/Product_Schema_V2_20260401.csv")
    .withColumn("LaunchDate", F.to_date("LaunchDate"))
    .withColumn("UnitCost", F.col("UnitCost").cast("decimal(12,2)"))
    .withColumn("ListPrice", F.col("ListPrice").cast("decimal(12,2)"))
)
(product_v2.write.format("delta").mode("overwrite")
 .option("overwriteSchema", "true")
 .saveAsTable("silver_product_schema_v2_test"))
spark.table("silver_product_schema_v2_test").printSchema()
display(spark.table("silver_product_schema_v2_test"))
