# Fabric Notebook: NB_03_Northstar_Incremental_Load
# Attach lh_northstar_manufacturing. Run Day 2 notebooks first.
from pyspark.sql import functions as F
from delta.tables import DeltaTable
from datetime import datetime

INCREMENTAL_DIR = "Files/Source/Incremental_Load"
BATCH_ID = "BATCH_20260401"

# Cell 1 – Read and inspect customer changes
customer_changes = (
    spark.read.option("header", True).option("inferSchema", True)
    .csv(f"{INCREMENTAL_DIR}/Customer_Changes_20260401.csv")
    .withColumn("CreditLimit", F.col("CreditLimit").cast("decimal(12,2)"))
    .withColumn("EffectiveDate", F.to_date("EffectiveDate"))
    .withColumn("IsActive", F.col("IsActive").cast("boolean"))
)
display(customer_changes)

# Cell 2 – Apply Customer Type 1 upsert
customer_updates = customer_changes.select(
    "CustomerID", "CustomerName", "Segment", "City", "State", "Country",
    "CreditLimit", "EffectiveDate", "IsActive"
)
customer_target = DeltaTable.forName(spark, "silver_customer")
(customer_target.alias("t")
 .merge(customer_updates.alias("s"), "t.CustomerID = s.CustomerID")
 .whenMatchedUpdate(set={
     "CustomerName": "s.CustomerName", "Segment": "s.Segment",
     "City": "s.City", "State": "s.State", "Country": "s.Country",
     "CreditLimit": "s.CreditLimit", "EffectiveDate": "s.EffectiveDate",
     "IsActive": "s.IsActive"
 })
 .whenNotMatchedInsert(values={
     "CustomerID": "s.CustomerID", "CustomerName": "s.CustomerName",
     "Segment": "s.Segment", "City": "s.City", "State": "s.State",
     "Country": "s.Country", "CreditLimit": "s.CreditLimit",
     "EffectiveDate": "s.EffectiveDate", "IsActive": "s.IsActive"
 })
 .execute())

# Cell 3 – Read and merge SalesOrder changes
order_changes = (
    spark.read.option("header", True).option("inferSchema", True)
    .csv(f"{INCREMENTAL_DIR}/SalesOrder_Changes_20260401.csv")
    .withColumn("OrderDate", F.to_date("OrderDate"))
)
order_updates = order_changes.select(
    "SalesOrderID", "CustomerID", "PlantID", "OrderDate", "OrderStatus", "Currency"
)

order_target = DeltaTable.forName(spark, "silver_salesorder")
(order_target.alias("t")
 .merge(order_updates.alias("s"), "t.SalesOrderID = s.SalesOrderID")
 .whenMatchedUpdate(set={
     "CustomerID": "s.CustomerID", "PlantID": "s.PlantID",
     "OrderDate": "s.OrderDate", "OrderStatus": "s.OrderStatus",
     "Currency": "s.Currency"
 })
 .whenNotMatchedInsert(values={
     "SalesOrderID": "s.SalesOrderID", "CustomerID": "s.CustomerID",
     "PlantID": "s.PlantID", "OrderDate": "s.OrderDate",
     "OrderStatus": "s.OrderStatus", "Currency": "s.Currency"
 })
 .execute())

# Cell 4 – Derive actual insert keys from the input (do not hardcode generated IDs)
customer_inserts = customer_changes.filter(F.upper("ChangeType") == "INSERT").select("CustomerID")
order_inserts = order_changes.filter(F.upper("ChangeType") == "INSERT").select("SalesOrderID")

customer_insert_check = (
    customer_inserts.join(
        spark.table("silver_customer").groupBy("CustomerID").count(),
        "CustomerID", "left"
    )
)
order_insert_check = (
    order_inserts.join(
        spark.table("silver_salesorder").groupBy("SalesOrderID").count(),
        "SalesOrderID", "left"
    )
)
display(customer_insert_check)
display(order_insert_check)

# Cell 5 – Idempotency assertions
assert customer_insert_check.filter(F.col("count") != 1).count() == 0
assert order_insert_check.filter(F.col("count") != 1).count() == 0

# Cell 6 – Batch log (classroom append-only illustration)
if not spark.catalog.tableExists("etl_batch_log"):
    batch_schema = """
    BatchID STRING, EntityName STRING, StartTime TIMESTAMP,
    EndTime TIMESTAMP, Status STRING, RowsRead LONG,
    ErrorMessage STRING
    """
    spark.createDataFrame([], batch_schema).write.format("delta").saveAsTable("etl_batch_log")

batch_record = [(
    BATCH_ID, "Customer+SalesOrder", datetime.utcnow(), datetime.utcnow(),
    "SUCCEEDED", int(customer_changes.count() + order_changes.count()), None
)]
batch_df = spark.createDataFrame(
    batch_record,
    "BatchID STRING, EntityName STRING, StartTime TIMESTAMP, EndTime TIMESTAMP, "
    "Status STRING, RowsRead LONG, ErrorMessage STRING"
)
(batch_df.write.format("delta").mode("append").saveAsTable("etl_batch_log"))

display(spark.table("etl_batch_log").orderBy(F.col("StartTime").desc()))
print("Incremental merge completed. Re-run the MERGE cells to test idempotency.")
