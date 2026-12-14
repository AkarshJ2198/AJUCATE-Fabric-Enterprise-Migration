# Fabric Notebook: NB_02_Northstar_Silver_Transformation
# Attach lh_northstar_manufacturing. Run NB_01 successfully first.

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Cell 1 – Read Bronze
customer_bronze = spark.table("bronze_customer")
product_bronze = spark.table("bronze_product")
supplier_bronze = spark.table("bronze_supplier")
plant_bronze = spark.table("bronze_plant")
order_bronze = spark.table("bronze_salesorder")
detail_bronze = spark.table("bronze_salesorderdetail")
inventory_bronze = spark.table("bronze_inventorymovement")
production_bronze = spark.table("bronze_production")

# Cell 2 – Customer cleansing, validation, and deduplication
customer_clean = (
    customer_bronze
    .withColumn("CustomerID", F.trim(F.col("CustomerID")))
    .withColumn("CustomerName", F.initcap(F.trim(F.col("CustomerName"))))
    .withColumn("Segment", F.trim(F.col("Segment")))
    .withColumn("City", F.initcap(F.trim(F.col("City"))))
    .withColumn("CreditLimit", F.col("CreditLimit").cast("decimal(12,2)"))
    .withColumn("EffectiveDate", F.to_date("EffectiveDate"))
    .withColumn("IsActive", F.col("IsActive").cast("boolean"))
)

customer_invalid = customer_clean.filter(
    F.col("CustomerID").isNull() |
    (F.col("CustomerID") == "") |
    F.col("CreditLimit").isNull() |
    (F.col("CreditLimit") < 0)
)

customer_valid = customer_clean.filter(
    F.col("CustomerID").isNotNull() &
    (F.col("CustomerID") != "") &
    F.col("CreditLimit").isNotNull() &
    (F.col("CreditLimit") >= 0)
)

customer_dedupe_window = Window.partitionBy("CustomerID").orderBy(
    F.col("EffectiveDate").desc_nulls_last(),
    F.col("_ingestion_timestamp").desc()
)
customer_valid = (
    customer_valid
    .withColumn("_rn", F.row_number().over(customer_dedupe_window))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
)

print("Valid customer records:", customer_valid.count())
print("Invalid customer records:", customer_invalid.count())
display(customer_invalid)

# Cell 3 – Write Customer valid and quarantine tables
(customer_valid.write.format("delta").mode("overwrite")
 .option("overwriteSchema", "true").saveAsTable("silver_customer"))

(customer_invalid.write.format("delta").mode("overwrite")
 .option("overwriteSchema", "true").saveAsTable("silver_quarantine_customer"))

# Cell 4 – Clean Product, Supplier, and Plant
product_valid = (
    product_bronze
    .withColumn("ProductID", F.trim("ProductID"))
    .withColumn("ProductName", F.trim("ProductName"))
    .withColumn("Category", F.trim("Category"))
    .withColumn("UnitCost", F.col("UnitCost").cast("decimal(12,2)"))
    .withColumn("ListPrice", F.col("ListPrice").cast("decimal(12,2)"))
    .withColumn("IsActive", F.col("IsActive").cast("boolean"))
    .dropDuplicates(["ProductID"])
)

supplier_valid = (
    supplier_bronze
    .withColumn("SupplierID", F.trim("SupplierID"))
    .withColumn("SupplierName", F.trim("SupplierName"))
    .dropDuplicates(["SupplierID"])
)

plant_valid = (
    plant_bronze
    .withColumn("PlantID", F.trim("PlantID"))
    .withColumn("PlantName", F.trim("PlantName"))
    .withColumn("CapacityUnits", F.col("CapacityUnits").cast("int"))
    .dropDuplicates(["PlantID"])
)

# Cell 5 – Clean transactional datasets
salesorder_valid = (
    order_bronze
    .withColumn("SalesOrderID", F.trim("SalesOrderID"))
    .withColumn("CustomerID", F.trim("CustomerID"))
    .withColumn("PlantID", F.trim("PlantID"))
    .withColumn("OrderDate", F.to_date("OrderDate"))
    .dropDuplicates(["SalesOrderID"])
)

salesdetail_valid = (
    detail_bronze
    .withColumn("Quantity", F.col("Quantity").cast("int"))
    .withColumn("UnitPrice", F.col("UnitPrice").cast("decimal(12,2)"))
    .withColumn("DiscountPct", F.col("DiscountPct").cast("decimal(5,2)"))
    .filter(F.col("Quantity") > 0)
    .dropDuplicates(["SalesOrderDetailID"])
)

inventory_valid = (
    inventory_bronze
    .withColumn("MovementDate", F.to_date("MovementDate"))
    .withColumn("Quantity", F.col("Quantity").cast("int"))
    .dropDuplicates(["InventoryMovementID"])
)

production_valid = (
    production_bronze
    .withColumn("ProductionDate", F.to_date("ProductionDate"))
    .withColumn("PlannedUnits", F.col("PlannedUnits").cast("int"))
    .withColumn("ProducedUnits", F.col("ProducedUnits").cast("int"))
    .withColumn("RejectedUnits", F.col("RejectedUnits").cast("int"))
    .dropDuplicates(["ProductionID"])
)

# Cell 6 – Persist Silver Delta tables
silver_outputs = [
    (product_valid, "silver_product"),
    (supplier_valid, "silver_supplier"),
    (plant_valid, "silver_plant"),
    (salesorder_valid, "silver_salesorder"),
    (salesdetail_valid, "silver_salesorderdetail"),
    (inventory_valid, "silver_inventorymovement"),
    (production_valid, "silver_production")
]
for dataframe, table_name in silver_outputs:
    (dataframe.write.format("delta").mode("overwrite")
     .option("overwriteSchema", "true").saveAsTable(table_name))

# Cell 7 – Referential integrity check: detail rows without a header
orphan_details = (
    spark.table("silver_salesorderdetail").alias("d")
    .join(
        spark.table("silver_salesorder").select("SalesOrderID").alias("o"),
        on="SalesOrderID",
        how="left_anti"
    )
)
(orphan_details.write.format("delta").mode("overwrite")
 .option("overwriteSchema", "true")
 .saveAsTable("silver_quarantine_salesorderdetail"))

# Cell 8 – Validation summary
silver_tables = [
    "silver_customer", "silver_product", "silver_supplier", "silver_plant",
    "silver_salesorder", "silver_salesorderdetail",
    "silver_inventorymovement", "silver_production",
    "silver_quarantine_customer", "silver_quarantine_salesorderdetail"
]
display(spark.createDataFrame(
    [(name, spark.table(name).count()) for name in silver_tables],
    ["TableName", "Rows"]
).orderBy("TableName"))

print("Silver transformation completed.")
