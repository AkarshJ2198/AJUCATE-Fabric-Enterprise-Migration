# Fabric Notebook: NB_05_Northstar_Analytics_Validation
# Attach lh_northstar_manufacturing. Run Day 2 Gold notebook first.
from pyspark.sql import functions as F

# Cell 1 – Load Gold facts and dimensions
sales = spark.table("gold_fact_sales")
production = spark.table("gold_fact_production")
inventory = spark.table("gold_fact_inventory")

# Cell 2 – Reproduce the core Sales measures
sales_metrics = sales.agg(
    F.countDistinct("SalesOrderID").alias("OrderCount"),
    F.sum("Quantity").alias("UnitsSold"),
    F.round(F.sum("GrossAmount"), 2).alias("GrossSales"),
    F.round(F.sum("DiscountAmount"), 2).alias("TotalDiscount"),
    F.round(F.sum("NetSalesAmount"), 2).alias("NetSales"),
    F.round(F.avg("NetSalesAmount"), 2).alias("AverageLineNetSales")
)
display(sales_metrics)

# Cell 3 – Sales by month
sales_by_month = (
    sales.withColumn("OrderMonth", F.date_format("OrderDate", "yyyy-MM"))
    .groupBy("OrderMonth")
    .agg(
        F.sum("Quantity").alias("UnitsSold"),
        F.round(F.sum("NetSalesAmount"), 2).alias("NetSales")
    )
    .orderBy("OrderMonth")
)
display(sales_by_month)

# Cell 4 – Production performance by plant
production_by_plant = (
    production.groupBy("PlantID")
    .agg(
        F.sum("PlannedUnits").alias("PlannedUnits"),
        F.sum("ProducedUnits").alias("ProducedUnits"),
        F.sum("RejectedUnits").alias("RejectedUnits"),
        F.round(F.avg("YieldPct"), 2).alias("AverageYieldPct")
    )
)
display(production_by_plant)

# Cell 5 – Inventory movement balance by plant and product
inventory_balance = (
    inventory.groupBy("PlantID", "ProductID")
    .agg(F.sum("Quantity").alias("NetMovementQuantity"))
)
display(inventory_balance.orderBy("PlantID", "ProductID"))

# Cell 6 – Export simple validation snapshots as Delta tables
(sales_metrics.withColumn("SnapshotTimestamp", F.current_timestamp())
 .write.format("delta").mode("overwrite")
 .option("overwriteSchema", "true")
 .saveAsTable("gold_sales_kpi_snapshot"))

(production_by_plant.withColumn("SnapshotTimestamp", F.current_timestamp())
 .write.format("delta").mode("overwrite")
 .option("overwriteSchema", "true")
 .saveAsTable("gold_production_kpi_snapshot"))

print("Analytical validation snapshots created.")
