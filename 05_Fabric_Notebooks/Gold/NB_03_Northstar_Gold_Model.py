# Fabric Notebook: NB_03_Northstar_Gold_Model
# Attach lh_northstar_manufacturing. Run NB_02 successfully first.

from pyspark.sql import functions as F

# Cell 1 – Read Silver entities
customers = spark.table("silver_customer")
products = spark.table("silver_product")
suppliers = spark.table("silver_supplier")
plants = spark.table("silver_plant")
orders = spark.table("silver_salesorder")
order_lines = spark.table("silver_salesorderdetail")
inventory = spark.table("silver_inventorymovement")
production = spark.table("silver_production")

# Cell 2 – Build and persist dimensions
dim_customer = customers.select(
    "CustomerID", "CustomerName", "Segment", "City", "State", "Country"
).dropDuplicates(["CustomerID"])

dim_product = products.select(
    "ProductID", "ProductName", "Category", "UnitCost", "ListPrice"
).dropDuplicates(["ProductID"])

dim_plant = plants.select(
    "PlantID", "PlantName", "City", "State", "CapacityUnits"
).dropDuplicates(["PlantID"])

dim_supplier = suppliers.select(
    "SupplierID", "SupplierName", "SupplierTier", "City"
).dropDuplicates(["SupplierID"])

for dataframe, table_name in [
    (dim_customer, "gold_dim_customer"),
    (dim_product, "gold_dim_product"),
    (dim_plant, "gold_dim_plant"),
    (dim_supplier, "gold_dim_supplier")
]:
    (dataframe.write.format("delta").mode("overwrite")
     .option("overwriteSchema", "true").saveAsTable(table_name))

# Cell 3 – Date dimension from all business event dates
date_values = (
    orders.select(F.col("OrderDate").alias("FullDate"))
    .unionByName(inventory.select(F.col("MovementDate").alias("FullDate")))
    .unionByName(production.select(F.col("ProductionDate").alias("FullDate")))
    .filter(F.col("FullDate").isNotNull())
    .distinct()
)

dim_date = (
    date_values
    .withColumn("DateKey", F.date_format("FullDate", "yyyyMMdd").cast("int"))
    .withColumn("Day", F.dayofmonth("FullDate"))
    .withColumn("Month", F.month("FullDate"))
    .withColumn("MonthName", F.date_format("FullDate", "MMMM"))
    .withColumn("Quarter", F.quarter("FullDate"))
    .withColumn("Year", F.year("FullDate"))
)
(dim_date.write.format("delta").mode("overwrite")
 .option("overwriteSchema", "true").saveAsTable("gold_dim_date"))

# Cell 4 – Sales fact at SalesOrderDetail grain
sales_joined = (
    order_lines.alias("d")
    .join(orders.alias("o"), "SalesOrderID", "inner")
    .join(dim_customer.alias("c"), F.col("o.CustomerID") == F.col("c.CustomerID"), "left")
    .join(dim_product.alias("p"), F.col("d.ProductID") == F.col("p.ProductID"), "left")
    .join(dim_plant.alias("pl"), F.col("o.PlantID") == F.col("pl.PlantID"), "left")
)

fact_sales = (
    sales_joined
    .withColumn("GrossAmount", F.col("d.Quantity") * F.col("d.UnitPrice"))
    .withColumn("DiscountAmount",
        F.col("d.Quantity") * F.col("d.UnitPrice") * F.col("d.DiscountPct") / F.lit(100))
    .withColumn("NetSalesAmount", F.col("GrossAmount") - F.col("DiscountAmount"))
    .select(
        F.col("d.SalesOrderDetailID"),
        F.col("d.SalesOrderID"),
        F.col("o.OrderDate"),
        F.col("o.CustomerID"),
        F.col("d.ProductID"),
        F.col("o.PlantID"),
        F.col("d.Quantity"),
        F.col("d.UnitPrice"),
        F.col("d.DiscountPct"),
        "GrossAmount", "DiscountAmount", "NetSalesAmount"
    )
)
(fact_sales.write.format("delta").mode("overwrite")
 .option("overwriteSchema", "true").saveAsTable("gold_fact_sales"))

# Cell 5 – Inventory and Production facts
fact_inventory = inventory.select(
    "InventoryMovementID", "MovementDate", "PlantID",
    "ProductID", "MovementType", "Quantity"
)
fact_production = (
    production.select(
        "ProductionID", "ProductionDate", "PlantID", "ProductID",
        "PlannedUnits", "ProducedUnits", "RejectedUnits"
    )
    .withColumn(
        "YieldPct",
        F.when(F.col("ProducedUnits") > 0,
            (F.col("ProducedUnits") - F.col("RejectedUnits"))
            / F.col("ProducedUnits") * 100)
        .otherwise(F.lit(None))
    )
)

(fact_inventory.write.format("delta").mode("overwrite")
 .option("overwriteSchema", "true").saveAsTable("gold_fact_inventory"))
(fact_production.write.format("delta").mode("overwrite")
 .option("overwriteSchema", "true").saveAsTable("gold_fact_production"))

# Cell 6 – Gold row count validation
gold_tables = [
    "gold_dim_customer", "gold_dim_product", "gold_dim_plant",
    "gold_dim_supplier", "gold_dim_date",
    "gold_fact_sales", "gold_fact_inventory", "gold_fact_production"
]
display(spark.createDataFrame(
    [(name, spark.table(name).count()) for name in gold_tables],
    ["TableName", "Rows"]
).orderBy("TableName"))

# Cell 7 – Sales KPIs
sales_kpi = (
    spark.table("gold_fact_sales")
    .agg(
        F.countDistinct("SalesOrderID").alias("OrderCount"),
        F.sum("Quantity").alias("UnitsSold"),
        F.round(F.sum("GrossAmount"), 2).alias("GrossSales"),
        F.round(F.sum("DiscountAmount"), 2).alias("DiscountValue"),
        F.round(F.sum("NetSalesAmount"), 2).alias("NetSales")
    )
)
display(sales_kpi)

# Cell 8 – Production KPIs by plant
production_kpi = (
    spark.table("gold_fact_production")
    .groupBy("PlantID")
    .agg(
        F.sum("PlannedUnits").alias("PlannedUnits"),
        F.sum("ProducedUnits").alias("ProducedUnits"),
        F.sum("RejectedUnits").alias("RejectedUnits"),
        F.round(F.avg("YieldPct"), 2).alias("AverageYieldPct")
    )
)
display(production_kpi)

print("Gold model and KPI calculations completed.")
