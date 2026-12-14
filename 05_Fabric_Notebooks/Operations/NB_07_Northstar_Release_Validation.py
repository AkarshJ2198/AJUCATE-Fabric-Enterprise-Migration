# Fabric Notebook: NB_07_Northstar_Release_Validation
# Attach lh_northstar_manufacturing. Run after the release candidate is deployed.
from pyspark.sql import functions as F
from datetime import datetime

RELEASE_ID = "NORTHSTAR_RELEASE_001"

# Cell 1 – Required table availability
required_tables = [
    "bronze_customer", "bronze_product", "silver_customer",
    "silver_product", "silver_salesorder", "silver_salesorderdetail",
    "gold_dim_customer", "gold_dim_product", "gold_fact_sales",
    "gold_fact_inventory", "gold_fact_production"
]
availability = []
for name in required_tables:
    exists = spark.catalog.tableExists(name)
    availability.append((name, exists))
availability_df = spark.createDataFrame(
    availability, ["TableName", "Exists"]
)
display(availability_df)
assert availability_df.filter(~F.col("Exists")).count() == 0

# Cell 2 – Key integrity and fact grain
sales = spark.table("gold_fact_sales")
duplicate_detail_ids = (
    sales.groupBy("SalesOrderDetailID").count()
    .filter(F.col("count") > 1).count()
)
null_detail_ids = sales.filter(F.col("SalesOrderDetailID").isNull()).count()
assert duplicate_detail_ids == 0
assert null_detail_ids == 0

# Cell 3 – Referential integrity
missing_customers = (
    sales.select("CustomerID").distinct()
    .join(spark.table("gold_dim_customer").select("CustomerID").distinct(),
          "CustomerID", "left_anti").count()
)
missing_products = (
    sales.select("ProductID").distinct()
    .join(spark.table("gold_dim_product").select("ProductID").distinct(),
          "ProductID", "left_anti").count()
)
print("Missing customer dimension keys:", missing_customers)
print("Missing product dimension keys:", missing_products)
assert missing_customers == 0 and missing_products == 0

# Cell 4 – KPI smoke test
kpis = sales.agg(
    F.count("*").alias("SalesLines"),
    F.countDistinct("SalesOrderID").alias("Orders"),
    F.sum("Quantity").alias("Units"),
    F.round(F.sum("NetSalesAmount"), 2).alias("NetSales")
)
display(kpis)

# Cell 5 – Create release validation summary
summary = [(
    RELEASE_ID,
    "PASSED",
    int(sales.count()),
    int(duplicate_detail_ids),
    int(null_detail_ids),
    int(missing_customers),
    int(missing_products),
    datetime.utcnow()
)]
release_df = spark.createDataFrame(
    summary,
    "ReleaseID STRING, Status STRING, SalesLines LONG, DuplicateFactKeys LONG, "
    "NullFactKeys LONG, MissingCustomerKeys LONG, MissingProductKeys LONG, "
    "ValidatedAt TIMESTAMP"
)
(release_df.write.format("delta").mode("append")
 .saveAsTable("release_validation_log"))
display(spark.table("release_validation_log").orderBy(F.col("ValidatedAt").desc()))

print("Release smoke tests passed. Complete workspace/security approvals in the UI.")
