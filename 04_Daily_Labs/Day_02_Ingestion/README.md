---
lab:
  title: 'Build a medallion architecture for Northstar Manufacturing in Microsoft Fabric'
  module: 'Ingest, cleanse, and model manufacturing and supply-chain data using Fabric Lakehouse notebooks'
---

# Build the Northstar Manufacturing medallion architecture

In this exercise, you will build a working Bronze, Silver, and Gold medallion architecture using the Northstar Manufacturing synthetic dataset. You will create or open a Fabric workspace, create a Lakehouse, upload source CSV files to the Bronze landing area, build Delta tables with notebooks, cleanse and validate records in Silver, and create Gold dimensions and fact tables for analysis.

This lab uses only the repository's synthetic files. You do not need a SQL Server instance or a Databricks workspace.

**Estimated duration:** 3–4 hours.

> [!IMPORTANT]
> Fabric menu labels and workspace capabilities can vary by tenant and release. If your Skillable workspace is pre-provisioned, use it instead of creating another workspace. Do not create additional capacity or workspaces if your assigned role does not allow it.

## Learning objectives

- Create a Fabric Lakehouse and organize file-based source data.
- Read multiple CSV files from OneLake using PySpark.
- Create Bronze Delta tables with source lineage columns.
- Apply data cleansing and validation rules in Silver.
- Build Customer, Product, Plant, Supplier, and Date dimensions.
- Build sales, inventory, and production facts.
- Validate row counts and key business measures.
- Explain how medallion design supports Databricks-to-Fabric migration.

## Architecture

```text
GitHub synthetic CSVs
        |
        v
Lakehouse Files/Source/Initial_Load
        |
        v
Bronze Delta tables (raw + lineage)
        |
        v
Silver Delta tables (typed, cleaned, validated)
        |
        v
Gold dimensions and facts
        |
        v
SQL analytics endpoint / Power BI
```

## Prerequisites

1. Complete [Lab 00 – Environment Setup](../../00_Getting_Started/Lab_00_Environment_Setup.md).
2. Download the [AJUCATE learner repository](https://github.com/AkarshJ2198/AJUCATE-Fabric-Enterprise-Migration).
3. Confirm access to your assigned Fabric workspace.
4. Use the compact dataset pack under `02_Datasets/Initial_Load/`.
5. A notebook session and Lakehouse write permissions are required.

## Dataset inventory

| File | Rows | Business meaning |
|---|---:|---|
| Customer.csv | 20 | Customer master |
| Product.csv | 12 | Product master |
| Supplier.csv | 8 | Supplier master |
| Plant.csv | 4 | Manufacturing locations |
| SalesOrder.csv | 25 | Sales order headers |
| SalesOrderDetail.csv | 50 | Sales order lines |
| InventoryMovement.csv | 30 | Receipts, issues, adjustments |
| Production.csv | 20 | Production plan and actuals |

The compact pack contains 169 initial rows. These expected counts apply only to the committed compact dataset. The optional generator creates a larger dataset with different counts.

---

# Task 1 – Open or create the Fabric workspace

1. Open [Microsoft Fabric](https://app.fabric.microsoft.com/).
2. Sign in with the account assigned in Skillable.
3. From the left navigation, select **Workspaces**.
4. Open the workspace assigned by your trainer.
5. If no workspace is provisioned and your account is permitted to create one, select **New workspace**.
6. Enter `WS_Northstar_YourInitials`, replacing `YourInitials` with the identifier given by the trainer.
7. In the licensing/capacity section, use the Fabric-enabled option assigned for the course. Do not change tenant capacity configuration.
8. Select **Apply/Create** and wait for the workspace to open.
9. Confirm the workspace name appears in the page header.

**Expected result:** You can open the assigned workspace and view its items.

> [!NOTE]
> If you do not have workspace-creation permission, use the trainer-provisioned workspace. Do not treat this restriction as a lab failure.

# Task 2 – Create the Lakehouse and folders

1. Inside the workspace, select **+ New item**.
2. Search for and select **Lakehouse**.
3. Enter the name `lh_northstar_manufacturing`.
4. If the dialog displays a **Lakehouse schemas** option, leave it disabled for this lab.
5. Select **Create** and wait for Lakehouse Explorer to load.
6. In Explorer, locate the **Files** and **Tables** sections.
7. Open the context menu next to **Files** and select **New subfolder**.
8. Create a folder named `Source`.
9. Open `Source` and create these four subfolders:

   - `Initial_Load`
   - `Incremental_Load`
   - `Invalid_Records`
   - `Schema_Drift`

10. Confirm the full folder structure is visible under Files.

**Expected result:** The Lakehouse has the four source folders under `Files/Source`.

# Task 3 – Download and upload source files

## Download from GitHub

1. Open the learner repository in a new browser tab.
2. Navigate to [02_Datasets/Initial_Load](https://github.com/AkarshJ2198/AJUCATE-Fabric-Enterprise-Migration/tree/main/02_Datasets/Initial_Load).
3. Download the eight CSV files, or select **Code → Download ZIP** from the repository and extract it.
4. Locate `02_Datasets/Initial_Load` on the Skillable workstation.
5. Confirm that all eight filenames in the inventory table above are present.

## Upload to the Lakehouse

1. Return to the Fabric tab and open `lh_northstar_manufacturing`.
2. In Explorer, open **Files → Source → Initial_Load**.
3. Select **Upload** from the toolbar or the folder's context menu.
4. Select **Upload files**.
5. Browse to the extracted Initial_Load directory.
6. Select all eight CSV files and confirm.
7. Wait until the upload finishes.
8. Refresh the folder view.
9. Verify that all eight CSV files appear under `Files/Source/Initial_Load`.

**Expected result:** Eight initial-load files are visible in the Lakehouse.

Repeat the same upload process for change, invalid, and schema-drift files to their respective folders only when a later task asks you to use them.

# Task 4 – Create the Bronze notebook and inspect files

1. From the Lakehouse Home ribbon, select **Open notebook → New notebook**. If that option is unavailable, return to the workspace and choose **+ New item → Notebook**.
2. Rename the notebook to `NB_01_Northstar_Bronze_Ingestion`.
3. Confirm `lh_northstar_manufacturing` is attached as the notebook Lakehouse. Use **Add lakehouse** if needed.
4. Select the first code cell, delete the sample text, paste the following code, and run the cell using the play icon.

```python
from pyspark.sql import functions as F

SOURCE_DIR = "Files/Source/Initial_Load"
BATCH_ID = "NORTHSTAR_INITIAL_001"

expected_files = [
    "Customer.csv", "Product.csv", "Supplier.csv", "Plant.csv",
    "SalesOrder.csv", "SalesOrderDetail.csv",
    "InventoryMovement.csv", "Production.csv"
]

display(spark.createDataFrame([(x,) for x in expected_files], ["ExpectedFile"]))
```

5. Confirm that eight file names appear.
6. Add another code cell and run the following to inspect the uploaded files:

```python
from notebookutils import mssparkutils
display(mssparkutils.fs.ls(SOURCE_DIR))
```

7. If `notebookutils` is not available in your runtime, use this alternative:

```python
display(
    spark.read.format("binaryFile")
    .load(f"{SOURCE_DIR}/*.csv")
    .select("path", "length")
)
```

8. Add another cell to read Customer.csv:

```python
customer_preview = (
    spark.read.option("header", True)
    .option("inferSchema", True)
    .csv(f"{SOURCE_DIR}/Customer.csv")
)

print("Customer rows:", customer_preview.count())
customer_preview.printSchema()
display(customer_preview.limit(10))
```

9. Verify that 20 customer rows are returned. Inspect the columns and data types.

**Expected result:** Eight source files can be listed and Customer.csv returns 20 rows.

# Task 5 – Load all source files into Bronze Delta tables

Bronze stores the source extract with minimal transformation and adds lineage metadata.

1. Add a new code cell to the Bronze notebook.
2. Paste the reusable ingestion function:

```python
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

def load_bronze(file_name: str, table_name: str, batch_id: str):
    source_path = f"{SOURCE_DIR}/{file_name}"
    source_df = (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .csv(source_path)
    )

    bronze_df = (
        source_df
        .withColumn("_source_file", F.lit(file_name))
        .withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_ingestion_timestamp", F.current_timestamp())
    )

    # Overwrite is used here only to create the initial lab snapshot.
    (
        bronze_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table_name)
    )
    return source_df.count()
```

3. Run the cell.
4. Add a new cell to execute the function for all eight source files:

```python
load_summary = []
for source_file, target_table in SOURCE_TABLES.items():
    rows = load_bronze(source_file, target_table, BATCH_ID)
    load_summary.append((source_file, target_table, rows))

display(spark.createDataFrame(
    load_summary, ["SourceFile", "BronzeTable", "RowsLoaded"]
).orderBy("BronzeTable"))
```

5. Run the cell and wait for all eight table writes to finish.
6. In Lakehouse Explorer, locate **Tables** and select **Refresh**.
7. Confirm that the eight Bronze tables are visible.

> [!IMPORTANT]
> Overwrite is appropriate only for establishing this lab's initial snapshot. Do not treat it as the default for production incremental ingestion. Day 3 introduces incremental processing and idempotency.

## Validate Bronze row counts

1. Add a notebook cell and run:

```python
expected_counts = {
    "bronze_customer": 20,
    "bronze_product": 12,
    "bronze_supplier": 8,
    "bronze_plant": 4,
    "bronze_salesorder": 25,
    "bronze_salesorderdetail": 50,
    "bronze_inventorymovement": 30,
    "bronze_production": 20
}

results = []
for table_name, expected in expected_counts.items():
    actual = spark.table(table_name).count()
    results.append((table_name, expected, actual, expected == actual))

display(spark.createDataFrame(
    results, ["TableName", "ExpectedRows", "ActualRows", "Passed"]
).orderBy("TableName"))
```

2. Confirm all Passed values are `true`.
3. Add a cell to check the metadata columns:

```python
display(
    spark.table("bronze_customer")
    .select("_source_file", "_batch_id", "_ingestion_timestamp")
    .distinct()
)
```

4. Verify the source filename, batch ID, and timestamp are populated.

# Task 6 – Create Silver tables and quarantine invalid customers

Silver applies consistent data types, trims and standardizes strings, removes duplicate business keys, and separates invalid records.

1. From the workspace, create a new notebook named `NB_02_Northstar_Silver_Transformation`.
2. Attach `lh_northstar_manufacturing` as its Lakehouse.
3. Add the following cell to load Bronze tables:

```python
from pyspark.sql import functions as F
from pyspark.sql.window import Window

customer_bronze = spark.table("bronze_customer")
product_bronze = spark.table("bronze_product")
supplier_bronze = spark.table("bronze_supplier")
plant_bronze = spark.table("bronze_plant")
order_bronze = spark.table("bronze_salesorder")
detail_bronze = spark.table("bronze_salesorderdetail")
inventory_bronze = spark.table("bronze_inventorymovement")
production_bronze = spark.table("bronze_production")
```

4. Add a new cell to cleanse and validate Customer:

```python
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
    F.col("CustomerID").isNull()
    | (F.col("CustomerID") == "")
    | F.col("CreditLimit").isNull()
    | (F.col("CreditLimit") < 0)
)

customer_valid = customer_clean.filter(
    F.col("CustomerID").isNotNull()
    & (F.col("CustomerID") != "")
    & F.col("CreditLimit").isNotNull()
    & (F.col("CreditLimit") >= 0)
)

dedupe_window = Window.partitionBy("CustomerID").orderBy(
    F.col("EffectiveDate").desc_nulls_last(),
    F.col("_ingestion_timestamp").desc()
)

customer_valid = (
    customer_valid.withColumn("_rn", F.row_number().over(dedupe_window))
    .filter(F.col("_rn") == 1).drop("_rn")
)

print("Valid customer rows:", customer_valid.count())
print("Invalid customer rows:", customer_invalid.count())
display(customer_valid.limit(10))
```

5. Run the cell. For the compact initial file, expect 20 valid records and 0 invalid records.
6. Add a cell to create the two Customer Silver tables:

```python
(customer_valid.write.format("delta").mode("overwrite")
 .option("overwriteSchema", "true").saveAsTable("silver_customer"))

(customer_invalid.write.format("delta").mode("overwrite")
 .option("overwriteSchema", "true").saveAsTable("silver_quarantine_customer"))
```

## Clean the remaining entities

1. Add a code cell and run:

```python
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

salesorder_valid = (
    order_bronze
    .withColumn("OrderDate", F.to_date("OrderDate"))
    .withColumn("SalesOrderID", F.trim("SalesOrderID"))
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
```

2. Write the Silver tables using a new code cell:

```python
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
```

3. Run the validation cell:

```python
silver_tables = [
    "silver_customer", "silver_product", "silver_supplier", "silver_plant",
    "silver_salesorder", "silver_salesorderdetail",
    "silver_inventorymovement", "silver_production"
]

display(spark.createDataFrame(
    [(name, spark.table(name).count()) for name in silver_tables],
    ["TableName", "Rows"]
).orderBy("TableName"))
```

4. Confirm the Silver counts are 20, 12, 8, 4, 25, 50, 30, and 20.

# Task 7 – Build Gold dimensions and facts

1. Create a new notebook named `NB_03_Northstar_Gold_Model`.
2. Attach `lh_northstar_manufacturing`.
3. Add a cell to load Silver tables:

```python
from pyspark.sql import functions as F

customers = spark.table("silver_customer")
products = spark.table("silver_product")
suppliers = spark.table("silver_supplier")
plants = spark.table("silver_plant")
orders = spark.table("silver_salesorder")
order_lines = spark.table("silver_salesorderdetail")
inventory = spark.table("silver_inventorymovement")
production = spark.table("silver_production")
```

## Create Customer, Product, Plant, and Supplier dimensions

1. Add a code cell and run:

```python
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
```

2. Confirm that the four dimension tables appear under Tables after refreshing Explorer.

## Create the Date dimension

1. Add a new code cell.
2. Run:

```python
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

display(dim_date.orderBy("FullDate"))
```

3. Confirm each distinct date has one DateKey.

## Create the Sales fact

1. Add a new code cell.
2. Run:

```python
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

display(fact_sales.limit(10))
```

3. The output should contain 50 rows, one per SalesOrderDetail line in the compact dataset.

## Create Inventory and Production facts

1. Add another code cell and run:

```python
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
```

2. Refresh the Lakehouse Tables list and confirm the eight Gold tables are present: five dimensions and three facts.

# Task 8 – Validate Gold tables and calculate business KPIs

1. Add a validation code cell to the Gold notebook:

```python
gold_tables = [
    "gold_dim_customer", "gold_dim_product", "gold_dim_plant",
    "gold_dim_supplier", "gold_dim_date",
    "gold_fact_sales", "gold_fact_inventory", "gold_fact_production"
]

display(spark.createDataFrame(
    [(name, spark.table(name).count()) for name in gold_tables],
    ["TableName", "Rows"]
).orderBy("TableName"))
```

2. Confirm these expected counts:
   - Customer dimension: 20
   - Product dimension: 12
   - Plant dimension: 4
   - Supplier dimension: 8
   - Sales fact: 50
   - Inventory fact: 30
   - Production fact: 20
   - Date dimension: number of distinct dates in the OrderDate, MovementDate, and ProductionDate columns.

3. Add a KPI cell and run:

```python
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
```

4. Save the KPI output as evidence.

# Task 9 – Query Gold data using the SQL analytics endpoint

1. Return to the workspace.
2. Open `lh_northstar_manufacturing`.
3. Open the associated SQL analytics endpoint view from the Lakehouse toolbar or workspace item.
4. Wait for table metadata to synchronize.
5. Select **New SQL query**.
6. Paste and run the customer sales query:

```sql
SELECT
    c.CustomerName,
    SUM(f.Quantity) AS UnitsSold,
    CAST(SUM(f.NetSalesAmount) AS DECIMAL(18,2)) AS NetSales
FROM gold_fact_sales AS f
LEFT JOIN gold_dim_customer AS c
    ON f.CustomerID = c.CustomerID
GROUP BY c.CustomerName
ORDER BY NetSales DESC;
```

7. Run the production-by-plant query:

```sql
SELECT
    p.PlantName,
    SUM(f.PlannedUnits) AS PlannedUnits,
    SUM(f.ProducedUnits) AS ProducedUnits,
    SUM(f.RejectedUnits) AS RejectedUnits
FROM gold_fact_production AS f
LEFT JOIN gold_dim_plant AS p
    ON f.PlantID = p.PlantID
GROUP BY p.PlantName
ORDER BY ProducedUnits DESC;
```

**Expected result:** Both queries return grouped business summaries. If the tables are not yet visible, refresh the endpoint after synchronization.

# Task 10 – Optional: Create a semantic model

This task depends on tenant permissions and semantic-model authoring availability.

1. Return to the workspace and open the Lakehouse.
2. Locate the semantic-model creation action in the Lakehouse toolbar or workspace item menu.
3. Create a semantic model named `SM_Northstar_Manufacturing`.
4. Include:
   - gold_dim_customer
   - gold_dim_product
   - gold_dim_plant
   - gold_dim_supplier
   - gold_dim_date
   - gold_fact_sales
   - gold_fact_inventory
   - gold_fact_production
5. Create relationships:
   - Customer → Sales on CustomerID.
   - Product → Sales on ProductID.
   - Plant → Sales and Production on PlantID.
   - Product → Inventory and Production on ProductID.
6. Relate the date dimension to the relevant date columns. Use role-playing date dimensions or inactive relationships when the model requires multiple date roles.
7. Save the model.

If semantic-model creation is not enabled for your learner role, record the limitation and continue.

# Practice exercise – Quarantine unmatched order lines

Create a DataFrame containing SalesOrderDetail rows whose SalesOrderID does not exist in SalesOrder.

**Hint:** Use a left anti join between `silver_salesorderdetail` and `silver_salesorder` on SalesOrderID. Count the unmatched records and save them to `silver_quarantine_salesorderdetail`.

# Challenge – Handle product schema drift

1. Upload `Product_Schema_V2_20260401.csv` from `02_Datasets/Schema_Drift` to `Files/Source/Schema_Drift`.
2. Read the new file in a separate DataFrame.
3. Compare its schema with `silver_product`.
4. Identify the added columns `ProductFamily` and `LaunchDate`.
5. Propose a controlled schema evolution approach and test it in a separate table.
6. Explain how you would assess downstream Gold and semantic-model impact before promoting the change.

# Troubleshooting

| Symptom | Check |
|---|---|
| Notebook cannot find a file | Confirm the Lakehouse attachment and exact folder path under Files. |
| Tables are not visible | Refresh Explorer and confirm the write cell completed. |
| First Spark run is slow | Wait for the Spark session to initialize. |
| SaveAsTable fails | Check workspace role, Lakehouse attachment, and capacity. |
| Counts differ | Verify all eight files are uploaded and the compact dataset pack is being used. |
| Data types are wrong | Inspect the schema and use explicit casts; do not silently accept malformed values. |
| SQL endpoint cannot see tables | Allow metadata synchronization, refresh the endpoint view, and confirm the data is in Delta tables. |

# Save your work and recover after a reset

1. Save all three notebooks.
2. Export or download notebook source where supported by your environment.
3. Capture Bronze, Silver, and Gold row counts and KPI output.
4. Store notebook exports and evidence in your own approved storage or personal repository.
5. Do not store credentials, access tokens, tenant secrets, or client data.
6. After a Skillable reset, re-download the repository, recreate or reopen the Lakehouse, re-upload source CSVs, and restore your notebook source from your own checkpoint.

# Completion checklist

- [ ] Workspace opened or created.
- [ ] Lakehouse and source folders created.
- [ ] Eight source CSVs uploaded.
- [ ] Bronze notebook created and executed.
- [ ] Eight Bronze Delta tables created and validated.
- [ ] Silver notebook created and executed.
- [ ] Silver tables and customer quarantine created.
- [ ] Gold notebook created and executed.
- [ ] Five dimensions and three facts created.
- [ ] SQL analytics endpoint queries executed.
- [ ] Optional semantic model attempted or limitation recorded.
- [ ] Notebook source and evidence saved outside the temporary VM.
