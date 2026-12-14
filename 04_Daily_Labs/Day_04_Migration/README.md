---
lab:
  title: 'Refactor Databricks Delta workloads for Microsoft Fabric'
  module: 'Port PySpark patterns, implement SCD Type 2, and handle schema evolution'
---

# Day 4 – Databricks-to-Fabric notebook and Delta migration

**Estimated duration:** 4 hours

## Scenario

Northstar is moving PySpark and Delta workloads from Databricks to Fabric. The migration team must preserve business behavior while replacing platform-specific utilities and retaining customer history.

## Learning objectives

- Identify Databricks-specific code that requires refactoring.
- Parameterize Fabric notebooks.
- Implement SCD Type 2 customer history.
- Handle schema drift safely.
- Use Delta MERGE and compare source/target behavior.
- Validate migration outputs.

## Prerequisites

1. Complete Day 2 and Day 3.
2. Open the [NB_04_Northstar_Databricks_Migration.py starter source](../../05_Fabric_Notebooks/Migration/NB_04_Northstar_Databricks_Migration.py); use it as the notebook code reference.
2. Confirm `silver_customer` and `silver_product` exist.
3. Upload `Customer_Changes_20260401.csv` and `Product_Schema_V2_20260401.csv` into their corresponding Lakehouse folders.

## Task 1 – Review the migration reference

1. Open [03_Databricks_Reference](../../03_Databricks_Reference/).
2. Review the notebook examples and platform-specific construct inventory.
3. Create a new Fabric notebook named `NB_04_Northstar_Databricks_Migration`.
4. Attach `lh_northstar_manufacturing`.
5. Add a Markdown cell with the headings **Source behavior**, **Fabric implementation**, and **Validation evidence**.
6. For DBFS, dbutils, widgets, secrets, and Jobs, record the replacement or refactoring decision.

## Task 2 – Replace a notebook widget with a Fabric parameter

1. In the notebook, add a code cell:

```python
# In a production notebook, create a parameter cell named process_date
# using the notebook parameter-cell feature in the Fabric UI.
process_date = "2026-04-01"
batch_id = "BATCH_20260401"

from pyspark.sql import functions as F
print("Processing date:", process_date)
print("Batch:", batch_id)
```

2. Run the cell and confirm the values print.
3. In the notebook UI, mark the parameter cell using the **Parameters** cell option if available in your runtime.
4. Save the notebook.
5. Explain how a pipeline parameter would be passed to a notebook parameter in a production deployment.

## Task 3 – Implement SCD Type 2 for Customer

The goal is to preserve old customer attributes and insert a new current version when tracked attributes change.

1. Add a cell to initialize a dedicated history table from the current Silver snapshot. Run only once for the lab.

```python
from pyspark.sql import functions as F
from delta.tables import DeltaTable

if not spark.catalog.tableExists("silver_customer_scd2"):
    seed = (
        spark.table("bronze_customer")
        .withColumn("StartDate", F.to_date("EffectiveDate"))
        .withColumn("EndDate", F.lit(None).cast("date"))
        .withColumn("IsCurrent", F.lit(True))
    )
    (seed.write.format("delta").mode("overwrite")
     .option("overwriteSchema", "true").saveAsTable("silver_customer_scd2"))

display(spark.table("silver_customer_scd2").limit(10))
```

2. Read the customer change file:

```python
changes = (
    spark.read.option("header", True).option("inferSchema", True)
    .csv("Files/Source/Incremental_Load/Customer_Changes_20260401.csv")
    .withColumn("CreditLimit", F.col("CreditLimit").cast("decimal(12,2)"))
    .withColumn("EffectiveDate", F.to_date("EffectiveDate"))
    .withColumn("IsActive", F.col("IsActive").cast("boolean"))
)

tracked = ["CustomerName", "Segment", "City", "State", "CreditLimit", "IsActive"]
current = spark.table("silver_customer_scd2").filter("IsCurrent = true")

comparison = changes.alias("s").join(
    current.alias("t"), "CustomerID", "left"
)

change_condition = (
    F.col("t.CustomerID").isNull()
    | F.coalesce(F.col("s.CustomerName") != F.col("t.CustomerName"), F.lit(False))
    | F.coalesce(F.col("s.Segment") != F.col("t.Segment"), F.lit(False))
    | F.coalesce(F.col("s.City") != F.col("t.City"), F.lit(False))
    | F.coalesce(F.col("s.State") != F.col("t.State"), F.lit(False))
    | F.coalesce(F.col("s.CreditLimit") != F.col("t.CreditLimit"), F.lit(False))
    | F.coalesce(F.col("s.IsActive") != F.col("t.IsActive"), F.lit(False))
)

changed = comparison.filter(change_condition).select("s.*")
display(changed)
```

3. Expire current versions for changed customers:

```python
changed_keys = changed.select("CustomerID", "EffectiveDate").distinct()
expire_condition = (
    (F.col("t.CustomerID") == F.col("s.CustomerID"))
    & F.col("t.IsCurrent")
)

(DeltaTable.forName(spark, "silver_customer_scd2").alias("t")
 .merge(changed_keys.alias("s"), expire_condition)
 .whenMatchedUpdate(set={
     "EndDate": "date_sub(s.EffectiveDate, 1)",
     "IsCurrent": "false"
 })
 .execute())
```

4. Append the new current versions:

```python
new_versions = (
    changed
    .withColumn("StartDate", F.col("EffectiveDate"))
    .withColumn("EndDate", F.lit(None).cast("date"))
    .withColumn("IsCurrent", F.lit(True))
    .withColumn("_source_file", F.lit("Customer_Changes_20260401.csv"))
    .withColumn("_batch_id", F.lit("BATCH_20260401"))
    .withColumn("_ingestion_timestamp", F.current_timestamp())
)

target_columns = spark.table("silver_customer_scd2").columns
new_versions = new_versions.select(*target_columns)

# Prevent the same source batch from appending a second current version.
already_loaded = (
    spark.table("silver_customer_scd2")
    .filter(F.col("_batch_id") == "BATCH_20260401")
    .select("CustomerID").distinct()
)
to_insert = new_versions.join(already_loaded, "CustomerID", "left_anti")
(to_insert.write.format("delta").mode("append")
 .saveAsTable("silver_customer_scd2"))

display(
    spark.table("silver_customer_scd2")
    .filter(F.col("CustomerID") == "C00001")
    .orderBy("StartDate")
)
```

5. Verify the changed customer has one expired version and one current version. Verify the new customer has one current version.

> [!NOTE]
> The example uses a date-based end-date convention for classroom clarity. In production, use a consistent effective-time convention, handle same-day multiple changes, and make the change application idempotent with a source event/batch identifier.

## Task 4 – Handle Product schema drift

1. Open the Lakehouse Files explorer.
2. Upload `Product_Schema_V2_20260401.csv` to `Files/Source/Schema_Drift`.
3. In the notebook, read and compare schemas:

```python
product_v1 = spark.table("silver_product")
product_v2 = (
    spark.read.option("header", True).option("inferSchema", True)
    .csv("Files/Source/Schema_Drift/Product_Schema_V2_20260401.csv")
)

print("Current Silver schema:")
product_v1.printSchema()
print("Incoming schema:")
product_v2.printSchema()

display(product_v2)
```

4. Identify the additional fields ProductFamily and LaunchDate.
5. Create an isolated evolution table:

```python
product_v2_typed = (
    product_v2
    .withColumn("LaunchDate", F.to_date("LaunchDate"))
    .withColumn("UnitCost", F.col("UnitCost").cast("decimal(12,2)"))
    .withColumn("ListPrice", F.col("ListPrice").cast("decimal(12,2)"))
)

(product_v2_typed.write.format("delta").mode("overwrite")
 .option("overwriteSchema", "true")
 .saveAsTable("silver_product_schema_v2_test"))

display(spark.table("silver_product_schema_v2_test").printSchema())
```

6. Explain why you did not overwrite `silver_product` directly.
7. Record downstream impact on Gold dimensions, semantic models, and reports.

## Task 5 – Compare source and target behavior

1. Review the source reference logic and the Fabric implementation.
2. Build a comparison table with:
   - Business key.
   - Source row count.
   - Target row count.
   - Insert count.
   - Update count.
   - Historical version count.
   - Data-quality exceptions.
3. Explain any differences caused by runtime behavior or data type conversion.

## Practice exercise

Convert a Databricks `dbutils.fs.ls` usage to a supported OneLake file-listing approach and document a fallback for the assigned runtime.

## Challenge

Implement a parameterized SCD Type 2 function that accepts:
- Source DataFrame.
- Target table.
- Business key.
- Tracked attributes.
- Effective date.
- Batch identifier.

Demonstrate that rerunning the same batch does not create duplicate versions.

## Troubleshooting

| Issue | Check |
|---|---|
| No changed records detected | Confirm change file was uploaded and tracked columns differ. |
| Multiple current records | Inspect duplicate keys and SCD2 merge logic. |
| Schema mismatch | Cast incoming columns and test in an isolated table. |
| Parameter not passed | Confirm parameter cell and pipeline parameter names. |
| MERGE duplicate source rows | Deduplicate source changes by key and effective timestamp. |

## Homework – Migration refactoring report

Submit a before/after mapping for at least five Databricks-specific constructs. Include the SCD2 history output, schema-v2 comparison, a rerun test, and a paragraph describing the additional production safeguards required.

## Completion checklist

- [ ] Databricks constructs assessed.
- [ ] Fabric parameter cell created.
- [ ] SCD2 history table created.
- [ ] Changed customer version expired and new version inserted.
- [ ] Product schema v2 tested separately.
- [ ] Source/target comparison documented.
- [ ] Notebook saved and evidence exported.
