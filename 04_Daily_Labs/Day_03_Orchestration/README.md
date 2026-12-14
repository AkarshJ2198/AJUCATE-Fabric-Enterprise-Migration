---
lab:
  title: 'Implement metadata-driven incremental ingestion in Fabric'
  module: 'Parameterize ingestion, process change files, maintain watermarks, and make reruns safe'
---

# Day 3 – Metadata-driven orchestration and incremental ingestion

**Estimated duration:** 4 hours

## Scenario

Northstar receives daily extracts. A new customer may arrive, an existing customer's attributes may change, and a sales order may move from Open to Shipped. Reprocessing the entire history every time is wasteful. In this lab, you will implement a file-based incremental pattern in Fabric without connecting to SQL Server.

## Learning objectives

- Read change files from OneLake.
- Use a metadata table to drive processing.
- Apply insert/update logic using Delta MERGE.
- Track batches and watermarks.
- Make processing restartable and idempotent.
- Orchestrate notebook execution with a Fabric pipeline.

## Prerequisites

1. Complete Day 2 and verify `silver_customer` and `silver_salesorder` exist.
2. Open the [NB_03_Northstar_Incremental_Load.py starter source](../../05_Fabric_Notebooks/Orchestration/NB_03_Northstar_Incremental_Load.py); copy its cells into the Fabric notebook you create below.
2. Download the generated dataset's `Incremental_Load` folder from the repository package. The deterministic generator creates `Customer_Changes_20260401.csv` and `SalesOrder_Changes_20260401.csv`.
3. Confirm the Lakehouse `lh_northstar_manufacturing` is available.

## Task 1 – Upload the change files

1. Open [Microsoft Fabric](https://app.fabric.microsoft.com/) and enter your training workspace.
2. Open `lh_northstar_manufacturing`.
3. In Explorer, select **Files → Source → Incremental_Load**.
4. Select **Upload → Upload files**.
5. Browse to the generated `Incremental_Load` folder.
6. Upload `Customer_Changes_20260401.csv` and `SalesOrder_Changes_20260401.csv`.
7. Refresh the folder and verify both files are visible.

**Expected result:** Two change files are available in OneLake.

## Task 2 – Create the metadata and batch-control tables

1. From the workspace, create a notebook named `NB_03_Northstar_Incremental_Load`.
2. Attach `lh_northstar_manufacturing`.
3. Add a code cell with the following code and run it.

```python
from pyspark.sql import functions as F
from delta.tables import DeltaTable

metadata_rows = [
    ("Customer", "Customer_Changes_20260401.csv", "silver_customer",
     "CustomerID", "BATCH_20260401", "PENDING"),
    ("SalesOrder", "SalesOrder_Changes_20260401.csv", "silver_salesorder",
     "SalesOrderID", "BATCH_20260401", "PENDING")
]

metadata_df = spark.createDataFrame(
    metadata_rows,
    ["EntityName", "FileName", "TargetTable", "BusinessKey", "BatchID", "Status"]
)

(metadata_df.write.format("delta").mode("overwrite")
 .option("overwriteSchema", "true").saveAsTable("etl_load_metadata"))

batch_schema = "BatchID STRING, EntityName STRING, StartTime TIMESTAMP, EndTime TIMESTAMP, Status STRING, RowsRead LONG, RowsInserted LONG, RowsUpdated LONG, ErrorMessage STRING"

if not spark.catalog.tableExists("etl_batch_log"):
    spark.createDataFrame([], batch_schema).write.format("delta").saveAsTable("etl_batch_log")

display(spark.table("etl_load_metadata"))
```

4. Confirm two metadata rows appear with status PENDING.
5. Confirm `etl_batch_log` exists and currently contains no rows.

## Task 3 – Read and inspect customer changes

1. Add a new cell.
2. Run the following:

```python
INCREMENTAL_DIR = "Files/Source/Incremental_Load"

customer_changes = (
    spark.read.option("header", True).option("inferSchema", True)
    .csv(f"{INCREMENTAL_DIR}/Customer_Changes_20260401.csv")
    .withColumn("CreditLimit", F.col("CreditLimit").cast("decimal(12,2)"))
    .withColumn("EffectiveDate", F.to_date("EffectiveDate"))
    .withColumn("IsActive", F.col("IsActive").cast("boolean"))
)

display(customer_changes)
print("Change rows:", customer_changes.count())
```

3. Confirm two rows are returned.
4. Identify one UPDATE and one INSERT using ChangeType.

## Task 4 – Apply customer changes using Delta MERGE

1. Add a new cell.
2. Run:

```python
target = DeltaTable.forName(spark, "silver_customer")

updates = customer_changes.select(
    "CustomerID", "CustomerName", "Segment", "City", "State", "Country",
    "CreditLimit", "EffectiveDate", "IsActive"
)

(target.alias("t")
 .merge(updates.alias("s"), "t.CustomerID = s.CustomerID")
 .whenMatchedUpdate(set={
     "CustomerName": "s.CustomerName",
     "Segment": "s.Segment",
     "City": "s.City",
     "State": "s.State",
     "Country": "s.Country",
     "CreditLimit": "s.CreditLimit",
     "EffectiveDate": "s.EffectiveDate",
     "IsActive": "s.IsActive"
 })
 .whenNotMatchedInsert(values={
     "CustomerID": "s.CustomerID",
     "CustomerName": "s.CustomerName",
     "Segment": "s.Segment",
     "City": "s.City",
     "State": "s.State",
     "Country": "s.Country",
     "CreditLimit": "s.CreditLimit",
     "EffectiveDate": "s.EffectiveDate",
     "IsActive": "s.IsActive"
 })
 .execute())

customer_keys = customer_changes.select("CustomerID").distinct()
display(
    spark.table("silver_customer").join(customer_keys, "CustomerID", "inner")
)
```

3. Verify the updated customer has the new segment/location from the change file.
4. Verify the new customer exists exactly once.
5. Record the before and after row counts. With the default generator, the Customer count increases by one.

> [!NOTE]
> This is a Type 1 upsert. It overwrites the current attributes. Day 4 will preserve customer history using SCD Type 2.

## Task 5 – Apply sales order changes

1. Add a new cell.
2. Read and inspect the order changes:

```python
order_changes = (
    spark.read.option("header", True).option("inferSchema", True)
    .csv(f"{INCREMENTAL_DIR}/SalesOrder_Changes_20260401.csv")
    .withColumn("OrderDate", F.to_date("OrderDate"))
)

display(order_changes)
```

3. Run the MERGE:

```python
order_updates = order_changes.select(
    "SalesOrderID", "CustomerID", "PlantID", "OrderDate", "OrderStatus", "Currency"
)

order_target = DeltaTable.forName(spark, "silver_salesorder")
(order_target.alias("t")
 .merge(order_updates.alias("s"), "t.SalesOrderID = s.SalesOrderID")
 .whenMatchedUpdate(set={
     "CustomerID": "s.CustomerID",
     "PlantID": "s.PlantID",
     "OrderDate": "s.OrderDate",
     "OrderStatus": "s.OrderStatus",
     "Currency": "s.Currency"
 })
 .whenNotMatchedInsert(values={
     "SalesOrderID": "s.SalesOrderID",
     "CustomerID": "s.CustomerID",
     "PlantID": "s.PlantID",
     "OrderDate": "s.OrderDate",
     "OrderStatus": "s.OrderStatus",
     "Currency": "s.Currency"
 })
 .execute())
```

4. Query the affected orders and verify one status update and one new order.

## Task 6 – Record batch status and row counts

1. Add a cell to append a batch record:

```python
from datetime import datetime

batch_record = [(
    "BATCH_20260401", "Customer+SalesOrder",
    datetime.utcnow(), datetime.utcnow(), "SUCCEEDED",
    int(customer_changes.count() + order_changes.count()),
    2, 2, None
)]

batch_df = spark.createDataFrame(
    batch_record,
    "BatchID STRING, EntityName STRING, StartTime TIMESTAMP, EndTime TIMESTAMP, Status STRING, RowsRead LONG, RowsInserted LONG, RowsUpdated LONG, ErrorMessage STRING"
)

(batch_df.write.format("delta").mode("append")
 .saveAsTable("etl_batch_log"))

display(spark.table("etl_batch_log"))
```

2. Explain why production code should write STARTED before processing and then update the same batch record to SUCCEEDED or FAILED.

## Task 7 – Demonstrate rerun safety

1. Re-run the customer MERGE cell.
2. Re-run the sales order MERGE cell.
3. Verify the new customer and new order still exist only once.
4. Run:

```python
customer_insert_keys = customer_changes.filter(
    F.upper("ChangeType") == "INSERT"
).select("CustomerID").distinct()

order_insert_keys = order_changes.filter(
    F.upper("ChangeType") == "INSERT"
).select("SalesOrderID").distinct()

customer_insert_counts = customer_insert_keys.join(
    spark.table("silver_customer").groupBy("CustomerID").count(),
    "CustomerID", "left"
)
order_insert_counts = order_insert_keys.join(
    spark.table("silver_salesorder").groupBy("SalesOrderID").count(),
    "SalesOrderID", "left"
)

assert customer_insert_counts.filter(F.col("count") != 1).count() == 0
assert order_insert_counts.filter(F.col("count") != 1).count() == 0
print("Idempotency checks passed for the actual inserted business keys.")

## Task 8 – Create a Fabric pipeline

1. Return to the workspace.
2. Select **+ New item → Data pipeline**.
3. Name it `PL_Northstar_Incremental_Load`.
4. In the pipeline canvas, add a **Notebook** activity.
5. Select the activity and open its **Settings**.
6. Choose `NB_03_Northstar_Incremental_Load`.
7. Confirm the Lakehouse dependency is configured in the notebook itself.
8. Select **Save**.
9. Select **Run** and monitor the activity status.
10. Open the activity output and confirm it completed successfully.

If your assigned Skillable role does not permit pipeline creation, execute the notebook manually and capture the permission limitation.

## Practice exercise

Add a metadata row for InventoryMovement and parameterize the source file, target table, and business key. Implement an upsert for a new inventory movement file.

## Challenge

Design a watermark strategy using UpdatedAt or a source-provided change timestamp. Explain how to handle late-arriving records, duplicate batch delivery, and a partially failed multi-entity batch.

## Completion evidence

Capture metadata table contents, batch log, MERGE results, rerun-safety assertions, and pipeline run status.

## Troubleshooting

| Issue | Check |
|---|---|
| Change file not found | Verify upload folder and exact filename. |
| MERGE says multiple source matches | Deduplicate updates by business key before MERGE. |
| New row columns become null | Check the source-to-target column mapping and target schema. |
| Rerun creates duplicates | Confirm merge condition uses the stable business key. |
| Pipeline cannot execute notebook | Check workspace role, notebook permissions, and capacity. |

## Homework – Incremental processing design

Extend the metadata configuration to a third entity of your choice. Submit the metadata row, source-to-target mapping, merge key, rerun test evidence, and a short explanation of how a failed batch would be recovered without skipping records.

## Completion checklist

- [ ] Both change files uploaded.
- [ ] Metadata and batch tables created.
- [ ] Customer update and insert applied.
- [ ] Sales order update and insert applied.
- [ ] Batch status recorded.
- [ ] Rerun-safety assertions passed.
- [ ] Pipeline created/run or permission limitation documented.
- [ ] Evidence saved outside the temporary VM.
