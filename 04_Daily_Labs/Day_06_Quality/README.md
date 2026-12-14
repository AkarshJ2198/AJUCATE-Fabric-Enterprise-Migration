---
lab:
  title: 'Implement data quality, reconciliation, monitoring, and optimization'
  module: 'Build reusable validation rules and operational controls for Northstar'
---

# Day 6 – Data quality, monitoring, and optimization

**Estimated duration:** 4 hours

## Scenario

Northstar wants confidence that every batch is complete, valid, and explainable. You will create reusable data quality checks, quarantine invalid records, reconcile source and target counts, log validation outcomes, and inspect query plans.

## Learning objectives

- Define completeness, uniqueness, validity, and referential integrity checks.
- Create a reusable validation framework.
- Persist check results and quarantine data.
- Reconcile source, Bronze, Silver, and Gold.
- Inspect Spark execution plans and discuss Delta optimization.

## Prerequisites

1. Complete Days 2 and 3.
2. Confirm Bronze, Silver, and Gold tables exist.
3. Upload `Customer_Invalid_20260401.csv` into `Files/Source/Invalid_Records`.
4. Open the [NB_06_Northstar_Data_Quality.py starter source](../../05_Fabric_Notebooks/Quality/NB_06_Northstar_Data_Quality.py) and copy its cells into the notebook.

## Task 1 – Upload invalid records

1. Open the Lakehouse.
2. Navigate to **Files → Source → Invalid_Records**.
3. Select **Upload → Upload files**.
4. Upload `Customer_Invalid_20260401.csv`.
5. Refresh and confirm the file is visible.

## Task 2 – Create a validation notebook

1. Return to the workspace.
2. Select **+ New item → Notebook**.
3. Name it `NB_06_Northstar_Data_Quality`.
4. Attach `lh_northstar_manufacturing`.
5. Add and run:

```python
from pyspark.sql import functions as F
from datetime import datetime

if not spark.catalog.tableExists("etl_validation_results"):
    schema = """
    RunID STRING, EntityName STRING, RuleName STRING,
    Severity STRING, Passed BOOLEAN, ActualValue STRING,
    ExpectedValue STRING, RunTimestamp TIMESTAMP
    """
    spark.createDataFrame([], schema).write.format("delta").saveAsTable(
        "etl_validation_results"
    )

run_id = "DQ_20260401_001"
```

## Task 3 – Read invalid input and create quarantine

1. Add a new code cell and run:

```python
invalid_input = (
    spark.read.option("header", True).option("inferSchema", True)
    .csv("Files/Source/Invalid_Records/Customer_Invalid_20260401.csv")
    .withColumn("CreditLimit", F.col("CreditLimit").cast("decimal(12,2)"))
    .withColumn("EffectiveDate", F.to_date("EffectiveDate"))
)

invalid_reasons = (
    invalid_input
    .withColumn(
        "DQReason",
        F.when(F.col("CustomerID").isNull() | (F.trim("CustomerID") == ""),
               "MISSING_CUSTOMER_ID")
         .when(F.col("CreditLimit").isNull() | (F.col("CreditLimit") < 0),
               "INVALID_CREDIT_LIMIT")
         .otherwise("OTHER")
    )
)

display(invalid_reasons)
(invalid_reasons.write.format("delta").mode("overwrite")
 .option("overwriteSchema", "true").saveAsTable("silver_quarantine_customer_day6"))
```

2. Confirm two invalid records are quarantined.
3. Explain why rejected rows should retain their source context and rejection reason.

## Task 4 – Build reusable quality checks

1. Add the following cell:

```python
def add_result(entity, rule, severity, passed, actual, expected):
    return (
        run_id, entity, rule, severity, bool(passed),
        str(actual), str(expected), datetime.utcnow()
    )

results = []

customer = spark.table("silver_customer")
results.append(add_result(
    "Customer", "CustomerID_NOT_NULL", "ERROR",
    customer.filter(F.col("CustomerID").isNull()).count() == 0,
    customer.filter(F.col("CustomerID").isNull()).count(), 0
))

duplicate_customer_keys = (
    customer.groupBy("CustomerID").count().filter(F.col("count") > 1).count()
)
results.append(add_result(
    "Customer", "CustomerID_UNIQUE", "ERROR",
    duplicate_customer_keys == 0, duplicate_customer_keys, 0
))

product = spark.table("silver_product")
bad_prices = product.filter(
    F.col("UnitCost").isNull() | F.col("ListPrice").isNull()
    | (F.col("UnitCost") < 0) | (F.col("ListPrice") < 0)
).count()
results.append(add_result(
    "Product", "PRICE_VALIDITY", "ERROR",
    bad_prices == 0, bad_prices, 0
))

orders = spark.table("silver_salesorder")
details = spark.table("silver_salesorderdetail")
orphan_count = (
    details.select("SalesOrderID").distinct()
    .join(orders.select("SalesOrderID").distinct(),
          "SalesOrderID", "left_anti").count()
)
results.append(add_result(
    "SalesOrderDetail", "ORDER_HEADER_EXISTS", "ERROR",
    orphan_count == 0, orphan_count, 0
))

result_df = spark.createDataFrame(
    results,
    "RunID STRING, EntityName STRING, RuleName STRING, Severity STRING, "
    "Passed BOOLEAN, ActualValue STRING, ExpectedValue STRING, RunTimestamp TIMESTAMP"
)
display(result_df)
(result_df.write.format("delta").mode("append")
 .saveAsTable("etl_validation_results"))
```

2. Run the cell and inspect each rule.
3. Confirm the result table stores the run ID, rule, severity, pass status, and actual/expected values.

## Task 5 – Reconcile source and target counts

1. Add a new cell and run:

```python
reconciliation = [
    ("Customer", "bronze_customer", "silver_customer"),
    ("Product", "bronze_product", "silver_product"),
    ("Supplier", "bronze_supplier", "silver_supplier"),
    ("Plant", "bronze_plant", "silver_plant"),
    ("SalesOrder", "bronze_salesorder", "silver_salesorder"),
    ("SalesOrderDetail", "bronze_salesorderdetail", "silver_salesorderdetail"),
    ("InventoryMovement", "bronze_inventorymovement", "silver_inventorymovement"),
    ("Production", "bronze_production", "silver_production")
]

recon_rows = []
for entity, source_table, target_table in reconciliation:
    source_count = spark.table(source_table).count()
    target_count = spark.table(target_table).count()
    recon_rows.append((
        entity, source_table, target_table, source_count, target_count,
        source_count - target_count
    ))

recon_df = spark.createDataFrame(
    recon_rows,
    ["Entity", "SourceTable", "TargetTable", "SourceRows", "TargetRows", "Difference"]
)
display(recon_df)
```

2. Explain why a row-count difference is not automatically a failure when records are intentionally filtered or quarantined.
3. Extend the reconciliation to compare business totals, such as SalesOrderDetail quantity and NetSalesAmount.

## Task 6 – Inspect Spark plans and performance

1. Add a cell:

```python
sales = spark.table("gold_fact_sales")
filtered = sales.filter(F.col("OrderDate") >= F.lit("2026-02-01"))
aggregated = filtered.groupBy("PlantID").agg(
    F.sum("NetSalesAmount").alias("NetSales")
)
aggregated.explain("formatted")
display(aggregated)
```

2. Review the plan for scans, filters, exchanges, and aggregations.
3. Discuss whether partitioning would help at the current training dataset size.
4. Do not partition small classroom tables without a measured reason.
5. If the workspace supports Delta OPTIMIZE, inspect its availability and test it only on a disposable table. Record the result rather than assuming every tenant/runtime exposes identical behavior.

## Task 7 – Review monitoring outputs

1. Open the Lakehouse SQL analytics endpoint.
2. Run:

```sql
SELECT RunID, EntityName, RuleName, Severity, Passed,
       ActualValue, ExpectedValue, RunTimestamp
FROM etl_validation_results
ORDER BY RunTimestamp DESC;
```

3. Identify failed ERROR-level checks.
4. Explain how a production pipeline could fail the batch or send an alert when critical checks fail.

## Practice exercise

Add a date-validity check for SalesOrder.OrderDate and a non-negative quantity check for SalesOrderDetail.

## Challenge

Create a single validation function that accepts a table name, key column, and a list of rules, then writes results to `etl_validation_results`. Add a batch-level status that becomes FAILED when any ERROR rule fails.

## Homework – Quality rule catalogue

Add at least three additional validation rules to your notebook. Submit the rule catalogue, validation results, quarantine sample, reconciliation output, and a short recommendation identifying which failures should block a production batch.

## Completion checklist

- [ ] Invalid records uploaded and quarantined.
- [ ] Validation results table created.
- [ ] Null, uniqueness, validity, and referential checks executed.
- [ ] Source-to-target reconciliation performed.
- [ ] Spark plan inspected.
- [ ] Monitoring query executed.
- [ ] Performance recommendations documented.
