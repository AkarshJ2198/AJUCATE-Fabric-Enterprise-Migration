# Day 2 – File Ingestion and Bronze Layer

**Duration:** 4 hours  
**Mode:** Learn → Guided Build → Practice → Challenge  
**Business outcome:** Land Northstar source extracts in OneLake and create auditable Bronze Delta tables.

## Learning objectives

- Upload source CSV files into a Lakehouse Files area.
- Read CSV data with Fabric notebooks and Spark.
- Apply explicit ingestion metadata.
- Persist raw-layer Delta tables.
- Validate schema, row counts, and basic key quality.
- Explain when to use a pipeline or notebook-based ingestion.

## Prerequisites

- Lab 00 complete.
- Day 1 migration inventory and target design complete.
- Access to a Fabric workspace and Lakehouse with notebook permissions.
- Download the dataset pack from `02_Datasets/`.

## Architecture

GitHub CSV assets → Lakehouse Files/Source/Initial_Load → Fabric notebook → Bronze Delta tables.

This lab uses a notebook/file-based route so it does not depend on an external SQL Server or an optional connector. A pipeline-based implementation can be added if the Skillable tenant supports the required activity and permissions.

## Part A – Prepare the Lakehouse (30 min)

1. Open the assigned Fabric workspace.
2. Create or open a Lakehouse named `lh_manufacturing_bronze`.
3. In the Lakehouse Explorer, open **Files**.
4. Create folders `Source/Initial_Load`, `Source/Incremental_Load`, `Source/Invalid_Records`, and `Source/Schema_Drift`.
5. From the learner repository, download the eight CSV files under `02_Datasets/Initial_Load/`.
6. Upload all eight files into `Files/Source/Initial_Load/`.
7. Upload the change, invalid, and schema-drift files into their matching folders when instructed by later labs.

**Checkpoint A:** All eight initial source files are visible in the Lakehouse Files area.

## Part B – Inspect the source files (30 min)

1. Create a Fabric notebook and attach `lh_manufacturing_bronze`.
2. Run the starter code in `05_Fabric_Notebooks/Bronze/01_bronze_file_ingestion.py` (copy cells into a notebook if your environment does not import Python source directly).
3. List the files under `Files/Source/Initial_Load`.
4. Read Customer.csv with header enabled and schema inference enabled for this introductory exercise.
5. Display the first 10 rows and inspect the inferred types.
6. Note why production-grade ingestion should prefer explicit schemas and controlled type casting.

## Part C – Build the Bronze ingestion (60 min)

1. Use the reusable ingestion function in the starter code.
2. Process each of the eight CSV files.
3. Add `_source_file`, `_ingestion_timestamp`, and `_batch_id` columns.
4. Write each DataFrame as a managed Delta table in the Lakehouse using a consistent `bronze_` prefix.
5. Use overwrite for this initial training load only. Later incremental labs will introduce append/merge behavior.
6. Record source file name and loaded row count for each table.

Expected table names:
- `bronze_customer`
- `bronze_product`
- `bronze_supplier`
- `bronze_plant`
- `bronze_salesorder`
- `bronze_salesorderdetail`
- `bronze_inventorymovement`
- `bronze_production`

## Part D – Validate ingestion (30 min)

Run the validation SQL in the starter file or use Spark SQL:
- Count rows in every Bronze table.
- Confirm required columns exist.
- Check CustomerID is not null in the initial Customer table.
- Check SalesOrderID uniqueness in the SalesOrder header table.
- Confirm the expected source file metadata columns are present.

Expected row counts for dataset version 1.0.0:

| Table | Rows |
|---|---:|
| Customer | 20 |
| Product | 12 |
| Supplier | 8 |
| Plant | 4 |
| SalesOrder | 25 |
| SalesOrderDetail | 50 |
| InventoryMovement | 30 |
| Production | 20 |

If counts differ, stop and investigate the uploaded file, header handling, duplicate execution, or table naming before continuing.

## Practice – Add a ninth source (20 min)

Create a `bronze_supplier` reload using the generic ingestion function with a different batch ID. Explain why the initial-load overwrite is safe for this exercise but not a suitable default for incremental production processing.

## Challenge – Pipeline versus notebook ingestion (20 min)

Design a pipeline-based ingestion option for the same files. Identify which steps could use a supported copy/file activity and which checks still belong in a notebook. If the required connector or activity is unavailable in Skillable, document the limitation and retain the notebook-based implementation.

## Homework

1. Add a source-to-Bronze mapping for all eight entities.
2. Add a validation for negative quantities in InventoryMovement.
3. Explain how you would make the process idempotent for a repeated batch.
4. Capture evidence of the eight table counts and metadata columns.

## Troubleshooting

| Issue | Check |
|---|---|
| File not found | Confirm the Lakehouse is attached and the path begins with `Files/`. |
| CSV columns are not correct | Confirm the header row and delimiter; inspect the raw file. |
| Numeric column inferred as string | Use an explicit schema or cast with error handling. |
| Table already exists | For this initial lab, overwrite the training table; do not apply overwrite to future incremental loads. |
| Permission error | Confirm workspace role, Lakehouse access, and assigned capacity. |

## Completion checklist

- [ ] Eight source files uploaded.
- [ ] Notebook attached to the correct Lakehouse.
- [ ] Bronze tables created.
- [ ] Ingestion metadata added.
- [ ] Row counts match dataset version 1.0.0.
- [ ] Key and schema validations passed.
- [ ] Homework evidence saved outside the temporary VM.
