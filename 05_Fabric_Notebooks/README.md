# Notebooks – Northstar Manufacturing

All notebook source files are provided as Python scripts so participants can inspect, copy, version, and restore them. In Fabric, create a notebook, attach `lh_northstar_manufacturing`, then copy the corresponding script sections into code cells. Run the scripts in the order shown.

## Notebook catalogue

| Day | Notebook | Purpose |
|---|---|---|
| 2 | [NB_01_Northstar_Bronze_Ingestion.py](Bronze/NB_01_Northstar_Bronze_Ingestion.py) | Load eight CSVs, add lineage, create Bronze Delta tables, validate counts |
| 2 | [NB_02_Northstar_Silver_Transformation.py](Silver/NB_02_Northstar_Silver_Transformation.py) | Cleanse, deduplicate, validate, quarantine, write Silver tables |
| 2 | [NB_03_Northstar_Gold_Model.py](Gold/NB_03_Northstar_Gold_Model.py) | Create dimensions, facts, and initial business KPIs |
| 3 | [NB_03_Northstar_Incremental_Load.py](Orchestration/NB_03_Northstar_Incremental_Load.py) | Metadata-configured file selection, Delta MERGE, batch log, idempotency |
| 4 | [NB_04_Northstar_Databricks_Migration.py](Migration/NB_04_Northstar_Databricks_Migration.py) | Fabric parameters, SCD Type 2, schema drift isolation |
| 5 | [NB_05_Northstar_Analytics_Validation.py](Gold/NB_05_Northstar_Analytics_Validation.py) | Sales, inventory, and production analytical validation |
| 6 | [NB_06_Northstar_Data_Quality.py](Quality/NB_06_Northstar_Data_Quality.py) | Quality checks, quarantine, reconciliation, Spark plan |
| 7 | [NB_07_Northstar_Release_Validation.py](Operations/NB_07_Northstar_Release_Validation.py) | Deployment smoke tests and release validation |
| 8 | [NB_08_Northstar_Capstone_Reconciliation.py](Capstone/NB_08_Northstar_Capstone_Reconciliation.py) | End-to-end capstone asset, grain, and KPI reconciliation |

## Execution dependencies

1. Day 2: Bronze → Silver → Gold.
2. Day 3: Requires Day 2 Bronze and Silver tables plus Incremental_Load files.
3. Day 4: Requires Day 2 Silver tables plus Customer changes and Product schema v2 files.
4. Day 5: Requires Gold tables.
5. Day 6: Requires Bronze, Silver, Gold, and Invalid_Records files.
6. Day 7: Run release validation after a release candidate is deployed.
7. Day 8: Run after the full capstone processing chain.

## Important

- Execute in order; later notebooks depend on earlier Delta tables.
- Expected row counts depend on the dataset pack/version. The compact starter pack and generated large dataset have different counts.
- Initial-load examples use overwrite to support classroom rebuilds. Incremental MERGE patterns are taught separately.
- These are Python source scripts, not native Fabric notebook JSON exports. Participants must paste them into notebook code cells in the Fabric UI.
- Pipeline, Git, semantic-model, and deployment-pipeline capabilities depend on tenant settings, capacity, and workspace roles. Use the corresponding manual's fallback where unavailable.
