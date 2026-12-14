---
lab:
  title: 'Capstone – Migrate Northstar Manufacturing analytics to Microsoft Fabric'
  module: 'Deliver an end-to-end, validated, and supportable Fabric data platform'
---

# Day 8 – Northstar Manufacturing migration capstone

**Estimated duration:** 4 hours

## Business challenge

Northstar leadership has approved a Fabric modernization pilot. Your team must demonstrate an end-to-end data engineering flow using the supplied synthetic extracts. You will ingest the data, apply incremental changes, preserve customer history, publish Gold analytics, validate results, and present a deployment and operational support plan.

## Capstone deliverables

1. Working Bronze, Silver, and Gold Lakehouse tables.
2. Incremental processing for customer and sales order changes.
3. SCD Type 2 customer history.
4. Data quality and reconciliation evidence.
5. Gold facts/dimensions and analytical outputs.
6. Release and rollback plan.
7. A short migration handover document.

## Prerequisites

Complete Days 1–7. Use the repository's synthetic data only. The Skillable VM may be reset, so keep all notebook source and evidence outside the temporary VM. Use the [NB_08_Northstar_Capstone_Reconciliation.py notebook](../../05_Fabric_Notebooks/Capstone/NB_08_Northstar_Capstone_Reconciliation.py) for the final reconciliation evidence.

## Task 1 – Confirm the environment and source package

1. Open your assigned Fabric workspace.
2. Open `lh_northstar_manufacturing`.
3. Confirm the Initial_Load, Incremental_Load, Invalid_Records, and Schema_Drift folders exist.
4. Confirm all eight initial CSV files are present.
5. Confirm the change, invalid, and schema-drift files are uploaded.
6. If the environment was reset, follow the recovery guide and restore the notebook source from GitHub.

## Task 2 – Execute the Bronze-to-Gold processing chain

1. Open `NB_01_Northstar_Bronze_Ingestion`.
2. Run all cells and capture the Bronze count validation.
3. Open `NB_02_Northstar_Silver_Transformation`.
4. Run all cells and capture Silver counts and quarantine outputs.
5. Open `NB_03_Northstar_Gold_Model`.
6. Run all cells and capture Gold table counts and KPI output.
7. Record any deviations from the expected counts and explain them.

## Task 3 – Apply incremental changes

1. Open `NB_03_Northstar_Incremental_Load`.
2. Confirm the batch ID is `BATCH_20260401`.
3. Run customer and sales order MERGE operations.
4. Verify the updated customer and order status.
5. Verify the inserted customer and order are present exactly once.
6. Capture the batch log and rerun-safety results.

## Task 4 – Preserve customer history

1. Open `NB_04_Northstar_Databricks_Migration`.
2. Run the SCD Type 2 initialization only if the history table does not exist.
3. Apply the customer changes.
4. Verify one current record per CustomerID.
5. Verify the changed customer has the previous version expired and the new version current.
6. Capture the history rows.

## Task 5 – Run data quality and reconciliation

1. Open `NB_06_Northstar_Data_Quality`.
2. Run the validation rules.
3. Confirm invalid input records are in quarantine.
4. Compare Bronze and Silver counts.
5. Compare key business totals across Silver and Gold.
6. Investigate any failed ERROR-level check before proceeding.

## Task 6 – Refresh Gold after incremental changes

1. Open `NB_03_Northstar_Gold_Model`.
2. Re-run the notebook after the incremental and SCD exercises so Gold reflects the latest Silver state.
3. Capture the refreshed Gold table counts and KPI output.

## Task 7 – Validate business analytics

1. Open the Gold SQL analytics endpoint.
2. Run the sales and production summary queries from Day 5.
3. Open the Northstar Power BI report if semantic model authoring is enabled.
4. Confirm report totals match SQL totals.
5. If report authoring is not enabled, submit the SQL results and documented semantic model design.

## Task 8 – Complete migration release handover

Prepare `Northstar_Capstone_Handover.md` with:

- Source and target architecture.
- Inventory of migrated objects.
- Data flow and notebook dependencies.
- Incremental and SCD strategy.
- Quality rules and reconciliation evidence.
- Security and governance decisions.
- Capacity/performance observations.
- Known limitations and open risks.
- Release, rollback, and recovery steps.
- Two-week post-training support questions for the delivery team.

## Task 9 – Present the capstone

Prepare a 5–7 minute walkthrough:

1. Explain the source business problem.
2. Show the Fabric architecture.
3. Demonstrate Bronze, Silver, and Gold.
4. Show one incremental update and one SCD2 history example.
5. Show quality and reconciliation results.
6. Show one business KPI.
7. Explain release and rollback.

## Assessment rubric

| Area | Weight |
|---|---:|
| Architecture and migration reasoning | 10% |
| Ingestion and orchestration | 15% |
| PySpark and Delta implementation | 20% |
| Incremental and SCD Type 2 processing | 15% |
| Data quality and reconciliation | 15% |
| Gold model and analytics | 10% |
| Security and CI/CD design | 5% |
| Capstone completeness and presentation | 10% |
| **Total** | **100%** |

## Acceptance criteria

- All required layers are created.
- Initial data counts reconcile to the supplied dataset version.
- Incremental rerun does not create duplicate business keys.
- SCD2 has one current version per customer.
- Invalid records are quarantined with reasons.
- Sales and production aggregates are reproducible.
- Release and rollback procedures are documented.
- All source code and evidence are recoverable after VM reset.

## Troubleshooting and recovery

Use the Day 2 recovery instructions to recreate the Lakehouse and re-upload the source package. Execute notebooks in dependency order. Do not rerun destructive initialization cells against a completed capstone unless you intend to rebuild the lab tables.

## Final submission checklist

- [ ] Architecture and migration inventory.
- [ ] Bronze/Silver/Gold outputs.
- [ ] Incremental batch log and rerun evidence.
- [ ] SCD2 history evidence.
- [ ] Quality results and quarantine evidence.
- [ ] Gold KPI and SQL validation.
- [ ] Power BI report or semantic model design.
- [ ] Release and rollback plan.
- [ ] Capstone handover document.
- [ ] Presentation completed.
