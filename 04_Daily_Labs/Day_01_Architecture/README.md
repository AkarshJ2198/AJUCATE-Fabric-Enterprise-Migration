---
lab:
  title: 'Assess a Databricks manufacturing workload and plan its migration to Microsoft Fabric'
  module: 'Architecture discovery, workload inventory, target mapping, and migration planning'
---

# Assess the Northstar Manufacturing Databricks workload and plan its Fabric migration

In this exercise, you will act as a data engineer on a migration team. Northstar Manufacturing has a Databricks-style lakehouse with manufacturing, sales, customer, supplier, inventory, and production data. Your responsibility is to assess the workload and design a Fabric target architecture before writing transformation code.

The exercise uses the synthetic scenario and data dictionary in this repository. You do not need a live Databricks workspace or SQL Server.

**Estimated duration:** 3–4 hours.

## Learning objectives

- Identify source entities, their grains, and business keys.
- Build a source workload inventory.
- Identify platform-specific dependencies and migration risks.
- Map Databricks concepts to Fabric candidate services.
- Design migration waves, validation gates, and rollback options.

## Prerequisites

1. Complete [Lab 00 – Environment Setup](../../00_Getting_Started/Lab_00_Environment_Setup.md).
2. Read [Northstar business requirements](../../01_Business_Scenario/Business_Requirements.md).
3. Read [Source architecture](../../01_Business_Scenario/Source_Architecture.md) and [Target architecture](../../01_Business_Scenario/Target_Architecture.md).
4. Download or clone the learner repository.
5. Open the migration inventory template located at [Migration_Inventory_Template.csv](../../03_Databricks_Reference/Migration_Inventory_Template.csv).

## Scenario summary

Northstar has the following source entities:

| Domain | Entity | Grain |
|---|---|---|
| Master data | Customer | One customer (or customer version for history) |
| Master data | Product | One product |
| Procurement | Supplier | One supplier |
| Operations | Plant | One plant |
| Commercial | SalesOrder | One order header |
| Commercial | SalesOrderDetail | One order line |
| Supply chain | InventoryMovement | One stock movement |
| Manufacturing | Production | One production record |

The target logical architecture is:

```text
Source extracts / Databricks landing
             |
             v
       OneLake Files
             |
             v
      Bronze Lakehouse
             |
             v
      Silver Lakehouse
             |
             v
       Gold Lakehouse
             |
       +-----+------+
       |            |
   SQL endpoint   Power BI
```

---

# Task 1 – Review the business problem

1. Open [Business_Requirements.md](../../01_Business_Scenario/Business_Requirements.md).
2. Read the company overview and business goals.
3. Scroll to the section **Target analytical questions**.
4. For each business question, identify the source tables needed to answer it.
5. Create a new local file named `Northstar_Business_Requirements_Notes.md` in your working copy of the repository.
6. Record the following:
   - Business goal.
   - Source entities involved.
   - Expected output (report, KPI, or operational view).
   - Data freshness expectation (write a reasonable assumption and mark it as an assumption).
   - Validation approach.

**Expected result:** You have a business-to-data mapping for at least five analytical questions.

# Task 2 – Inspect the source data dictionary

1. Open [Data_Dictionary.md](../../01_Business_Scenario/Data_Dictionary.md).
2. Review the eight entities and their grains.
3. Open the [Initial_Load dataset folder](../../02_Datasets/Initial_Load).
4. Inspect the column headers in each CSV file.
5. Identify the candidate primary/business key for every entity:

| Entity | Candidate key |
|---|---|
| Customer | CustomerID |
| Product | ProductID |
| Supplier | SupplierID |
| Plant | PlantID |
| SalesOrder | SalesOrderID |
| SalesOrderDetail | SalesOrderDetailID |
| InventoryMovement | InventoryMovementID |
| Production | ProductionID |

6. Open each file in a text editor or spreadsheet viewer and inspect at least five rows.
7. Record possible relationships:
   - SalesOrder.CustomerID → Customer.CustomerID
   - SalesOrder.PlantID → Plant.PlantID
   - SalesOrderDetail.SalesOrderID → SalesOrder.SalesOrderID
   - SalesOrderDetail.ProductID → Product.ProductID
   - InventoryMovement.PlantID → Plant.PlantID
   - InventoryMovement.ProductID → Product.ProductID
   - Production.PlantID → Plant.PlantID
   - Production.ProductID → Product.ProductID

8. Record any relationship you cannot validate from the source extract. Do not assume referential integrity simply because column names match.

**Expected result:** You can explain each entity's grain and identify key relationships.

# Task 3 – Build the Databricks workload inventory

1. Open [Migration_Inventory_Template.csv](../../03_Databricks_Reference/Migration_Inventory_Template.csv).
2. Download the file to your working folder.
3. Open it in Excel or a text editor.
4. Keep the supplied sample entries as examples.
5. Add inventory entries for each of the eight source tables.
6. Add at least these logical processing objects:
   - Bronze ingestion notebook.
   - Silver customer cleansing notebook.
   - Sales transformation notebook.
   - Inventory transformation notebook.
   - Gold model notebook.
   - Daily orchestration workflow.
7. For each entry, populate:
   - Object name and object type.
   - Source location and inputs.
   - Outputs and downstream dependencies.
   - Schedule or trigger.
   - Databricks-specific features.
   - Security dependencies.
   - Data-quality rules.
   - Candidate Fabric item.
   - Migration action and priority.
8. Save your completed file as `Northstar_Migration_Inventory.csv`.

**Expected result:** The inventory covers all source entities and at least six logical processing/orchestration objects.

# Task 4 – Identify Databricks-specific constructs

1. Open [Source_Architecture.md](../../01_Business_Scenario/Source_Architecture.md).
2. Review the source processing characteristics.
3. Create a table in your notes with the following constructs:

| Source construct | What you must discover | Migration question |
|---|---|---|
| DBFS/mount paths | How notebooks locate files | What OneLake path or connector replaces it? |
| dbutils | File, secret, or notebook utilities used | What supported Fabric API or design replaces each behavior? |
| Widgets/parameters | How jobs pass runtime values | How will Fabric notebooks receive parameters? |
| Delta MERGE | Match keys and update/insert behavior | Does the target runtime support the required semantics? |
| Secret scopes | Credentials and identity access | What approved identity and secret-management pattern is used? |
| Databricks Jobs | Task graph, retry, schedule | How will dependencies and retries be orchestrated? |
| Unity Catalog | Governance and data access | Which Fabric controls provide the required behavior? |

4. For each construct, classify the work as:
   - Reuse as-is (only when verified).
   - Refactor.
   - Re-architect.
   - Retire.
5. Record the test needed to approve the migration decision.

**Expected result:** You have a platform-specific refactoring list, not just a product-name mapping.

# Task 5 – Design the Fabric target architecture

1. Open [Target_Architecture.md](../../01_Business_Scenario/Target_Architecture.md).
2. Review the logical flow.
3. Create a design document named `Northstar_Fabric_Target_Design.md`.
4. Include:
   - Workspace strategy (development, test, production).
   - Lakehouse strategy for Bronze, Silver, Gold.
   - File landing and source naming conventions.
   - Notebook responsibilities.
   - Pipeline/orchestration responsibilities.
   - Data-quality and quarantine design.
   - Monitoring and audit metadata.
   - Security and access control assumptions.
   - Power BI/SQL consumption approach.
5. Use this candidate mapping as a starting point:

| Databricks source | Fabric candidate |
|---|---|
| Workspace | Fabric workspace(s) |
| DBFS/mount | OneLake/Lakehouse Files or supported integration |
| Delta tables | Fabric Lakehouse Delta tables |
| Notebooks | Fabric notebooks (refactor platform APIs) |
| Jobs/workflows | Fabric Data Factory pipelines and notebook orchestration |
| Unity Catalog | Fabric governance, workspace roles, OneLake security, lineage |
| Databricks SQL | Fabric Warehouse or Lakehouse SQL analytics endpoint |
| BI consumption | Power BI semantic model and reports |

6. For each row, explain the behavior that must be validated. Avoid claiming one-to-one feature parity.

**Expected result:** A target architecture description with explicit assumptions and decisions.

# Task 6 – Create migration waves and validation gates

1. Create a section named **Migration Waves** in your design document.
2. Define the following suggested waves:

   **Wave 1 – Platform foundation**
   - Workspace and access setup.
   - Capacity and environment readiness.
   - Landing, naming, and source inventory.
   - Git and release approach.

   **Wave 2 – Data engineering**
   - Bronze ingestion.
   - Silver cleansing and conformance.
   - Incremental processing and SCD.
   - Quality, orchestration, and reconciliation.

   **Wave 3 – Consumption and operations**
   - Gold dimensions/facts.
   - Semantic models and reports.
   - Monitoring, governance, and deployment.
   - Cutover and support.

3. For each wave, define:
   - Entry criteria.
   - Deliverables.
   - Exit criteria.
   - Validation checks.
   - Rollback/recovery approach.
   - Business owner and technical owner roles.

**Expected result:** A wave plan with measurable exit criteria.

# Task 7 – Complete a migration risk register

1. Open [Migration_Risk_Register_Template.csv](Migration_Risk_Register_Template.csv).
2. Download the template.
3. Add at least five further risks. Consider:
   - Feature differences in Delta behavior.
   - Data type or precision drift.
   - Incorrect grain in facts.
   - Missing referential integrity.
   - Capacity throttling or long-running Spark sessions.
   - Role/permission mismatches.
   - Incomplete data after a failed batch.
   - Cutover and rollback complexity.
4. Assign likelihood and impact as Low, Medium, or High.
5. Provide a mitigation, owner role, and status.
6. Save the completed file as `Northstar_Migration_Risk_Register.csv`.

**Expected result:** A risk register that can be used in a migration design review.

# Practice – Review a sample migration object

A source Databricks notebook:
- Reads a CSV from a DBFS mount.
- Uses a widget for a processing date.
- Calls a secret scope for a source credential.
- Writes a Delta table with MERGE.
- Is triggered by a multi-task Databricks Job.

Answer the following in your design document:

1. Which parts are business logic and may be reusable?
2. Which parts are platform-specific?
3. How will the processing date be passed to a Fabric notebook?
4. How will secrets and identity be handled?
5. Which Fabric orchestration design would you test?
6. How will you verify update/insert behavior?
7. How will you prove that retrying the job does not duplicate data?

# Challenge – Present your migration recommendation

Prepare a one-page recommendation for the Northstar architecture review board. Include:
- Target architecture.
- Workload migration waves.
- Top five risks.
- Test strategy.
- Rollback approach.
- Open decisions requiring business or platform approval.

# Submission evidence

Save these completed artifacts in your own approved storage:

- `Northstar_Business_Requirements_Notes.md`
- `Northstar_Migration_Inventory.csv`
- `Northstar_Fabric_Target_Design.md`
- `Northstar_Migration_Risk_Register.csv`
- One-page migration recommendation.

Do not commit participant answers to the public starter repository. Do not include credentials, client information, or tenant secrets.

# Troubleshooting

| Issue | Action |
|---|---|
| CSV opens with all values in one column | Select comma as the delimiter in your spreadsheet import dialog. |
| Cannot download a template | Use the GitHub file page and select Raw, or download the repository ZIP. |
| Source relationship is unclear | Record it as an assumption and propose a validation query for a later lab. |
| Unsure whether a feature maps directly | Describe the required behavior and a test; do not assume feature parity. |
| No Databricks workspace is available | Use the supplied reference architecture. A live source connection is not required. |

# Completion checklist

- [ ] Business questions mapped to source entities.
- [ ] Eight source files and business keys reviewed.
- [ ] Workload inventory completed.
- [ ] Databricks-specific constructs classified.
- [ ] Fabric target design documented.
- [ ] Migration waves and exit criteria documented.
- [ ] Risk register completed.
- [ ] Migration recommendation prepared.
- [ ] All evidence saved outside the temporary Skillable VM.
