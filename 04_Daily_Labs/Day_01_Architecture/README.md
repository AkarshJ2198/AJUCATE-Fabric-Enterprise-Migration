# Day 1 – Architecture Assessment and Migration Planning

**Duration:** 4 hours  
**Mode:** Learn → Practice → Challenge  
**Scenario:** Northstar Manufacturing Group is moving its Databricks-style manufacturing analytics estate to Microsoft Fabric.

## Business outcome

Produce a defensible source-to-target migration assessment. The deliverable is not just a diagram: it must explain workload dependencies, data movement, platform-specific refactoring, security assumptions, validation, and migration risks.

## Learning objectives

By the end of this lab, you can:
- Explain the source and target medallion architectures.
- Inventory source tables, notebooks, and orchestration dependencies.
- Identify Databricks-specific constructs that need refactoring.
- Map source objects to Fabric items without assuming one-to-one feature parity.
- Define migration waves, validation gates, and rollback considerations.

## Prerequisites

- Complete Lab 00.
- Review the Northstar [business requirements](../../01_Business_Scenario/Business_Requirements.md), [source architecture](../../01_Business_Scenario/Source_Architecture.md), and [target architecture](../../01_Business_Scenario/Target_Architecture.md).
- Download the repository ZIP or clone the repository.
- No live Databricks or SQL Server connection is required.

## Architecture exercise

Use this logical source flow:

Operational extracts → landing → Databricks Bronze Delta → Silver conformed data → Gold model → BI.

Design the target flow:

File extracts → OneLake/Lakehouse Files → Fabric Bronze → Fabric Silver → Fabric Gold → Power BI / SQL analytics.

## Part A – Understand the business workload (30 min)

1. Read the business goals and target analytical questions in the business requirements.
2. Identify the master-data entities: Customer, Product, Supplier, Plant.
3. Identify transactional entities: SalesOrder, SalesOrderDetail, InventoryMovement, Production.
4. For each entity, record its business grain and natural/business key using the data dictionary.
5. Explain which entities are dimensions, facts, or reference data and why.

**Checkpoint A:** You can explain the purpose and grain of all eight entities.

## Part B – Build the source inventory (45 min)

1. Open `03_Databricks_Reference/Migration_Inventory_Template.csv`.
2. Add rows for all eight source tables and the key processing notebooks/jobs described in the scenario.
3. For every notebook/job, record its inputs, outputs, schedule, dependencies, and platform-specific constructs.
4. Flag DBFS/mount paths, `dbutils`, widgets, secret scopes, Delta MERGE, and job task dependencies for assessment.
5. Assign a migration priority based on business criticality and dependency order.

Do not mark a feature as unsupported solely because it looks different. Record the required behavior and validate the Fabric implementation against current product capabilities.

**Checkpoint B:** Inventory includes source objects, dependencies, risks, target candidates, and priority.

## Part C – Map to Fabric (45 min)

Create a source-to-target mapping table with at least these rows:

| Source concept | Fabric target candidate | Migration decision |
|---|---|---|
| Databricks workspace | Fabric workspace(s) | Separate environments according to lifecycle and access needs. |
| DBFS/mount paths | OneLake/Lakehouse Files | Replace path assumptions; test file access and shortcuts/connectors. |
| Delta tables | Fabric Lakehouse Delta tables | Validate supported Delta features and table behavior. |
| Databricks notebooks | Fabric notebooks | Refactor platform-specific utilities and parameters. |
| Databricks Jobs | Data Factory pipelines / notebook orchestration | Rebuild dependencies, retries, and operational monitoring. |
| Unity Catalog controls | Fabric governance, workspace roles, OneLake security, lineage | Map controls and responsibilities; do not assume feature equivalence. |
| Databricks SQL/BI | Warehouse, SQL analytics endpoint, Power BI | Select based on workload and consumption pattern. |

For each mapping, write:
- What stays the same.
- What changes.
- What must be tested.
- What could block the migration.

## Part D – Design migration waves (30 min)

Propose three waves:
1. Foundation: workspace, access, Lakehouse, naming, Git, source inventory.
2. Data engineering: Bronze/Silver, incremental processing, quality and orchestration.
3. Consumption and operations: Gold, semantic model, security, monitoring, deployment.

For each wave define entry criteria, exit criteria, validation, and rollback approach.

## Practice – Migration risk review (20 min)

Review these risks and add at least two of your own:
- Platform-specific code is copied without refactoring.
- Delta behavior differs from the source assumptions.
- A source table is migrated before its dependencies.
- Security permissions are not mapped.
- Row counts match but business aggregates do not.
- A reset or failed run leaves incomplete data.

Rank each risk by likelihood and impact; propose a mitigation and owner role.

## Challenge – Make the migration decision (25 min)

The source team uses a Databricks notebook that reads from a DBFS mount, calls a secret scope, performs a Delta MERGE, and is triggered by a multi-task job.

Write a one-page migration decision:
- Which parts can be reused conceptually?
- Which parts must be rewritten?
- Which Fabric components are candidates?
- What security and deployment questions remain?
- What tests are required before production cutover?

## Submission evidence

Save your completed inventory, source-to-target mapping, wave plan, and risk register in your own approved storage. Do not commit participant answers to this public starter repository.

## Completion checklist

- [ ] Business entities and grains understood.
- [ ] Source inventory completed.
- [ ] Platform-specific constructs identified.
- [ ] Fabric target mapping documented.
- [ ] Migration waves and validation gates defined.
- [ ] Risk register and migration decision completed.
