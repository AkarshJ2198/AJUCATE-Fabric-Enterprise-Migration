# Target Architecture – Microsoft Fabric

## Logical target

File-based source extracts → OneLake/Lakehouse Files → Bronze Delta tables → Silver conformed Delta tables → Gold dimensions/facts → SQL analytics and Power BI.

Fabric Data Factory pipelines and notebooks provide orchestration and transformation where the assigned tenant supports the required capabilities.

## Design principles

- Separate raw, validated/conformed, and business-ready data.
- Parameterize reusable notebook logic.
- Make loads restartable and repeatable.
- Record batch identifiers, source file names, processing timestamps, and row counts.
- Quarantine invalid rows rather than silently dropping them.
- Reconcile source and target outcomes.
- Keep secrets outside notebooks and source control.
- Document assumptions about capacity, permissions, connectors, and item availability.

## Mapping considerations

| Source concept | Fabric target consideration |
|---|---|
| Databricks workspace | Fabric workspace(s), based on environment and lifecycle |
| DBFS/mount paths | OneLake/Lakehouse Files and supported shortcuts/connectors |
| Delta tables | Fabric Lakehouse Delta tables; validate feature compatibility |
| Databricks notebooks | Fabric notebooks; refactor platform-specific APIs |
| Jobs/workflows | Fabric Data Factory pipelines and notebook orchestration |
| Unity Catalog/governance | Fabric governance, workspace roles, OneLake security, lineage; map controls deliberately |
| Databricks SQL/BI | Fabric Warehouse or Lakehouse SQL analytics endpoint and Power BI, based on workload |

This is a conceptual mapping. It is not a claim of one-to-one feature parity. Validate the current Fabric and source-platform feature set before planning a real migration.
