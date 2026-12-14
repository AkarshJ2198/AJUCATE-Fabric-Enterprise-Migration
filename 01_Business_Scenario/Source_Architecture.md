# Source Architecture – Databricks Reference Estate

The source estate is represented as a reference architecture, not a live Databricks connection.

## Logical source flow

Synthetic operational extracts → landing files → Databricks-style Bronze Delta → Silver conformed entities → Gold business model → reporting.

## Source processing characteristics to assess

- PySpark DataFrame transformations.
- Delta table writes and MERGE operations.
- Batch and incremental processing.
- Deduplication and late-arriving records.
- Slowly changing dimensions.
- Schema changes and data-quality exceptions.
- Job parameters, dependencies, retries, and run logging.

## Migration assessment questions

For every source notebook or job, document:
1. Inputs and outputs.
2. Dependencies and scheduling assumptions.
3. Spark APIs and Databricks-specific utilities.
4. Delta operations and table semantics.
5. Secrets, mounts, file paths, and external connectors.
6. Data-quality controls and expected counts.
7. Operational ownership and failure/restart behavior.

A live source Databricks environment is not required for the custom labs. Reference notebooks and sample code are used to practice assessment and refactoring.
