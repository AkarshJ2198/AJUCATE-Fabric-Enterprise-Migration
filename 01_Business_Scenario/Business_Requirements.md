# Business Scenario – Northstar Manufacturing Group

## Company overview

Northstar Manufacturing Group is a fictional multi-plant manufacturer. It operates production facilities, sells finished goods through regional channels, manages suppliers, and tracks inventory movements across plants.

The company currently has a lakehouse-style analytics estate built with Databricks, PySpark, and Delta tables. Leadership wants to modernize the data engineering and analytics platform using Microsoft Fabric while preserving business definitions and improving governance, operational visibility, and delivery consistency.

All names, records, volumes, and metrics in this academy are synthetic and created for learning.

## Business goals

1. Consolidate manufacturing and supply-chain analytics in Microsoft Fabric.
2. Establish a layered Bronze/Silver/Gold data architecture.
3. Replace manual notebook execution with repeatable, parameterized processing.
4. Support incremental arrivals and late updates.
5. Preserve historical customer attributes where required.
6. Improve data quality, reconciliation, and operational observability.
7. Publish trusted analytical models for business users.

## Source domains

| Domain | Example entities | Business purpose |
|---|---|---|
| Master data | Customer, Product, Supplier, Plant | Business dimensions and reference attributes |
| Commercial | SalesOrder, SalesOrderDetail | Order intake, revenue, quantities |
| Supply chain | InventoryMovement | Stock movement and availability |
| Operations | Production | Plant output and operational performance |

## Target analytical questions

- What are net sales and order volumes by month, customer, product, and plant?
- Which products and plants contribute most to production volume?
- What is the inventory movement balance by plant and product?
- Which suppliers support the highest procurement volume?
- Which source batches failed validation or reconciliation?
- How do late-arriving changes affect the historical view?

## Training constraints

- No external SQL Server is required or assumed.
- Source extracts and change events are represented as repository CSV/JSON files.
- A Skillable VM may be reset; all starter materials must be recoverable from GitHub.
- Fabric capacity, workspace roles, and feature availability are tenant-dependent and must be tested before delivery.
