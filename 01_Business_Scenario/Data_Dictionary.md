# Data Dictionary

The training scenario uses these synthetic entities. Exact columns and data types will be defined alongside the generated CSV assets and notebook schemas.

| Entity | Grain | Key concept | Lab use |
|---|---|---|---|
| Customer | One row per customer version/current customer | CustomerID | Dimension and SCD Type 2 |
| Product | One row per product | ProductID | Product dimension and schema drift |
| Supplier | One row per supplier | SupplierID | Supplier dimension |
| Plant | One row per manufacturing plant | PlantID | Plant dimension |
| SalesOrder | One row per sales order | SalesOrderID | Order header and incremental changes |
| SalesOrderDetail | One row per order line | SalesOrderDetailID | Sales facts and product/customer analysis |
| InventoryMovement | One row per stock movement | InventoryMovementID | Inventory movement fact |
| Production | One row per production record | ProductionID | Manufacturing KPIs |

## Data handling

All records are synthetic. No real customer, employee, supplier, or client information should be introduced into the lab assets.
