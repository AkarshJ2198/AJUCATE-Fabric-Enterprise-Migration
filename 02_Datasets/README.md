# Synthetic Manufacturing Dataset Pack

**Version:** 1.0.0  
**Data classification:** Synthetic training data only  
**Scenario:** Northstar Manufacturing Group

## Initial load files

| File | Rows | Grain |
|---|---:|---|
| Customer.csv | 20 | Customer |
| Product.csv | 12 | Product |
| Supplier.csv | 8 | Supplier |
| Plant.csv | 4 | Plant |
| SalesOrder.csv | 25 | Order header |
| SalesOrderDetail.csv | 50 | Order line |
| InventoryMovement.csv | 30 | Inventory movement |
| Production.csv | 20 | Production record |

## Change and exception files

- `Incremental_Load/Customer_Changes_20260401.csv`: two updates and one new customer.
- `Incremental_Load/SalesOrder_Changes_20260401.csv`: one update and one new order.
- `Invalid_Records/Customer_Invalid_20260401.csv`: missing key and invalid credit limit.
- `Schema_Drift/Product_Schema_V2_20260401.csv`: new optional columns `ProductFamily` and `LaunchDate`.

## Important

These files are intentionally compact for browser-based training and quick execution. The generator script creates larger deterministic datasets for extended practice. Validate expected row counts against the exact file version in use.
