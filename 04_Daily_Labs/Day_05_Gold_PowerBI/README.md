---
lab:
  title: 'Publish Northstar manufacturing analytics using Gold tables and Power BI'
  module: 'Build a star schema, define business measures, and validate analytical outputs'
---

# Day 5 – Gold modelling and Power BI analytics

**Estimated duration:** 4 hours

## Scenario

Northstar leadership needs a trusted analytical model for sales, inventory, and production. You will inspect the Gold layer, validate fact grain and dimensions, create a semantic model, define measures, and build a report.

## Learning objectives

- Explain fact table grain and dimensional relationships.
- Validate Gold facts and dimensions.
- Create or inspect a semantic model.
- Define DAX measures for sales, volume, inventory, and production.
- Build and validate report visuals.

## Prerequisites

1. Complete Day 2 and Day 4.
2. Confirm Gold tables exist in `lh_northstar_manufacturing`.
3. Use a workspace with semantic-model and report creation permissions. If unavailable, complete the SQL and design tasks and record the restriction.
4. Open the [NB_05_Northstar_Analytics_Validation.py starter source](../../05_Fabric_Notebooks/Gold/NB_05_Northstar_Analytics_Validation.py) for the PySpark KPI and analytical validation steps.

## Task 1 – Validate the Gold model

1. Open Fabric and navigate to your workspace.
2. Open `lh_northstar_manufacturing`.
3. Select the SQL analytics endpoint view.
4. Select **New SQL query**.
5. Run:

```sql
SELECT 'gold_dim_customer' AS TableName, COUNT_BIG(*) AS RowCount FROM gold_dim_customer
UNION ALL SELECT 'gold_dim_product', COUNT_BIG(*) FROM gold_dim_product
UNION ALL SELECT 'gold_dim_plant', COUNT_BIG(*) FROM gold_dim_plant
UNION ALL SELECT 'gold_fact_sales', COUNT_BIG(*) FROM gold_fact_sales
UNION ALL SELECT 'gold_fact_inventory', COUNT_BIG(*) FROM gold_fact_inventory
UNION ALL SELECT 'gold_fact_production', COUNT_BIG(*) FROM gold_fact_production;
```

6. Compare the results with the outputs from Day 2.
7. Confirm that Sales fact grain is one row per SalesOrderDetailID.

## Task 2 – Inspect relationships and model design

1. In the workspace, locate the Lakehouse and its semantic-model creation option.
2. If a model was created in Day 2, open it. Otherwise create `SM_Northstar_Manufacturing`.
3. Include the Gold dimension and fact tables.
4. Switch to Model view.
5. Create or verify relationships:
   - gold_dim_customer[CustomerID] → gold_fact_sales[CustomerID]
   - gold_dim_product[ProductID] → gold_fact_sales[ProductID]
   - gold_dim_plant[PlantID] → gold_fact_sales[PlantID]
   - gold_dim_plant[PlantID] → gold_fact_production[PlantID]
   - gold_dim_product[ProductID] → gold_fact_inventory[ProductID]
   - gold_dim_product[ProductID] → gold_fact_production[ProductID]
6. Set one-to-many cardinality from dimension to fact and single-direction filtering unless the design requires otherwise.
7. Save the model.

## Task 3 – Create DAX measures

1. Open the semantic model.
2. Select the Sales fact table.
3. Choose **New measure**.
4. Create the following measures one at a time:

```dax
Total Sales = SUM(gold_fact_sales[NetSalesAmount])

Gross Sales = SUM(gold_fact_sales[GrossAmount])

Total Discount = SUM(gold_fact_sales[DiscountAmount])

Units Sold = SUM(gold_fact_sales[Quantity])

Order Count = DISTINCTCOUNT(gold_fact_sales[SalesOrderID])

Average Order Value = DIVIDE([Total Sales], [Order Count])

Average Selling Price = DIVIDE([Total Sales], [Units Sold])
```

5. Select the Production fact table and create:

```dax
Planned Units = SUM(gold_fact_production[PlannedUnits])

Produced Units = SUM(gold_fact_production[ProducedUnits])

Rejected Units = SUM(gold_fact_production[RejectedUnits])

Production Attainment % = DIVIDE([Produced Units], [Planned Units])

Reject Rate % = DIVIDE([Rejected Units], [Produced Units])
```

6. Format currency measures as currency/decimal values and percentages as percentages.
7. Save the semantic model.

## Task 4 – Build a Power BI report

1. From the semantic model, choose **New report** or open Power BI report authoring.
2. Rename the report `Northstar_Manufacturing_Operations`.
3. Add a Card visual for Total Sales.
4. Add a Card visual for Order Count.
5. Add a Card visual for Units Sold.
6. Add a clustered column chart:
   - Axis: CustomerName.
   - Values: Total Sales.
   - Sort descending by Total Sales.
7. Add a bar chart:
   - Axis: PlantName.
   - Values: Produced Units and Planned Units.
8. Add a line chart:
   - Axis: OrderDate or the related Date dimension.
   - Values: Total Sales.
9. Add slicers for Product Category and PlantName.
10. Save the report.

## Task 5 – Validate report values against SQL

1. Return to the SQL analytics endpoint.
2. Run the sales aggregate:

```sql
SELECT
    COUNT(DISTINCT SalesOrderID) AS OrderCount,
    SUM(Quantity) AS UnitsSold,
    SUM(GrossAmount) AS GrossSales,
    SUM(DiscountAmount) AS TotalDiscount,
    SUM(NetSalesAmount) AS TotalSales
FROM gold_fact_sales;
```

3. Compare each result with the corresponding report card.
4. Run the production aggregate:

```sql
SELECT
    SUM(PlannedUnits) AS PlannedUnits,
    SUM(ProducedUnits) AS ProducedUnits,
    SUM(RejectedUnits) AS RejectedUnits
FROM gold_fact_production;
```

5. Compare with report totals. Explain any mismatch caused by filters, relationships, or aggregation logic.

## Practice exercise

Add a matrix with Product Category on rows, PlantName on columns, and Total Sales as values. Add conditional formatting to highlight high-value intersections.

## Challenge

Add a month-over-month sales comparison measure and a production yield trend. Document how you would handle multiple date roles for order date, inventory movement date, and production date.

## Troubleshooting

| Issue | Check |
|---|---|
| Relationship cannot be created | Confirm data types match and dimension keys are unique. |
| Visual shows blank | Check relationship direction and unmatched foreign keys. |
| DAX measure differs from SQL | Check report filters, duplicate fact rows, and measure definitions. |
| Semantic model option missing | Confirm workspace permissions and tenant feature availability. |
| Report cannot be saved | Check workspace role and licensing/capacity. |

## Homework – Business analytics deliverable

Submit the report or semantic-model design, DAX measures, SQL reconciliation outputs, and a one-page note explaining the business meaning of Total Sales, Average Order Value, Production Attainment, and Reject Rate.

## Completion checklist

- [ ] Gold row counts and fact grain validated.
- [ ] Semantic model created or permission issue recorded.
- [ ] Dimension-to-fact relationships created.
- [ ] Sales and production measures created.
- [ ] At least four visuals and two slicers created.
- [ ] Report totals reconciled with SQL.
- [ ] Evidence saved outside temporary VM.
