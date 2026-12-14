"""Generate a deterministic, synthetic Northstar Manufacturing dataset.

Usage:
    python generate_northstar_data.py --output ./northstar_data --seed 700

Only synthetic data is generated. No external packages are required.
"""
import argparse
import csv
import random
from datetime import date, timedelta
from pathlib import Path

def write_csv(path, rows, fields):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", default="./northstar_data")
    parser.add_argument("--seed", type=int, default=700)
    parser.add_argument("--customers", type=int, default=500)
    parser.add_argument("--products", type=int, default=100)
    parser.add_argument("--suppliers", type=int, default=60)
    parser.add_argument("--orders", type=int, default=10000)
    parser.add_argument("--order-lines", type=int, default=25000)
    parser.add_argument("--inventory-movements", type=int, default=5000)
    parser.add_argument("--production-records", type=int, default=2500)
    args = parser.parse_args()

    random.seed(args.seed)
    root = Path(args.output)
    initial = root / "Initial_Load"
    incremental = root / "Incremental_Load"
    invalid = root / "Invalid_Records"
    drift = root / "Schema_Drift"

    cities = [("Bengaluru", "Karnataka"), ("Pune", "Maharashtra"),
              ("Chennai", "Tamil Nadu"), ("Hyderabad", "Telangana"),
              ("Mysuru", "Karnataka")]
    segments = ["Industrial", "Retail", "Automotive", "Wholesale"]
    categories = ["Components", "Electrical", "Mechanical", "IoT"]

    plants = [
        {"PlantID": f"PL{i:02d}", "PlantName": name, "City": city,
         "State": state, "CapacityUnits": capacity}
        for i, (name, city, state, capacity) in enumerate([
            ("Bengaluru Assembly", "Bengaluru", "Karnataka", 12000),
            ("Pune Components", "Pune", "Maharashtra", 10000),
            ("Chennai Motors", "Chennai", "Tamil Nadu", 9000),
            ("Hyderabad Systems", "Hyderabad", "Telangana", 8500)], 1)
    ]

    customers = []
    for i in range(1, args.customers + 1):
        city, state = random.choice(cities)
        customers.append({
            "CustomerID": f"C{i:05d}", "CustomerName": f"Northstar Customer {i:05d}",
            "Segment": random.choice(segments), "City": city, "State": state,
            "Country": "India", "CreditLimit": random.randrange(50000, 500001, 5000),
            "EffectiveDate": "2026-01-01", "IsActive": "true"
        })

    products = [{
        "ProductID": f"P{i:04d}", "ProductName": f"Manufacturing Product {i:04d}",
        "Category": random.choice(categories), "UnitCost": round(random.uniform(100, 5000), 2),
        "ListPrice": round(random.uniform(150, 8000), 2), "IsActive": "true"
    } for i in range(1, args.products + 1)]

    suppliers = []
    for i in range(1, args.suppliers + 1):
        city, _ = random.choice(cities)
        suppliers.append({
            "SupplierID": f"S{i:04d}", "SupplierName": f"Northstar Supplier {i:04d}",
            "SupplierTier": random.choice(["Strategic", "Preferred", "Standard"]),
            "City": city, "IsActive": "true"
        })

    start = date(2026, 1, 1)
    orders = []
    for i in range(1, args.orders + 1):
        orders.append({
            "SalesOrderID": f"SO{i:07d}",
            "CustomerID": f"C{random.randint(1, args.customers):05d}",
            "PlantID": f"PL{random.randint(1, 4):02d}",
            "OrderDate": (start + timedelta(days=random.randrange(90))).isoformat(),
            "OrderStatus": random.choice(["Open", "Processing", "Shipped", "Delivered"]),
            "Currency": "INR"
        })

    order_lines = []
    for i in range(1, args.order_lines + 1):
        order_lines.append({
            "SalesOrderDetailID": f"D{i:08d}",
            "SalesOrderID": random.choice(orders)["SalesOrderID"],
            "ProductID": f"P{random.randint(1, args.products):04d}",
            "Quantity": random.randint(1, 30),
            "UnitPrice": round(random.uniform(250, 12000), 2),
            "DiscountPct": random.choice([0, 0, 0, 5, 10, 15])
        })

    movements = []
    for i in range(1, args.inventory_movements + 1):
        movement_type = random.choice(["Receipt", "Issue", "Adjustment"])
        qty = random.randint(1, 200) * (-1 if movement_type == "Issue" else 1)
        movements.append({
            "InventoryMovementID": f"IM{i:08d}",
            "PlantID": f"PL{random.randint(1, 4):02d}",
            "ProductID": f"P{random.randint(1, args.products):04d}",
            "MovementDate": (start + timedelta(days=random.randrange(90))).isoformat(),
            "MovementType": movement_type, "Quantity": qty
        })

    production = []
    for i in range(1, args.production_records + 1):
        planned = random.randrange(100, 1001, 25)
        rejected = random.randint(0, max(1, planned // 20))
        produced = random.randint(max(1, planned - 100), planned + 50)
        production.append({
            "ProductionID": f"PR{i:08d}", "PlantID": f"PL{random.randint(1, 4):02d}",
            "ProductID": f"P{random.randint(1, args.products):04d}",
            "ProductionDate": (start + timedelta(days=random.randrange(90))).isoformat(),
            "PlannedUnits": planned, "ProducedUnits": produced, "RejectedUnits": rejected
        })

    write_csv(initial / "Customer.csv", customers, list(customers[0]))
    write_csv(initial / "Product.csv", products, list(products[0]))
    write_csv(initial / "Supplier.csv", suppliers, list(suppliers[0]))
    write_csv(initial / "Plant.csv", plants, list(plants[0]))
    write_csv(initial / "SalesOrder.csv", orders, list(orders[0]))
    write_csv(initial / "SalesOrderDetail.csv", order_lines, list(order_lines[0]))
    write_csv(initial / "InventoryMovement.csv", movements, list(movements[0]))
    write_csv(initial / "Production.csv", production, list(production[0]))

    customer_changes = [
        {"CustomerID": customers[0]["CustomerID"], "CustomerName": customers[0]["CustomerName"],
         "Segment": "Strategic Industrial", "City": "Chennai", "State": "Tamil Nadu",
         "Country": "India", "CreditLimit": 250000, "EffectiveDate": "2026-04-01",
         "IsActive": "true", "ChangeType": "UPDATE", "BatchID": "BATCH_20260401"},
        {"CustomerID": f"C{args.customers + 1:05d}", "CustomerName": "New Horizon Manufacturing",
         "Segment": "Industrial", "City": "Coimbatore", "State": "Tamil Nadu",
         "Country": "India", "CreditLimit": 100000, "EffectiveDate": "2026-04-01",
         "IsActive": "true", "ChangeType": "INSERT", "BatchID": "BATCH_20260401"}
    ]
    write_csv(incremental / "Customer_Changes_20260401.csv", customer_changes, list(customer_changes[0]))

    order_changes = [
        {"SalesOrderID": orders[0]["SalesOrderID"], "CustomerID": orders[0]["CustomerID"],
         "PlantID": orders[0]["PlantID"], "OrderDate": orders[0]["OrderDate"],
         "OrderStatus": "Shipped", "Currency": "INR", "UpdatedAt": "2026-04-01T08:00:00Z",
         "ChangeType": "UPDATE"},
        {"SalesOrderID": f"SO{args.orders + 1:07d}", "CustomerID": customers[1]["CustomerID"],
         "PlantID": "PL01", "OrderDate": "2026-04-01", "OrderStatus": "Open",
         "Currency": "INR", "UpdatedAt": "2026-04-01T09:00:00Z", "ChangeType": "INSERT"}
    ]
    write_csv(incremental / "SalesOrder_Changes_20260401.csv", order_changes, list(order_changes[0]))

    invalid_rows = [
        {"CustomerID": "", "CustomerName": "Missing Key Ltd", "Segment": "Retail",
         "City": "Bengaluru", "State": "Karnataka", "Country": "India",
         "CreditLimit": 50000, "EffectiveDate": "2026-04-01", "IsActive": "true",
         "RejectReason": "MISSING_CUSTOMER_ID"},
        {"CustomerID": customers[1]["CustomerID"], "CustomerName": "Invalid Credit Ltd",
         "Segment": "Retail", "City": "Pune", "State": "Maharashtra", "Country": "India",
         "CreditLimit": -500, "EffectiveDate": "2026-04-01", "IsActive": "true",
         "RejectReason": "NEGATIVE_CREDIT_LIMIT"}
    ]
    write_csv(invalid / "Customer_Invalid_20260401.csv", invalid_rows, list(invalid_rows[0]))

    drift_rows = [
        {"ProductID": f"P{args.products + 1:04d}", "ProductName": "Smart Sensor Gateway",
         "Category": "IoT", "UnitCost": 1800, "ListPrice": 2600, "IsActive": "true",
         "ProductFamily": "Connected Devices", "LaunchDate": "2026-04-01"}
    ]
    write_csv(drift / "Product_Schema_V2_20260401.csv", drift_rows, list(drift_rows[0]))

    print(f"Generated synthetic dataset under: {root.resolve()}")
    print("Initial row counts:")
    for name, rows in [("Customer", customers), ("Product", products), ("Supplier", suppliers),
                       ("Plant", plants), ("SalesOrder", orders), ("SalesOrderDetail", order_lines),
                       ("InventoryMovement", movements), ("Production", production)]:
        print(f"  {name}: {len(rows)}")

if __name__ == "__main__":
    main()
