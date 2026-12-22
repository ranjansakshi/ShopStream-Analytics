from deltalake import DeltaTable

gold_path = "delta_lake/gold"

tables = [
    "business_summary",
    "product_sales",
    "customer_sales"
]

print("\n===== GOLD DATA QUALITY REPORT =====")

for table in tables:
    path = f"{gold_path}/{table}"

    df = DeltaTable(path).to_pandas()

    print(f"\nTable: {table}")
    print("Total records:", len(df))
    print("Missing values:", df.isnull().sum().sum())

    if len(df) == 0:
        print("Status: EMPTY")
    elif df.isnull().sum().sum() > 0:
        print("Status: CHECK REQUIRED")
    else:
        print("Status: PASSED")

print("\n===== GOLD CHECK COMPLETED =====")