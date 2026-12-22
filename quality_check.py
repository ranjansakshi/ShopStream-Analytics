from deltalake import DeltaTable

silver_path = "delta_lake/silver/orders"

df = DeltaTable(silver_path).to_pandas()

print("\n===== SILVER DATA QUALITY REPORT =====")

print("Total records:", len(df))

duplicates = df["order_id"].duplicated().sum()
print("Duplicate order IDs:", duplicates)

print("\nMissing values:")
print(df.isnull().sum())

print("\nInvalid quantities:", (df["quantity"] <= 0).sum())
print("Invalid amounts:", (df["total_amount"] < 0).sum())

print("\n===== CHECK COMPLETED =====")