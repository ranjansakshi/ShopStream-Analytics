
from pathlib import Path
from deltalake import DeltaTable

GOLD_PATH = Path("delta_lake/gold")
OUTPUT_PATH = Path("dashboard_data")

tables = [
    "business_summary",
    "product_sales",
    "customer_sales"
]

for table_name in tables:
    delta_path = GOLD_PATH / table_name
    output_file = OUTPUT_PATH / f"{table_name}.csv"

    df = DeltaTable(str(delta_path)).to_pyarrow_table().to_pandas()
    df.to_csv(output_file, index=False)

    print(f"Exported {table_name}: {len(df)} rows")

print("Gold data export completed!")
