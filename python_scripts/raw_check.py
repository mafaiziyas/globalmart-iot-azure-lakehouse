from pathlib import Path
import pandas as pd

raw_path = Path("data/raw/warehouse_iot_dataset.csv")
df = pd.read_csv(raw_path)

print("Path:", raw_path)
print("Shape (rows, cols):", df.shape)
print("Total nulls:", int(df.isna().sum().sum()))
print("\nFirst 5 rows:")
print(df.head(5).to_string())