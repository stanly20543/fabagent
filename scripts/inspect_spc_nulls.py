
import pandas as pd

file_path = "data/raw/spc_measurements.csv"

df = pd.read_csv(file_path)

print("=== Dataset Overview ===")
print(f"Rows: {len(df)}")
print(f"Columns: {len(df.columns)}")
print(f"Null parameter_value: {df['parameter_value'].isna().sum()}")

print("\n=== Null Percentage ===")
print(
    f"{df['parameter_value'].isna().mean() * 100:.2f}%"
)

print("\n=== Sample Rows With Null Values ===")
print(
    df[df["parameter_value"].isna()]
    .head(20)
    .to_string(index=False)
)

print("\n=== Null Counts by Column ===")
print(df.isna().sum())

print("\n=== Nulls by Parameter ===")
if "parameter_name" in df.columns:
    print(
        df[df["parameter_value"].isna()]
        .groupby("parameter_name")
        .size()
        .sort_values(ascending=False)
    )

print("\n=== Nulls by Equipment ===")
if "equipment_id" in df.columns:
    print(
        df[df["parameter_value"].isna()]
        .groupby("equipment_id")
        .size()
        .sort_values(ascending=False)
    )
