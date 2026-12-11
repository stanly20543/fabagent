import pandas as pd

file_path = "data/raw/spc_measurements.csv"

df = pd.read_csv(file_path)

null_df = df[df["parameter_value"].isna()].copy()

print("=== Overall Statistics ===")
print(f"Total records: {len(df)}")
print(f"Missing measurements: {len(null_df)}")
print(f"Missing percentage: {len(null_df) / len(df) * 100:.2f}%")

print("\n=== Missing Values by Parameter ===")
print(null_df["parameter_name"].value_counts())

print("\n=== Missing Values by Lot ===")
print(null_df.groupby("lot_id").size().sort_values(ascending=False).head(20))

print("\n=== Missing Values by Process Step ===")
print(
    null_df.groupby(["step_seq", "step_name"])
    .size()
    .sort_values(ascending=False)
    .head(20)
)

print("\n=== Missing Values by Measurement Date ===")
null_df["measured_at"] = pd.to_datetime(
    null_df["measured_at"], errors="coerce"
)

print(
    null_df.groupby(null_df["measured_at"].dt.date)
    .size()
    .sort_values(ascending=False)
    .head(20)
)

print("\n=== Sample Missing Records ===")
print(null_df.head(30).to_string(index=False))

print("\n=== Duplicate Measurement IDs ===")
print(f"All records: {df['measurement_id'].duplicated().sum()}")
print(f"Null records: {null_df['measurement_id'].duplicated().sum()}")

