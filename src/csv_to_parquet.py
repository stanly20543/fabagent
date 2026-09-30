from pathlib import Path

import pandas as pd


RAW_DIR = Path("data/raw")
PARQUET_DIR = Path("data/parquet")


def convert_csv_to_parquet():
    PARQUET_DIR.mkdir(parents=True, exist_ok=True)

    for csv_file in RAW_DIR.glob("*.csv"):
        df = pd.read_csv(csv_file)

        output_file = PARQUET_DIR / f"{csv_file.stem}.parquet"

        df.to_parquet(
            output_file,
            engine="pyarrow",
            index=False,
        )

        print(
            f"{csv_file.name}: "
            f"{len(df):,} rows → {output_file}"
        )


if __name__ == "__main__":
    convert_csv_to_parquet()