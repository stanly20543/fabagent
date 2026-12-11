from pathlib import Path
import pandas as pd
from src.validation.dataset_rules import DATASET_RULES

PROJECT_ROOT = Path(__file__).resolve().parents[2]
PARQUET_DIR = PROJECT_ROOT / "data" / "parquet"


def main():
    for file_path in sorted(PARQUET_DIR.glob("*.parquet")):
        backup = PARQUET_DIR / "backup" / f"{file_path.stem}_backup.parquet"
        # backup = file_path.with_name(file_path.stem + "_backup.parquet")
        df = pd.read_parquet(file_path)

        # Refuse to overwrite if the business key has conflicting records.
        key = DATASET_RULES[file_path.stem].get("unique_key")
        duplicate_keys = df[df.duplicated(subset=key, keep=False)]

        conflicting_keys = (
            duplicate_keys.groupby(key, dropna=False)
            .filter(lambda group: len(group.drop_duplicates()) > 1)
        )

        if not conflicting_keys.empty:
            raise ValueError(
                "Conflicting records share the same business key. "
                "Investigate before deduplicating."
            )

        exact_duplicates = int(df.duplicated().sum())

        if exact_duplicates:
            df.to_parquet(backup, index=False)
            df = df.drop_duplicates().reset_index(drop=True)
            df.to_parquet(file_path, index=False)

        print(f"Dataset: {file_path.stem}")
        print(f"Exact duplicate rows removed: {exact_duplicates}")
        print(f"Rows remaining: {len(df)}")
        print(f"Backup saved to: {backup if exact_duplicates else 'not needed'}")
        print("---")

if __name__ == "__main__":
    main()