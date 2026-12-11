from pathlib import Path
import pandas as pd
from src.validation.quality_checks import validate_parquet_file
from src.validation.dataset_rules import DATASET_RULES


PROJECT_ROOT = Path(__file__).resolve().parents[2]
PARQUET_DIR = PROJECT_ROOT / "data" / "parquet"


def main():
    results = []

    for file_path in sorted(PARQUET_DIR.glob("*.parquet")):
        dataset_name = file_path.stem
        rules = DATASET_RULES.get(dataset_name)

        if rules is None:
            result = {
                "dataset": dataset_name,
                "row_count": None,
                "status": "not_configured",
                "errors": ["No validation rules configured."],
            }
        else:
            result = validate_parquet_file(
                file_path=file_path,
                required_columns=rules["required_columns"],
                not_null_columns=rules.get("not_null_columns"),
                unique_key=rules.get("unique_key"),
            )

        results.append(result)

        print(f"\n[{result['status'].upper()}] {dataset_name}")

        for error in result["errors"]:
            print(f"  - {error}")

    report = pd.DataFrame([
        {
            "dataset": r["dataset"],
            "row_count": r["row_count"],
            "status": r["status"],
            "error_count": len(r["errors"]),
            "errors": " | ".join(r["errors"]),
        }
        for r in results
    ])

    report_dir = PROJECT_ROOT / "data" / "quality"
    report_dir.mkdir(parents=True, exist_ok=True)

    report_path = report_dir / "quality_report.csv"
    report.to_csv(report_path, index=False)

    print(f"\nReport saved to: {report_path}")

    # Do not permit downstream ingestion if any dataset
    # failed validation or lacks configured rules.
    failed = report[
        report["status"] != "passed"
    ]

    if not failed.empty:
        raise SystemExit(
            f"Quality gate failed: {len(failed)} "
            "dataset(s) did not pass."
        )

    print("\nAll configured datasets passed validation.")


if __name__ == "__main__":
    main()