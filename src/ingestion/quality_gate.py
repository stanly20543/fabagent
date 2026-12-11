from pathlib import Path
import subprocess
import sys
import pandas as pd


PROJECT_ROOT = Path(__file__).resolve().parents[2]
REPORT_PATH = PROJECT_ROOT / "data" / "quality" / "quality_report.csv"


def run_quality_gate() -> tuple[bool, pd.DataFrame]:

    command = [
        sys.executable,
        "-m",
        "src.validation.run_validation",
    ]

    print("\n=== FabAgent Data Quality Gate ===")

    result = subprocess.run(
        command,
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )

    if result.stdout:
        print(result.stdout)

    if result.stderr:
        print(result.stderr)

    if not REPORT_PATH.exists():
        raise FileNotFoundError(
            f"Validation report was not generated: {REPORT_PATH}"
        )

    report = pd.read_csv(REPORT_PATH)

    required_columns = {"dataset", "row_count", "status", "error_count", "errors"}
    missing_columns = required_columns - set(report.columns)

    if missing_columns:
        raise ValueError(
            f"Quality report is missing columns: {sorted(missing_columns)}"
        )

    all_passed = (
        not report.empty
        and report["status"].astype(str).str.upper().eq("PASSED").all()
        and result.returncode == 0
    )

    if all_passed:
        print("QUALITY GATE: PASSED — ingestion may proceed.")
    else:
        print("QUALITY GATE: FAILED — ingestion must be blocked.")

    return all_passed, report
