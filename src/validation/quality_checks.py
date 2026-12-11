from pathlib import Path
import pandas as pd


def validate_not_empty(df: pd.DataFrame) -> list[str]:
    """A dataset must contain at least one row."""
    errors = []

    if df.empty:
        errors.append("Dataset contains no rows.")

    return errors


def validate_required_columns(df: pd.DataFrame, required_columns: list[str],) -> list[str]:
    """Check that all required columns exist."""
    missing = set(required_columns) - set(df.columns)

    if missing:
        return [
            f"Missing required columns: {sorted(missing)}"
        ]

    return []


def validate_not_null(df: pd.DataFrame, columns: list[str],) -> list[str]:
    """Check critical columns for null values."""
    errors = []

    for column in columns:
        if column not in df.columns:
            errors.append(
                f"Cannot check nulls: column '{column}' is missing."
            )
            continue

        null_count = int(df[column].isna().sum())

        if null_count > 0:
            errors.append(
                f"Column '{column}' contains {null_count} null values."
            )

    return errors


def validate_unique(df: pd.DataFrame,columns: list[str],) -> list[str]:
    """Check that a key or combination of columns is unique."""
    errors = []

    missing = set(columns) - set(df.columns)

    if missing:
        return [
            f"Cannot check uniqueness; missing columns: {sorted(missing)}"
        ]

    duplicate_count = int(
        df.duplicated(subset=columns).sum()
    )

    if duplicate_count > 0:
        errors.append(
            f"Found {duplicate_count} duplicate rows "
            f"for key {columns}."
        )

    return errors


def validate_numeric_range(
    df: pd.DataFrame,
    column: str,
    minimum: float | None = None,
    maximum: float | None = None,
) -> list[str]:
    """Validate a numeric column against optional bounds."""
    errors = []

    if column not in df.columns:
        return [f"Missing numeric column: '{column}'."]

    if not pd.api.types.is_numeric_dtype(df[column]):
        return [f"Column '{column}' is not numeric."]

    if df[column].isna().any():
        errors.append(
            f"Column '{column}' contains null values."
        )

    if minimum is not None:
        count = int((df[column] < minimum).sum())
        if count:
            errors.append(
                f"Column '{column}' has {count} values below {minimum}."
            )

    if maximum is not None:
        count = int((df[column] > maximum).sum())
        if count:
            errors.append(
                f"Column '{column}' has {count} values above {maximum}."
            )

    return errors


def validate_parquet_file(
    file_path: Path,
    required_columns: list[str],
    not_null_columns: list[str] | None = None,
    unique_key: list[str] | None = None,
) -> dict:
    """Run basic quality checks on a Parquet file."""
    try:
        df = pd.read_parquet(file_path)

        errors = []
        errors += validate_not_empty(df)
        errors += validate_required_columns(
            df, required_columns
        )

        if not_null_columns:
            errors += validate_not_null(
                df, not_null_columns
            )

        if unique_key:
            errors += validate_unique(
                df, unique_key
            )

        return {
            "dataset": file_path.stem,
            "row_count": len(df),
            "status": "passed" if not errors else "failed",
            "errors": errors,
        }

    except Exception as exc:
        return {
            "dataset": file_path.stem,
            "row_count": None,
            "status": "failed",
            "errors": [
                f"Unable to read or validate file: {exc}"
            ],
        }