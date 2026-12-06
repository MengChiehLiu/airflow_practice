"""File checks and row-level cleaning of daily transaction files."""

import csv
import logging
from datetime import date
from itertools import islice
from pathlib import Path

import numpy as np
import pandas as pd

from txn_pipeline import config

log = logging.getLogger(__name__)


class DataFileError(Exception):
    """File-level problem that must fail the pipeline run."""


def source_path(data_date: date) -> Path:
    """Return the landing file path for a data date."""
    return config.LANDING_DIR / f"transactions_{data_date:%Y%m%d}.csv"


def validate_file(path: Path) -> None:
    """Raise DataFileError if the file is missing, too small, has no data rows or lacks columns."""
    if not path.exists():
        raise DataFileError(f"{path.name}: file not found")
    size = path.stat().st_size
    if size < config.MIN_FILE_SIZE:
        raise DataFileError(f"{path.name}: file too small ({size} bytes)")
    with path.open(encoding="utf-8-sig", newline="") as f:
        rows = list(islice((r for r in csv.reader(f) if any(c.strip() for c in r)), 2))
    if len(rows) < 2:
        raise DataFileError(f"{path.name}: no data rows after header")
    missing = set(config.REQUIRED_COLUMNS) - {c.strip().lower() for c in rows[0]}
    if missing:
        raise DataFileError(f"{path.name}: missing columns {sorted(missing)}")


def clean(path: Path, data_date: date) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Read and validate a file; return (valid rows to load, rejected rows).

    Rejected rows are returned exactly as in the file; reasons are logged.
    Invalid rows are dropped before de-duplicating by transaction_id (keep last),
    so a bad correction never replaces a valid record.
    """
    raw = pd.read_csv(path, dtype=str, keep_default_na=False, encoding="utf-8-sig")
    raw.columns = raw.columns.str.strip().str.lower()

    df = raw.apply(lambda s: s.str.strip())
    if "currency" not in df:
        df["currency"] = ""
    df["status"] = df["status"].str.upper()
    df["currency"] = df["currency"].str.upper().replace("", config.DEFAULT_CURRENCY)

    ts = pd.to_datetime(
        df["transaction_time"].str.replace("/", "-"), format="%Y-%m-%d %H:%M:%S", errors="coerce"
    )
    amount = pd.to_numeric(df["amount"], errors="coerce")
    errors = pd.DataFrame({
        "INVALID_TRANSACTION_ID": ~df["transaction_id"].str.fullmatch(r"TXN\d{4}"),
        "INVALID_CUSTOMER_ID": ~df["customer_id"].str.fullmatch(r"C\d{3}"),
        "INVALID_TRANSACTION_TIME": ts.isna(),
        "INVALID_AMOUNT": ~((amount >= 0) & np.isfinite(amount)),
        "INVALID_STATUS": ~df["status"].isin(config.VALID_STATUSES),
        "INVALID_CURRENCY": ~df["currency"].isin(config.ALLOWED_CURRENCIES),
    })
    reasons = errors.apply(lambda row: ";".join(errors.columns[row]), axis=1)

    ok = reasons == ""
    valid = df[ok].assign(
        data_date=data_date, transaction_time=ts, transaction_date=ts.dt.date, amount=amount.round(2)
    ).drop_duplicates("transaction_id", keep="last")
    for i, reason in reasons[~ok].items():
        log.warning("%s line %d rejected: %s", path.name, i + 2, reason)
    return valid[config.DB_COLUMNS], raw[~ok]


def write_rejected(rejected: pd.DataFrame, data_date: date) -> None:
    """Write rejected rows to output/rejected, overwriting on rerun."""
    out = config.OUTPUT_DIR / "rejected"
    out.mkdir(parents=True, exist_ok=True)
    rejected.to_csv(out / f"rejected_{data_date:%Y%m%d}.csv", index=False)


if __name__ == "__main__":
    import sys
    from datetime import datetime

    if len(sys.argv) != 2:
        sys.exit("usage: python -m txn_pipeline.cleaning YYYYMMDD")
    data_date = datetime.strptime(sys.argv[1], "%Y%m%d").date()
    path = source_path(data_date)
    try:
        validate_file(path)
    except DataFileError as e:
        sys.exit(f"FAILED: {e}")
    valid, rejected = clean(path, data_date)
    print(f"valid ({len(valid)}):\n{valid.to_string(index=False)}\n")
    print(f"rejected ({len(rejected)}):\n{rejected.to_string(index=False)}")
