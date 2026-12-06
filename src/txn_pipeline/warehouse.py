"""Warehouse (PostgreSQL) reads and writes. Every write replaces one data_date partition."""

from datetime import date
from functools import lru_cache

import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

from txn_pipeline import config

REBUILD_SUMMARY_SQL = text("""
WITH tp1 AS (
    SELECT *,
           ROW_NUMBER() OVER (PARTITION BY transaction_id ORDER BY data_date DESC) AS serial_id
    FROM transactions
    WHERE data_date BETWEEN CAST(:d AS date) - :lookback AND :d
)
INSERT INTO daily_success_summary
    (data_date, transaction_date, currency, transaction_count, total_amount)
SELECT :d, transaction_date, currency, COUNT(*), SUM(amount)
FROM tp1
WHERE serial_id = 1
  AND status = 'SUCCESS'
  AND transaction_date BETWEEN CAST(:d AS date) - :lookback AND :d
GROUP BY transaction_date, currency
""")


@lru_cache
def get_engine() -> Engine:
    """Return a cached SQLAlchemy engine for the warehouse database."""
    return create_engine(config.WAREHOUSE_URI)


def replace(table: str, key: str, value, df: pd.DataFrame) -> None:
    """Delete rows where key = value, then append df, in one DB transaction."""
    with get_engine().begin() as conn:
        conn.execute(text(f"DELETE FROM {table} WHERE {key} = :v"), {"v": value})
        df.to_sql(table, conn, if_exists="append", index=False)


def rebuild_summary(data_date: date) -> None:
    """Recompute summaries of transaction dates d, d-1, d-2 for data_date d.

    Takes the latest version of each transaction_id among data_dates in that
    window, then keeps those whose transaction_date is also in the window.
    """
    params = {"d": data_date, "lookback": config.LOOKBACK_DAYS}
    with get_engine().begin() as conn:
        conn.execute(text("DELETE FROM daily_success_summary WHERE data_date = :d"), params)
        conn.execute(REBUILD_SUMMARY_SQL, params)


def later_data_dates(data_date: date) -> list[date]:
    """Return loaded data_dates within LOOKBACK_DAYS after data_date.

    Their summaries also read data_date's rows, so they must be rebuilt when data_date is rerun.
    """
    sql = text("""
        SELECT DISTINCT data_date FROM transactions
        WHERE data_date > :d AND data_date <= CAST(:d AS date) + :lookback
        ORDER BY data_date
    """)
    with get_engine().connect() as conn:
        rows = conn.execute(sql, {"d": data_date, "lookback": config.LOOKBACK_DAYS})
        return [row[0] for row in rows]


def export_summary(data_date: date) -> None:
    """Write this run's summary rows to output/summary."""
    out = config.OUTPUT_DIR / "summary"
    out.mkdir(parents=True, exist_ok=True)
    with get_engine().connect() as conn:
        pd.read_sql(
            text("SELECT * FROM daily_success_summary WHERE data_date = :d ORDER BY 2, 3"),
            conn, params={"d": data_date},
        ).to_csv(out / f"daily_success_summary_{data_date:%Y%m%d}.csv", index=False)
