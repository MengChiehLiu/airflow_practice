"""Unit tests for file checks and cleaning, using data."""

from datetime import date
from pathlib import Path

import pytest

from txn_pipeline import cleaning

SAMPLE = Path(__file__).parents[1] / "data"


def clean(day: int):
    """Clean the sample file of 2026-06-<day>; return (valid, rejected) indexed by id."""
    valid, rejected = cleaning.clean(SAMPLE / f"transactions_202606{day:02d}.csv", date(2026, 6, day))
    return valid.set_index("transaction_id"), rejected.set_index("transaction_id")


@pytest.mark.parametrize("name, message", [
    ("transactions_20260604.csv", "no data rows"),
    ("transactions_20260605.csv", "too small"),
    ("transactions_20000101.csv", "not found"),
])
def test_validate_file_fails(name, message):
    """Header-only, tiny and missing files fail the run."""
    with pytest.raises(cleaning.DataFileError, match=message):
        cleaning.validate_file(SAMPLE / name)


def test_clean_0601():
    """Missing customer and negative amount are rejected; duplicate is dropped; FAILED is kept."""
    valid, rejected = clean(1)
    assert sorted(valid.index) == ["TXN0001", "TXN0002", "TXN0003", "TXN0006"]
    assert list(rejected.index) == ["TXN0004", "TXN0005"]
    assert "currency" not in rejected
    assert set(valid["currency"]) == {"TWD"}


def test_clean_0602():
    """PENDING is kept; a late row keeps its own transaction date; empty amount is rejected."""
    valid, rejected = clean(2)
    assert valid.loc["TXN0010", "status"] == "PENDING"
    assert valid.loc["TXN0009", "transaction_date"] == date(2026, 6, 1)
    assert list(rejected.index) == ["TXN0008"]


def test_clean_0603():
    """Invalid date is rejected; zero amount is valid; USD is kept as its own currency."""
    valid, rejected = clean(3)
    assert list(rejected.index) == ["TXN0014"]
    assert valid.loc["TXN0015", "amount"] == 0
    assert valid.loc["TXN0016", "currency"] == "USD"
