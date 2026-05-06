"""
Test suite for the Retail Data Pipeline — Lab 3
=================================================
Covers:
  • Step 3  — TEST (Validation)
  • Exercise 2 — Bug Simulation (missing column guard)
  • Exercise 3 — Performance (10 000-row stress test)
"""

import os
from pathlib import Path

import pandas as pd
import pytest

# Ensure all relative paths resolve to the pipeline directory
BASE_DIR = Path(__file__).parent
ORDERS_CSV = BASE_DIR / "orders.csv"

# Import pipeline functions
from main import load_data, clean_data, transform_data, save_data, optimize_data, apply_discount


# ---------------------------------------------------------------
# Step 3 — Basic Validations
# ---------------------------------------------------------------

class TestBasicValidations:
    """Core smoke tests from the lab spec."""

    def test_orders_not_empty(self):
        """orders.csv must have at least 1 row."""
        df = pd.read_csv(ORDERS_CSV)
        assert df.shape[0] > 0, "orders.csv is empty"

    def test_no_nulls_in_price_after_clean(self):
        """After cleaning, price must not contain NaN."""
        df = load_data(str(ORDERS_CSV))
        df = clean_data(df)
        assert df["price"].isna().sum() == 0, "Null values remain in price"

    def test_no_duplicates_after_clean(self):
        """After cleaning, no duplicate rows should exist."""
        df = load_data(str(ORDERS_CSV))
        df = clean_data(df)
        assert df.duplicated().sum() == 0, "Duplicates remain after cleaning"

    def test_correct_totals(self):
        """Revenue totals should be mathematically correct."""
        df = load_data(str(ORDERS_CSV))
        df = clean_data(df)
        df = optimize_data(df)
        revenue, _ = transform_data(df)
        # Manually compute expected revenue
        # After dedup & clean: Laptop 800*1=800, Phone 500*2=1000, Shoes 100*1=100
        # T-Shirt has price=50 but quantity was NaN → filled to 1, total=50 (but price>0 passes)
        expected_electronics = 800 + 1000  # 1800
        expected_fashion = 100 + 50        # 150
        elec = revenue[revenue["category"] == "Electronics"]["total_revenue"].values[0]
        fash = revenue[revenue["category"] == "Fashion"]["total_revenue"].values[0]
        assert elec == expected_electronics, f"Electronics revenue {elec} != {expected_electronics}"
        assert fash == expected_fashion, f"Fashion revenue {fash} != {expected_fashion}"


# ---------------------------------------------------------------
# Step 3 — Transform & Save
# ---------------------------------------------------------------

class TestTransformAndSave:
    """Verify transform outputs and file persistence."""

    def test_transform_returns_two_dataframes(self):
        df = load_data(str(ORDERS_CSV))
        df = clean_data(df)
        result = transform_data(df)
        assert isinstance(result, tuple) and len(result) == 2

    def test_revenue_has_expected_columns(self):
        df = load_data(str(ORDERS_CSV))
        df = clean_data(df)
        revenue, _ = transform_data(df)
        assert "category" in revenue.columns
        assert "total_revenue" in revenue.columns

    def test_daily_sales_has_expected_columns(self):
        df = load_data(str(ORDERS_CSV))
        df = clean_data(df)
        _, daily = transform_data(df)
        assert "order_date" in daily.columns
        assert "sales_count" in daily.columns

    def test_save_creates_file(self, tmp_path):
        df = pd.DataFrame({"a": [1, 2], "b": [3, 4]})
        out = tmp_path / "test_out.csv"
        save_data(df, str(out))
        assert out.exists()


# ---------------------------------------------------------------
# Step 4 — Optimization Tests
# ---------------------------------------------------------------

class TestOptimize:
    """Verify optimization filters."""

    def test_zero_price_rows_removed(self):
        df = pd.DataFrame({
            "order_id": [1, 2],
            "price": [100, 0],
            "quantity": [1, 1],
            "order_date": ["2024-01-01", "2024-01-01"],
        })
        result = optimize_data(df)
        assert len(result) == 1
        assert (result["price"] > 0).all()

    def test_incremental_filter(self):
        df = pd.DataFrame({
            "order_id": [1, 2, 3],
            "price": [10, 20, 30],
            "quantity": [1, 1, 1],
            "order_date": ["2024-01-01", "2024-01-02", "2024-01-03"],
        })
        result = optimize_data(df, incremental_after="2024-01-01")
        assert len(result) == 2
        assert (result["order_date"] > "2024-01-01").all()


# ---------------------------------------------------------------
# Exercise 1 — Schema Change (discount)
# ---------------------------------------------------------------

class TestExercise1Discount:
    """Validate the discount column addition."""

    def test_discount_column_added(self):
        df = load_data(str(ORDERS_CSV))
        df = clean_data(df)
        df = apply_discount(df, discount_rate=0.10)
        assert "discount" in df.columns
        assert "discounted_total" in df.columns

    def test_discount_math(self):
        df = pd.DataFrame({"price": [100], "quantity": [2]})
        df = apply_discount(df, discount_rate=0.20)
        assert df["discount"].iloc[0] == 20  # 100 * 0.20
        assert df["discounted_total"].iloc[0] == 160  # (100-20) * 2


# ---------------------------------------------------------------
# Exercise 2 — Bug Simulation (missing column)
# ---------------------------------------------------------------

class TestExercise2BugSimulation:
    """Simulate removing the price column and verify the pipeline fails gracefully."""

    def test_missing_price_column_raises(self):
        df = pd.DataFrame({
            "order_id": [1],
            "customer_id": [101],
            "product": ["Widget"],
            "category": ["Misc"],
            "quantity": [1],
            "order_date": ["2024-01-01"],
        })
        with pytest.raises(KeyError):
            clean_data(df)  # tries to access df["price"]


# ---------------------------------------------------------------
# Exercise 3 — Performance (10 000 rows)
# ---------------------------------------------------------------

class TestExercise3Performance:
    """Stress-test with 10 000 rows."""

    @pytest.fixture
    def large_df(self):
        import numpy as np
        np.random.seed(42)
        n = 10_000
        return pd.DataFrame({
            "order_id": range(1, n + 1),
            "customer_id": np.random.randint(100, 999, n),
            "product": np.random.choice(["Laptop", "Phone", "Shoes", "T-Shirt"], n),
            "category": np.random.choice(["Electronics", "Fashion"], n),
            "price": np.random.choice([0, 50, 100, 500, 800], n).astype(float),
            "quantity": np.random.randint(1, 5, n).astype(float),
            "order_date": np.random.choice(
                pd.date_range("2024-01-01", periods=30).strftime("%Y-%m-%d").tolist(), n
            ),
        })

    def test_pipeline_handles_10k_rows(self, large_df):
        df = clean_data(large_df)
        df = optimize_data(df)
        revenue, daily = transform_data(df)
        assert len(revenue) > 0
        assert len(daily) > 0

    def test_optimize_filters_correctly(self, large_df):
        df = clean_data(large_df)
        df = optimize_data(df)
        assert (df["price"] > 0).all()
