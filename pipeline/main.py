"""
Retail Data Pipeline — AI Workflow Lab 3
=========================================
Spec → Scaffold → Test → Optimize → Deploy

An e-commerce company wants to analyze:
  • Daily sales
  • Revenue per category
  • Order trends

Pipeline steps:
  1. Load order data from CSV
  2. Clean duplicates and missing values
  3. Transform — calculate total revenue per category & daily sales count
  4. Save reports to CSV
"""

import logging
import os
import sys
from pathlib import Path

import pandas as pd

# ---------------------------------------------------------------------------
# Logging Configuration
# ---------------------------------------------------------------------------
LOG_DIR = Path(__file__).parent / "logs"
LOG_DIR.mkdir(exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(LOG_DIR / "pipeline.log", mode="a"),
    ],
)
logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Step 2 — SCAFFOLD: Core ETL Functions
# ---------------------------------------------------------------------------

def load_data(file_path: str) -> pd.DataFrame:
    """Load order data from a CSV file.

    Parameters
    ----------
    file_path : str
        Path to the input CSV file.

    Returns
    -------
    pd.DataFrame
        Raw order data.

    Raises
    ------
    FileNotFoundError
        If the specified CSV file does not exist.
    """
    try:
        logger.info(f"Loading data from {file_path}")
        df = pd.read_csv(file_path)
        logger.info(f"Loaded {len(df)} rows, {len(df.columns)} columns")
        return df
    except FileNotFoundError:
        logger.error(f"File not found: {file_path}")
        raise
    except Exception as e:
        logger.error(f"Error loading data: {e}")
        raise


def clean_data(df: pd.DataFrame) -> pd.DataFrame:
    """Clean the dataset by removing duplicates and filling missing values.

    - Drops duplicate rows.
    - Fills missing ``quantity`` with 1.
    - Fills missing ``price`` with 0.

    Parameters
    ----------
    df : pd.DataFrame
        Raw order data.

    Returns
    -------
    pd.DataFrame
        Cleaned order data.
    """
    initial_rows = len(df)
    logger.info("Cleaning data …")

    # Remove duplicates
    df = df.drop_duplicates()
    duplicates_removed = initial_rows - len(df)
    logger.info(f"  Removed {duplicates_removed} duplicate row(s)")

    # Fill missing values
    nulls_qty = df["quantity"].isna().sum()
    nulls_price = df["price"].isna().sum()
    df["quantity"] = df["quantity"].fillna(1)
    df["price"] = df["price"].fillna(0)
    logger.info(f"  Filled {nulls_qty} null quantity, {nulls_price} null price")

    logger.info(f"Clean data: {len(df)} rows remaining")
    return df


def transform_data(df: pd.DataFrame):
    """Generate business metrics: revenue per category and daily sales count.

    Adds a ``total`` column (price × quantity), then computes two aggregations.

    Parameters
    ----------
    df : pd.DataFrame
        Cleaned order data.

    Returns
    -------
    tuple[pd.DataFrame, pd.DataFrame]
        (revenue_by_category, daily_sales)
    """
    logger.info("Transforming data …")
    if "discounted_total" in df.columns:
        df["total"] = df["discounted_total"]
        logger.info("  Using discounted_total for revenue calculation")
    else:
        df["total"] = df["price"] * df["quantity"]

    revenue = df.groupby("category")["total"].sum().reset_index()
    revenue.columns = ["category", "total_revenue"]
    logger.info(f"  Revenue per category:\n{revenue.to_string(index=False)}")

    daily_sales = df.groupby("order_date")["order_id"].count().reset_index()
    daily_sales.columns = ["order_date", "sales_count"]
    logger.info(f"  Daily sales:\n{daily_sales.to_string(index=False)}")

    return revenue, daily_sales


def save_data(df: pd.DataFrame, path: str) -> None:
    """Persist a DataFrame to CSV.

    Parameters
    ----------
    df : pd.DataFrame
        Data to save.
    path : str
        Destination file path.
    """
    try:
        df.to_csv(path, index=False)
        logger.info(f"Saved report → {path}")
    except Exception as e:
        logger.error(f"Error saving data to {path}: {e}")
        raise


# ---------------------------------------------------------------------------
# Step 4 — OPTIMIZE: Performance & Incremental Processing
# ---------------------------------------------------------------------------

def optimize_data(df: pd.DataFrame, incremental_after: str = None) -> pd.DataFrame:
    """Apply performance optimizations.

    1. Filter out rows where price ≤ 0 (invalid / free items).
    2. Optionally apply incremental date filter.

    Parameters
    ----------
    df : pd.DataFrame
        Cleaned data.
    incremental_after : str, optional
        ISO date string. Only orders *after* this date are processed.

    Returns
    -------
    pd.DataFrame
        Optimized data.
    """
    before = len(df)

    # Performance: remove zero-price rows
    df = df[df["price"] > 0]
    logger.info(f"  Optimization: removed {before - len(df)} rows with price ≤ 0")

    # Incremental processing
    if incremental_after:
        df = df[df["order_date"] > incremental_after]
        logger.info(f"  Incremental filter: keeping orders after {incremental_after}")

    logger.info(f"  Optimized data: {len(df)} rows")
    return df


# ---------------------------------------------------------------------------
# Pipeline Runner
# ---------------------------------------------------------------------------

def run_pipeline(
    input_path: str = "orders.csv",
    output_dir: str = "output",
    incremental_after: str = None,
) -> dict:
    """Execute the full ETL pipeline.

    Parameters
    ----------
    input_path : str
        Path to the source CSV.
    output_dir : str
        Directory for output reports.
    incremental_after : str, optional
        If set, only process orders after this date.

    Returns
    -------
    dict
        Summary statistics of the pipeline run.
    """
    logger.info("=" * 60)
    logger.info("Pipeline started")
    logger.info("=" * 60)

    # Resolve paths relative to this script
    base = Path(__file__).parent
    input_path = base / input_path
    output_path = base / output_dir
    output_path.mkdir(exist_ok=True)

    # 1. Load
    df = load_data(str(input_path))

    # 2. Clean
    df = clean_data(df)

    # 3. Optimize
    df = optimize_data(df, incremental_after=incremental_after)

    # 3.5 Schema Change (Exercise 1)
    df = apply_discount(df, discount_rate=0.10)

    # 4. Transform
    revenue, daily_sales = transform_data(df)

    # 5. Save
    save_data(revenue, str(output_path / "revenue.csv"))
    save_data(daily_sales, str(output_path / "daily_sales.csv"))

    summary = {
        "rows_processed": len(df),
        "categories": len(revenue),
        "days": len(daily_sales),
        "revenue_file": str(output_path / "revenue.csv"),
        "daily_sales_file": str(output_path / "daily_sales.csv"),
    }

    logger.info("-" * 60)
    logger.info("Pipeline completed successfully ✅")
    logger.info(f"Summary: {summary}")
    logger.info("=" * 60)
    return summary


# ---------------------------------------------------------------------------
# Exercise 1 — Schema Change: add discount column
# ---------------------------------------------------------------------------

def apply_discount(df: pd.DataFrame, discount_rate: float = 0.10) -> pd.DataFrame:
    """Add a ``discount`` column and adjust the total.

    Parameters
    ----------
    df : pd.DataFrame
        Order data with ``price`` column.
    discount_rate : float
        Fractional discount (default 10 %).

    Returns
    -------
    pd.DataFrame
        Data with ``discount`` and ``discounted_total`` columns.
    """
    df["discount"] = df["price"] * discount_rate
    df["discounted_total"] = (df["price"] - df["discount"]) * df["quantity"]
    logger.info(f"  Applied {discount_rate*100:.0f}% discount")
    return df


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    run_pipeline()
