# Retail Data Pipeline — Lab 3

## AI Workflow: Spec → Scaffold → Test → Optimize → Deploy

### Overview
An e-commerce retail data pipeline that analyzes **daily sales**, **revenue per category**, and **order trends** from raw CSV order data.

### Project Structure
```
pipeline/
├── main.py              # Core ETL pipeline (load → clean → optimize → transform → save)
├── test_pipeline.py     # Full test suite (pytest)
├── orders.csv           # Input dataset
├── requirements.txt     # Dependencies
├── README.md            # This file
├── logs/                # Pipeline execution logs
└── output/              # Generated reports (revenue.csv, daily_sales.csv)
```

### Quick Start
```bash
# Install dependencies
pip install -r requirements.txt

# Run the pipeline
python main.py

# Run tests
pytest -v
```

### Pipeline Steps
| Step | Description |
|------|-------------|
| **SPEC** | Business requirements → read, clean, aggregate, report |
| **SCAFFOLD** | Modular functions: `load_data`, `clean_data`, `transform_data`, `save_data` |
| **TEST** | Pytest validations: no nulls, no duplicates, correct totals |
| **OPTIMIZE** | Performance filtering, incremental processing, error handling, logging |
| **DEPLOY** | GitHub Actions CI/CD + structured project layout |

### Exercises
1. **Schema Change** — `apply_discount()` adds `discount` and `discounted_total` columns
2. **Bug Simulation** — Tests verify graceful failure when `price` column is missing
3. **Performance** — 10,000-row stress test with random data

### Expected Output
- `output/revenue.csv` — Total revenue per product category
- `output/daily_sales.csv` — Order count per day
