"""
Turns the raw companyfacts CSVs into model-ready quarterly statements.

INPUTS (data/, or data/sample/ with --sample)
  HOOD_companyfacts_{IS,BS,CF}_10Q.csv

OUTPUTS (data/), $ in millions, one column per quarter, oldest first
  model_income_statement.csv, model_balance_sheet.csv, model_cash_flow.csv
  manifest.json   the periods, and every cell that is an estimate or a carried-forward
                  balance. The workbook marks those cells.

RUN
  python -m src.hood_data_transform
"""

from __future__ import annotations

import json
import logging
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from config import DATA_DIR, LAST_ACTUAL_YEAR, TICKER

DATA_DIR.mkdir(parents=True, exist_ok=True)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

# Raw input file names, looked up in data/ or data/sample/.
INPUT_NAMES: dict[str, str] = {
    "IS": f"{TICKER}_companyfacts_IS_10Q.csv",
    "BS": f"{TICKER}_companyfacts_BS_10Q.csv",
    "CF": f"{TICKER}_companyfacts_CF_10Q.csv",
}

OUTPUT_FILES: dict[str, Path] = {
    "IS": DATA_DIR / "model_income_statement.csv",
    "BS": DATA_DIR / "model_balance_sheet.csv",
    "CF": DATA_DIR / "model_cash_flow.csv",
}

# Raw line name -> name used in the model CSVs and the workbook.
LABEL_MAP: dict[str, str] = {
    # Income Statement
    "Transaction-based Revenue": "Transaction-based Revenue",
    "Net Interest Revenue": "Net Interest Revenue",
    "Other Revenue": "Other Revenue",
    "Total Revenue": "Total Revenue",
    "Operating Expenses": "Operating Expenses",
    "Stock-Based Compensation": "Stock-Based Compensation",
    "Tax Provision": "Tax Provision",
    "Net Income": "Net Income",
    "Diluted Shares": "Diluted Shares",
    # Balance Sheet
    "Cash & Equivalents": "Cash & Cash Equivalents",
    "Restricted Cash": "Restricted Cash",
    "Receivables": "Receivables",
    "Payables": "Payables",
    "Securities Loaned": "Securities Loaned",
    "Corporate Debt": "Corporate Debt",
    "Total Equity": "Stockholders' Equity",
    # Cash Flow
    "Depreciation & Amortization": "Depreciation & Amortization",
    "Cash From Operations (CFO)": "Cash from Operations",
    "Capex (Productive Assets)": "Capital Expenditures",
    "Free Cash Flow": "Free Cash Flow",
}

# Row order of each model CSV. Any other row goes at the end.
ROW_ORDER: dict[str, list[str]] = {
    "IS": [
        "Transaction-based Revenue",
        "Net Interest Revenue",
        "Other Revenue",
        "Total Revenue",
        "Operating Expenses",
        "Stock-Based Compensation",
        "Tax Provision",
        "Net Income",
        "Diluted Shares",
    ],
    "BS": [
        "Cash & Cash Equivalents",
        "Restricted Cash",
        "Receivables",
        "Payables",
        "Securities Loaned",
        "Corporate Debt",
        "Stockholders' Equity",
    ],
    "CF": [
        "Net Income",
        "Stock-Based Compensation",
        "Depreciation & Amortization",
        "Cash from Operations",
        "Capital Expenditures",
        "Free Cash Flow",
    ],
}

# A missing balance can be carried forward from the last quarter. A missing flow cannot.
FFILL_STATEMENTS: set[str] = {"BS"}


# ---------------------------------------------------------------------------
# Core transformation
# ---------------------------------------------------------------------------


def quarter_label(dt: pd.Timestamp) -> str:
    """Period end date to label: 2025-09-30 -> 'Q3 2025'."""
    q = (dt.month - 1) // 3 + 1
    return f"Q{q} {dt.year}"


def _validate(df: pd.DataFrame, stmt: str, filepath: str) -> None:
    """Warn about patterns that mean the extraction went wrong. Nothing is changed or stopped.

    - A flow that only rises through a year and more than doubles is probably year to date.
    - No Q4 in any year means the 10-K figures were not picked up.
    - A row of zeros means its XBRL tag was not found.
    """
    issues: list[str] = []

    # 1. Flows that look year to date. Balances are snapshots, so skip those.
    for row_label in df.index if stmt != "BS" else []:
        row = pd.to_numeric(df.loc[row_label], errors="coerce")
        row = row.dropna()
        if row.empty:
            continue
        by_year: dict[str, list[float]] = {}
        for col, val in row.items():
            parts = str(col).split()
            if len(parts) == 2:
                by_year.setdefault(parts[1], []).append(val)
        for yr, vals in by_year.items():
            # A nine-month figure is about 3x the first quarter. Real growth within a year
            # rarely reaches 2x.
            if (
                len(vals) >= 2
                and all(vals[i] <= vals[i + 1] for i in range(len(vals) - 1))
                and abs(vals[0]) > 0
                and abs(vals[-1]) / abs(vals[0]) > 2.0
            ):
                issues.append(
                    f"  [{stmt}] '{row_label}' values in {yr} are monotonically "
                    f"non-decreasing and last/first ratio exceeds 2× "
                    f"{[round(v, 1) for v in vals]} — likely YTD cumulative."
                )

    # 2. No Q4 in any year
    col_strs = list(df.columns)
    q4_present = any("Q4" in c for c in col_strs)
    if not q4_present and len(col_strs) >= 4:
        issues.append(
            f"  [{stmt}] No Q4 in any year. The extraction did not pick up the 10-K figures."
        )

    # 3. Rows of zeros
    for row_label in df.index:
        row = pd.to_numeric(df.loc[row_label], errors="coerce").fillna(0)
        if (row == 0).all():
            issues.append(
                f"  [{stmt}] '{row_label}' is zero across all periods — verify XBRL tag resolution."
            )

    if issues:
        logger.warning("  VALIDATION WARNINGS (%s):", filepath)
        for msg in issues:
            logger.warning("%s", msg)


SEGMENTS = ["Transaction-based Revenue", "Net Interest Revenue", "Other Revenue"]


def _estimate_q4_segments(df: pd.DataFrame, flags: list[dict[str, str]]) -> None:
    """Fill missing Q4 segment revenue from that year's Q1-Q3 mix, and flag it.

    Total revenue for Q4 comes from the 10-K, but the segment split comes from the
    10-Q note schedules, which have no Q4. Reported Q4 segments are always kept.
    Only a quarter with a total and no segments is estimated.
    """
    if not {"Total Revenue", *SEGMENTS} <= set(df.index):
        return
    for col in df.columns:
        total = df.loc["Total Revenue", col]
        if col.month != 12 or pd.isna(total) or df.loc[SEGMENTS, col].notna().any():
            continue
        interim = [c for c in df.columns if c.year == col.year and c.month != 12]
        known = df.loc[["Total Revenue", *SEGMENTS], interim].dropna(axis=1)
        if known.shape[1] < 2:
            continue
        mix = (known.loc[SEGMENTS] / known.loc["Total Revenue"]).mean(axis=1)
        for seg in SEGMENTS[:2]:
            df.loc[seg, col] = round(total * mix[seg], 1)
        df.loc["Other Revenue", col] = round(total - df.loc[SEGMENTS[:2], col].sum(), 1)
        for seg in SEGMENTS:
            flags.append({"line": seg, "period": quarter_label(col), "kind": "estimated"})
        logger.warning(
            "  [IS] %s segment revenue is an estimate from the Q1-Q3 mix", quarter_label(col)
        )


def _forward_fill(df: pd.DataFrame, flags: list[dict[str, str]]) -> pd.DataFrame:
    """Carry a missing balance forward from the last quarter, and flag every cell filled."""
    filled = df.ffill(axis=1)
    for line, col in zip(*((df.isna() & filled.notna()).to_numpy().nonzero())):
        flags.append(
            {
                "line": str(df.index[line]),
                "period": quarter_label(df.columns[col]),
                "kind": "forward_filled",
            }
        )
        logger.warning(
            "  [BS] %s %s is missing. Carried forward from the prior quarter.",
            df.index[line],
            quarter_label(df.columns[col]),
        )
    return filled


def load_and_transform(filepath: str, stmt: str) -> tuple[pd.DataFrame, list[dict[str, str]]]:
    """Turn one raw CSV into a model-ready statement.

    Renames the lines, sorts the quarters oldest first, scales dollars to millions with one
    decimal, drops quarters after the last actual year, and fills gaps where that is
    allowed: missing Q4 segments are estimated, missing balances are carried forward, flows
    are never filled.

    Returns (df, flags). Rows are line items and columns are labels like "Q3 2025". flags
    lists every filled cell as {"line", "period", "kind"}.
    """
    try:
        df = pd.read_csv(filepath, index_col=0)
    except FileNotFoundError:
        raise FileNotFoundError(
            f"Input file not found: {filepath}\n"
            "Run:  python -m src.hood_sec_extract_v3 --ticker HOOD --quarters 10"
        ) from None

    df.index = df.index.map(lambda x: LABEL_MAP.get(x, x))

    df.columns = pd.to_datetime(df.columns, errors="coerce")
    df = df.loc[:, df.columns.notna()]  # drop any unparseable column headers
    df = df.sort_index(axis=1)  # oldest quarter on left

    # Blanks and dashes become NaN.
    df = df.apply(pd.to_numeric, errors="coerce")

    # Dollars to millions.
    df = (df / 1_000_000).round(1)

    # The model values the company at the end of LAST_ACTUAL_YEAR and grows that year.
    # Later quarters would shift the base year without moving the FY labels.
    later = [c for c in df.columns if c.year > LAST_ACTUAL_YEAR]
    if later:
        logger.warning(
            "  [%s] Dropping %d quarter(s) after FY%d: the forecast starts there.",
            stmt,
            len(later),
            LAST_ACTUAL_YEAR,
        )
        df = df.drop(columns=later)

    # Fill gaps, and keep a record of every cell filled.
    flags: list[dict[str, str]] = []
    if stmt == "IS":
        _estimate_q4_segments(df, flags)
    if stmt in FFILL_STATEMENTS:
        df = _forward_fill(df, flags)

    desired = [r for r in ROW_ORDER[stmt] if r in df.index]
    extra = [r for r in df.index if r not in desired]
    df = df.loc[desired + extra]

    df.columns = [quarter_label(c) for c in df.columns]
    df.index.name = "Line Item ($M)"

    _validate(df, stmt, filepath)
    return df, flags


# ---------------------------------------------------------------------------
# Data quality gate
# ---------------------------------------------------------------------------


def _check_data_quality(df: pd.DataFrame, name: str) -> None:
    """Stop if more than 20% of a statement is zero or blank.

    The snapshot has a few blanks, where a number was not reported or not found. A failed
    extraction leaves far more than that.
    """
    if df.empty:
        raise ValueError(f"{name}: DataFrame is empty after transform")
    total = df.size
    bad = (df.isna() | (df == 0)).sum().sum()
    bad_pct = bad / total
    if bad_pct > 0.20:
        raise ValueError(
            f"{name}: {bad_pct:.0%} of values are zero/NaN (threshold 20%) — check extraction step"
        )
    logger.info("  [OK] %s: data quality %d%% filled", name, round(100 * (1 - bad_pct)))


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main(raw_dir: Path = DATA_DIR) -> None:
    """Read the three raw CSVs from raw_dir, write the model CSVs and manifest.json to data/.

    The manifest lists the periods of each statement and every filled cell. The builder and
    the validator check the CSVs against it.
    """
    logger.info("%s Data Transformation", TICKER)
    logger.info("=" * 44)

    input_files = {key: raw_dir / name for key, name in INPUT_NAMES.items()}
    missing = [str(f) for f in input_files.values() if not f.exists()]
    if missing:
        raise FileNotFoundError(
            "Missing input file(s):\n"
            + "\n".join(f"  - {f}" for f in missing)
            + "\n\nThese CSVs are produced by the SEC extraction step.\n"
            "Run:  python -m src.hood_sec_extract_v3 --ticker HOOD --quarters 10\n"
            "Or use the committed snapshot:  python main.py --sample"
        )

    dfs: dict[str, pd.DataFrame] = {}
    flags: dict[str, list[dict[str, str]]] = {}
    for key in ("IS", "BS", "CF"):
        dfs[key], flags[key] = load_and_transform(str(input_files[key]), key)

    df_is = dfs["IS"]
    df_bs = dfs["BS"]
    df_cf = dfs["CF"]

    _check_data_quality(df_is, "Income Statement")
    _check_data_quality(df_bs, "Balance Sheet")
    _check_data_quality(df_cf, "Cash Flow")

    for key, df in (("IS", df_is), ("BS", df_bs), ("CF", df_cf)):
        src = input_files[key]
        dst = OUTPUT_FILES[key]

        df.to_csv(dst)

        rows, cols = df.shape
        logger.info("  [%s]  %s", key, src)
        logger.info("         → %s  (%d rows × %d quarters)", dst, rows, cols)
        logger.info("")

    manifest = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "statements": {
            key: {
                "periods": list(df.columns),
                "count": len(df.columns),
                "first": df.columns[0] if len(df.columns) else None,
                "last": df.columns[-1] if len(df.columns) else None,
                "filled_cells": flags[key],
            }
            for key, df in (("IS", df_is), ("BS", df_bs), ("CF", df_cf))
        },
    }
    manifest_path = DATA_DIR / "manifest.json"
    with open(manifest_path, "w") as fh:
        json.dump(manifest, fh, indent=2)
    logger.info("  [manifest] written → %s", manifest_path)
    logger.info("")
    logger.info("Done. Pass model CSVs to build_excel_model.py to generate the workbook.")


if __name__ == "__main__":
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO").upper(),
        format="%(message)s",
    )
    main()
