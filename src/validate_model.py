"""
Checks a built workbook in four layers.

  FILES      the CSVs, the manifest and the workbook exist and agree on periods
  DATA       the actuals obey the accounting identities
  STRUCTURE  every forecast, valuation and table cell holds a formula, labels sit where the
             layout says, each driver links to its own input, and inputs are within bounds
  VALUES     the workbook is recalculated with LibreOffice and every number is compared:
             actuals with the model CSVs, and the forecast, both DCFs, the exit values and
             every table cell with the same model worked out in Python by src/rebuild.py
             from the workbook's own yellow cells

Editing a yellow cell moves both sides, so an edited workbook still passes. Editing
anything else does not.

Without LibreOffice the VALUES layer is skipped with a warning. Set REQUIRE_RECALC=1 to
turn that into a failure, as CI does.

USAGE
  python -m src.validate_model                    # base workbook
  python -m src.validate_model --scenario bull    # bull workbook
  python -m src.validate_model --file path.xlsx   # any workbook this project built

--file also works with an empty data/ folder. It then skips the checks that need the CSVs
and says so.

Exit code 0 if every check passed, 1 otherwise.
"""

from __future__ import annotations

import argparse
import json
import logging
import math
import os
import re
import sys
import tempfile
from pathlib import Path
from typing import Callable, Mapping, Optional

import pandas as pd
import yaml
from openpyxl import load_workbook

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), os.pardir))
from config import (
    BS_ROW,
    CF_ROW,
    DATA_DIR,
    EXPECTED_SHEETS,
    FCST_YEARS,
    IS_ROW,
    REPO_ROOT,
    SENS_ROW,
    TICKER,
    VAL_ROW,
)
from src import rebuild
from src.build_excel_model import (
    ASSUMPTION_BOUNDS,
    ASSUMPTIONS_SPEC,
    BASE_QUARTERS,
    CHECKS_TITLE,
    OPENING,
    SCENARIOS,
    STEP_BOUNDS,
    assumption_rows,
    workbook_path,
)
from src.recalc import RecalcError, recalc_required, recalculate

logger = logging.getLogger(__name__)

CSVS = {
    "IS": (DATA_DIR / "model_income_statement.csv", "Income Statement"),
    "BS": (DATA_DIR / "model_balance_sheet.csv", "Balance Sheet"),
    "CF": (DATA_DIR / "model_cash_flow.csv", "Cash Flow"),
}
TOLERANCE = 1.0  # $M, for statement ties
PRICE_TOLERANCE = 0.005  # $ per share
CELL_TOLERANCE = 1e-4  # for a cell against the same cell worked out in Python

# Labels that must sit on the row the layout gives them.
EXPECTED_LABELS = {
    "Income Statement": (
        IS_ROW,
        {
            "Total Revenue": "Total Revenue",
            "Total Costs": "Total Operating Expenses",
            "Operating Income": "Operating Income",
            "Tax Provision": "Tax Expense",
            "Net Income": "Net Income",
        },
    ),
    "Balance Sheet": (
        BS_ROW,
        {
            "Cash": "Cash & Cash Equivalents",
            "Net Other Assets": "Net Other Assets",
            "Securities Loaned": "Securities Loaned (customer collateral)",
            "Corporate Debt": "Corporate Debt",
            "Equity": "Stockholders' Equity",
        },
    ),
    "Cash Flow": (
        CF_ROW,
        {
            "CFO": "Cash from Operations",
            "FCF": "Free Cash Flow",
            "Bridge Check": "Balance Sheet Cash - Ending Cash",
        },
    ),
    "Valuation": (
        VAL_ROW,
        {
            "EV": "Enterprise Value",
            "Price": "DCF Value per Share ($)",
            "TV EBITDA": f"Implied EV / EBITDA at 12/31/{FCST_YEARS[-1][2:6]}",
            "Exit Price": "Exit Multiple Value per Share ($)",
            "Exit Growth": f"Implied Perpetual Growth after {FCST_YEARS[-1][2:6]}",
            "Sum DCF": "DCF, SBC added back (headline)",
        },
    ),
}

# The yellow axis steps of the tables.
STEP_CELLS = {
    "wacc_step": ("Valuation", f"B{VAL_ROW['grid_hdr'] - 1}"),
    "growth_step": ("Valuation", f"C{VAL_ROW['grid_hdr'] - 1}"),
    "txn_step": ("Sensitivity Analysis", "B3"),
    "opex_step": ("Sensitivity Analysis", "C3"),
    "ni_step": ("Sensitivity Analysis", "D3"),
}
WACC_CHECK = "WACC is above terminal growth"

# Rows that hold text, a separator or nothing in the forecast columns.
NOT_A_FORECAST_ROW = {
    "title",
    "unit_note",
    "col_headers",
    "margin_header",
    "check_header",
    "bridge_header",
    "credit_header",
    "note",
    "LTM Revenue",
}

# (sheet, row label, input key) for each forecast row that one input drives. {y} is the year.
DRIVERS = [
    ("Income Statement", "Transaction-based Revenue", "txn_growth_y{y}"),
    ("Income Statement", "Net Interest Revenue", "ni_growth_y{y}"),
    ("Income Statement", "Other Revenue", "other_growth_y{y}"),
    ("Income Statement", "Operating Expenses (ex. SBC)", "opex_pct_y{y}"),
    ("Income Statement", "Stock-Based Compensation", "sbc_pct_y{y}"),
    ("Income Statement", "Other Income", "other_income"),
    ("Income Statement", "Tax Expense", "tax_rate_y{y}"),
    ("Income Statement", "Diluted Shares (millions)", "shares_diluted"),
    ("Balance Sheet", "Cash & Cash Equivalents", "min_cash"),
    ("Balance Sheet", "Receivables from Brokers", "recv_pct"),
    ("Balance Sheet", "Accounts Payable & Accrued", "pay_pct"),
    ("Balance Sheet", "Corporate Debt", "min_cash"),
    ("Cash Flow", "Depreciation & Amortization", "da_pct"),
    ("Cash Flow", "Capital Expenditures", "capex_pct"),
]

# Row label in the workbook -> row name in the model CSV, for the rows that are typed in.
REPORTED_ROWS = {
    "Income Statement": {
        "Transaction-based Revenue": "Transaction-based Revenue",
        "Net Interest Revenue": "Net Interest Revenue",
        "Other Revenue": "Other Revenue",
        "Total Revenue": "Total Revenue",
        "Total Operating Expenses": "Operating Expenses",
        "Stock-Based Compensation": "Stock-Based Compensation",
        "Tax Expense": "Tax Provision",
        "Net Income": "Net Income",
        "Diluted Shares (millions)": "Diluted Shares",
    },
    "Balance Sheet": {
        "Cash & Cash Equivalents": "Cash & Cash Equivalents",
        "Restricted Cash": "Restricted Cash",
        "Receivables from Brokers": "Receivables",
        "Accounts Payable & Accrued": "Payables",
        "Securities Loaned (customer collateral)": "Securities Loaned",
        "Corporate Debt": "Corporate Debt",
        "Stockholders' Equity": "Stockholders' Equity",
    },
    "Cash Flow": {
        "Net Income": "Net Income",
        "Stock-Based Compensation": "Stock-Based Compensation",
        "Depreciation & Amortization": "Depreciation & Amortization",
        "Cash from Operations": "Cash from Operations",
        "Capital Expenditures": "Capital Expenditures",
        "Free Cash Flow": "Free Cash Flow",
    },
}

PASS = "\033[32mPASS\033[0m"
FAIL = "\033[31mFAIL\033[0m"

# (passed, name, detail) for each check of the current run
results: list[tuple[bool, str, str]] = []


def check(passed: bool, name: str, detail: str = "") -> bool:
    """Record and print one result. detail is shown only for a failure."""
    passed = bool(passed)
    detail = "" if passed else detail
    print(f"  [{PASS if passed else FAIL}] {name}" + (f"\n         {detail}" if detail else ""))
    results.append((passed, name, detail))
    return passed


# ---------------------------------------------------------------------------
# Lookups by label
# ---------------------------------------------------------------------------


def row_of(ws, label: str) -> int:
    """Row whose column A holds this label, ignoring indentation."""
    for (cell,) in ws.iter_rows(min_col=1, max_col=1):
        if isinstance(cell.value, str) and cell.value.strip() == label:
            return cell.row
    raise KeyError(f"no row labeled '{label}' on {ws.title}")


def col_of(ws, period: str, header_row: int = 3) -> int:
    """Column whose header is this period."""
    for cell in ws[header_row]:
        if cell.value == period:
            return cell.column
    raise KeyError(f"no column '{period}' on {ws.title}")


def number(ws, row: int, col: int) -> float:
    """A calculated number, or a ValueError naming the cell."""
    cell = ws.cell(row=row, column=col)
    if not is_number(cell.value):
        raise ValueError(f"{ws.title}!{cell.coordinate} is {cell.value!r}, not a number")
    return float(cell.value)


def value(ws, label: str, period: str) -> float:
    """A calculated number found by row label and period."""
    return number(ws, row_of(ws, label), col_of(ws, period))


def is_number(v: object) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def is_formula(cell) -> bool:
    return isinstance(cell.value, str) and cell.value.startswith("=")


# ---------------------------------------------------------------------------
# FILES
# ---------------------------------------------------------------------------


def check_files(path: Path, need_csvs: bool) -> dict[str, pd.DataFrame]:
    """Files exist and the manifest matches them. Returns the CSVs it could load."""
    logger.info("\n── Files ──")
    if not need_csvs and not any(csv.exists() for csv, _ in CSVS.values()):
        logger.warning(
            "  SKIPPED: %s has no model CSVs, so the actuals are not compared with their source. "
            "Run python main.py --sample first to include that.",
            DATA_DIR,
        )
        check(path.exists(), f"Workbook present: {path.name}")
        return {}
    frames = {}
    for key, (csv, _) in CSVS.items():
        if check(csv.exists(), f"CSV present: {csv.name}"):
            frames[key] = pd.read_csv(csv, index_col=0)
    check(path.exists(), f"Workbook present: {path.name}")

    manifest_path = DATA_DIR / "manifest.json"
    if check(manifest_path.exists(), "Manifest present", "Run make transform"):
        statements = json.loads(manifest_path.read_text()).get("statements", {})
        for key, df in frames.items():
            check(
                list(df.columns) == statements.get(key, {}).get("periods"),
                f"Manifest periods match the {CSVS[key][1]} CSV",
                "Re-run make transform",
            )
    for key in ("BS", "CF"):
        if key in frames and "IS" in frames:
            extra = [p for p in frames[key].columns if p not in frames["IS"].columns]
            check(
                not extra,
                f"{CSVS[key][1]} periods are a subset of the Income Statement's",
                f"Extra: {extra}",
            )
    return frames


# ---------------------------------------------------------------------------
# DATA
# ---------------------------------------------------------------------------


def check_data(frames: dict[str, pd.DataFrame]) -> None:
    """The actuals are complete where they must be and obey the accounting identities."""
    logger.info("\n── Data ──")
    if len(frames) < 3:
        check(False, "CSV data readable", "One or more CSVs are missing")
        return
    inc, bal, cash = frames["IS"], frames["BS"], frames["CF"]

    def gaps(series: pd.Series) -> dict:
        off = series[series.abs() > TOLERANCE]
        return off.to_dict()

    shared = [p for p in inc.columns if p in bal.columns and p in cash.columns]
    check(len(shared) >= 6, "The three statements share at least 6 quarters", f"Shared: {shared}")
    check(inc.loc["Total Revenue"].notna().all(), "Total Revenue has no blanks")
    check(inc.loc["Net Income"].notna().all(), "Net Income has no blanks")

    segments = ["Transaction-based Revenue", "Net Interest Revenue", "Other Revenue"]
    off = gaps((inc.loc[segments].sum(skipna=False) - inc.loc["Total Revenue"]).dropna())
    check(not off, "Revenue segments add up to Total Revenue (±$1M)", f"Off by: {off}")

    off = gaps(
        (
            cash.loc["Cash from Operations"]
            - cash.loc["Capital Expenditures"]
            - cash.loc["Free Cash Flow"]
        ).dropna()
    )
    check(not off, "FCF = CFO - Capex in every quarter (±$1M)", f"Off by: {off}")

    off = gaps((inc.loc["Net Income", shared] - cash.loc["Net Income", shared]).dropna())
    check(
        not off, "Net Income ties between Income Statement and Cash Flow (±$1M)", f"Off by: {off}"
    )
    equity = bal.loc["Stockholders' Equity"].dropna()
    check(
        (equity > 0).all(), "Stockholders' Equity is positive", f"{equity[equity <= 0].to_dict()}"
    )


# ---------------------------------------------------------------------------
# STRUCTURE
# ---------------------------------------------------------------------------


def _valuation_formula_cells() -> list[str]:
    """Every cell of the Valuation sheet that must be a formula."""
    R = VAL_ROW
    blocks = [
        ("FCF", "PV FCF ex SBC", "BCDE"),
        ("Sum PV", "TV Revenue", "BC"),
        ("Exit Metric", "Exit Growth", "BC"),
        ("Sum DCF", "Sum Revenue", "BCD"),
    ]
    cells = [
        f"{c}{r}" for top, end, cols in blocks for r in range(R[top], R[end] + 1) for c in cols
    ]
    return cells + _table_cells(R["grid_hdr"])


def _table_cells(axis_row: int) -> list[str]:
    """Axes and body of a 5x5 table."""
    body = [f"{c}{r}" for r in range(axis_row + 1, axis_row + 6) for c in "ABCDEF"]
    return [f"{c}{axis_row}" for c in "BCDEF"] + body


def check_structure(wb, flagged: list[tuple[str, str, str]]) -> None:
    """Formulas, labels, links and input bounds. Reads formulas, not values."""
    logger.info("\n── Structure ──")
    missing = [s for s in EXPECTED_SHEETS if s not in wb.sheetnames]
    if not check(not missing, "All 7 sheets present", f"Missing: {missing}"):
        return

    for sheet, (layout, labels) in EXPECTED_LABELS.items():
        ws = wb[sheet]
        wrong = {
            layout[k]: ws.cell(row=layout[k], column=1).value
            for k, label in labels.items()
            if str(ws.cell(row=layout[k], column=1).value or "").strip() != label
        }
        check(not wrong, f"{sheet} row labels are where the layout says", f"Found instead: {wrong}")

    for sheet, layout in (
        ("Income Statement", IS_ROW),
        ("Balance Sheet", BS_ROW),
        ("Cash Flow", CF_ROW),
    ):
        ws = wb[sheet]
        rows = [
            r for k, r in layout.items() if k not in NOT_A_FORECAST_ROW and not k.startswith("sep")
        ]
        bad = [
            c.coordinate
            for year in FCST_YEARS
            for r in rows
            if not is_formula(c := ws.cell(row=r, column=col_of(ws, year)))
        ]
        check(
            not bad,
            f"{sheet}: every forecast cell is a formula",
            f"{len(bad)} blank or typed-in: {bad[:6]}",
        )

    ws = wb["Valuation"]
    bad = [a for a in _valuation_formula_cells() if not is_formula(ws[a])]
    check(
        not bad,
        "Valuation: the whole DCF, exit and grid block is formulas",
        f"{len(bad)} blank or typed-in: {bad[:6]}",
    )
    ws = wb["Sensitivity Analysis"]
    revenue = [f"G{SENS_ROW[t] + i}" for t in ("FCF", "Net Income") for i in range(1, 6)]
    tables = [a for row in SENS_ROW.values() for a in _table_cells(row)]
    bad = [a for a in tables + revenue if not is_formula(ws[a])]
    check(
        not bad,
        "Sensitivity Analysis: all axes and table cells are formulas",
        f"{len(bad)} blank or typed-in: {bad[:6]}",
    )

    rows_by_key = assumption_rows()
    mislinked = []
    for sheet, label, key in DRIVERS:
        ws = wb[sheet]
        for y, year in enumerate(FCST_YEARS, start=1):
            formula = str(ws.cell(row_of(ws, label), col_of(ws, year)).value)
            want = rows_by_key[key.format(y=y)]
            if {int(r) for r in re.findall(r"Assumptions!\$B\$(\d+)", formula)} != {want}:
                mislinked.append(f"{label} {year} should use Assumptions!B{want}: {formula}")
    check(not mislinked, "Each forecast driver links to its own input", "; ".join(mislinked[:3]))

    ws = wb["Assumptions"]
    label_by_key = {item[3]: item[0] for item in ASSUMPTIONS_SPEC if item is not None and item[3]}
    problems = []
    for key, row in rows_by_key.items():
        v, (low, high) = ws.cell(row=row, column=2).value, ASSUMPTION_BOUNDS[key]
        if ws.cell(row=row, column=1).value != label_by_key[key]:
            problems.append(f"A{row} should be '{label_by_key[key].strip()}'")
        elif not is_number(v) or not low <= v <= high:
            problems.append(f"{key}={v} (allowed {low} to {high})")
        elif key == "mid_year" and v not in (0, 1):
            problems.append(f"mid_year={v} (must be 0 or 1)")
    for sheet, ref in STEP_CELLS.values():
        v = wb[sheet][ref].value
        if not is_number(v) or not STEP_BOUNDS[0] <= v <= STEP_BOUNDS[1]:
            problems.append(f"{sheet}!{ref}={v} (allowed {STEP_BOUNDS[0]} to {STEP_BOUNDS[1]})")
    check(not problems, "Every input is a number within bounds", "; ".join(problems[:4]))

    wacc, growth = (
        ws.cell(row=rows_by_key[k], column=2).value for k in ("wacc", "terminal_growth")
    )
    if is_number(wacc) and is_number(growth):
        check(
            round(wacc - growth, 6) > 0,
            WACC_CHECK,
            f"WACC is {wacc:.1%} and growth is {growth:.1%}. The DCF has no answer and shows n/a.",
        )

    unmarked = []
    for sheet, line, period in flagged:
        ws = wb[sheet]
        if ws.cell(row_of(ws, line), col_of(ws, period)).comment is None:
            unmarked.append(f"{line} {period}")
    check(
        not unmarked,
        "Estimated and carried-forward cells are marked in the workbook",
        f"Not marked: {unmarked}",
    )


# ---------------------------------------------------------------------------
# VALUES
# ---------------------------------------------------------------------------


def check_values(wb, frames: dict[str, pd.DataFrame]) -> None:
    """Checks on calculated numbers. wb is a recalculated workbook read with data_only.

    frames holds the model CSVs, or nothing if there are none to compare with.
    """
    logger.info("\n── Recalculated values ──")
    errors = [
        f"{ws.title}!{c.coordinate}={c.value}"
        for ws in wb.worksheets
        for row in ws.iter_rows()
        for c in row
        if c.data_type == "e" or (isinstance(c.value, str) and c.value.startswith(("#", "Err:")))
    ]
    check(not errors, "No error cells", f"{len(errors)} found: {errors[:5]}")

    tests: list[tuple[str, Callable[..., list[str]]]] = []
    if len(frames) == len(CSVS):
        tests.append(
            ("Every actual matches the model CSVs", lambda book: _actuals(book, frames)),
        )
    for name, test in (
        *tests,
        ("Every forecast cell matches an independent rebuild", _forecast),
        ("Every Valuation number matches an independent rebuild", _valuation),
        ("Every sensitivity cell matches a full rerun of the model", _sensitivity),
        ("FY actuals and headline results are linked correctly", _links),
        ("Balance sheet balances in every forecast year (±$1M)", _balance_sheet),
        ("Balance Sheet cash = Cash Flow ending cash (±$1M)", _cash_tie),
        ("Equity grows by net income + SBC (±$1M)", _equity_roll),
        ("Headline DCF = center of the WACC x growth grid", _grid_center),
        (
            "Sensitivity centers = FCF, net income and revenue on the statements",
            _sensitivity_centers,
        ),
        ("Historical quarters add up to the reported full years (±$1M)", _annual_ties),
        ("Every check on the Assumptions sheet passes", _sheet_checks),
    ):
        try:
            problems = test(wb)
        except (KeyError, ValueError, ZeroDivisionError) as exc:
            problems = [str(exc)]
        check(not problems, name, "; ".join(problems[:4]))


def _model_inputs(wb) -> tuple[dict[str, float], list[pd.DataFrame]]:
    """What the rebuild starts from: the yellow cells, and the typed-in actuals as frames."""
    a = {k: number(wb["Assumptions"], r, 2) for k, r in assumption_rows().items()}
    frames = []
    for sheet, rows in REPORTED_ROWS.items():
        ws = wb[sheet]
        quarters = [c for c in ws[3] if str(c.value).startswith("Q")]
        table = {
            q.value: [ws.cell(row_of(ws, label), q.column).value for label in rows]
            for q in quarters
        }
        df = pd.DataFrame(table, index=list(rows.values()))
        frames.append(df.apply(pd.to_numeric, errors="coerce"))
    return a, frames


def _steps(wb, *names: str) -> dict[str, float]:
    out = {}
    for name in names:
        sheet, ref = STEP_CELLS[name]
        out[name] = number(wb[sheet], wb[sheet][ref].row, wb[sheet][ref].column)
    return out


def _differs(found: object, expected: Optional[float]) -> bool:
    """Compare a calculated cell with its rebuilt value. None stands for n/a."""
    if expected is None:
        return found != "n/a"
    if not isinstance(found, (int, float)) or isinstance(found, bool):
        return True
    return not math.isclose(found, expected, rel_tol=1e-9, abs_tol=CELL_TOLERANCE)


def _compare_statements(wb, expected: rebuild.StatementCells, forecast: bool) -> list[str]:
    """Every cell under the forecast headers, or under the quarters, against the rebuild.

    Goes through the workbook's cells, so a number where there should be none is found too.
    A NaN in expected means the source has a gap there and nothing can be compared.
    """
    out, seen = [], set()
    for sheet in REPORTED_ROWS:
        ws = wb[sheet]
        labels = {r: str(ws.cell(r, 1).value or "").strip() for r in range(4, ws.max_row + 1)}
        for header in ws[3]:
            period = str(header.value)
            if header.column == 1 or (period in FCST_YEARS) != forecast:
                continue
            for row, label in labels.items():
                found, key = ws.cell(row, header.column).value, (sheet, label, period)
                if key in expected:
                    seen.add(key)
                    want = expected[key]
                    if not math.isnan(want) and _differs(found, want):
                        out.append(f"{sheet} {label} {period} is {found}, should be {want:,.4f}")
                elif is_number(found):
                    out.append(f"{sheet} row {row} {period} is {found}, should be blank")
    return out + [f"{' '.join(key)} is missing" for key in expected.keys() - seen]


def _compare_sheet(ws, expected: rebuild.SheetCells) -> list[str]:
    """Every number on a sheet against the rebuild, by address."""
    out = [
        f"{ws.title}!{ref} is {ws[ref].value}, should be {'n/a' if v is None else f'{v:,.4f}'}"
        for (_, ref), v in expected.items()
        if _differs(ws[ref].value, v)
    ]
    return out + [
        f"{ws.title}!{c.coordinate} is {c.value}, should be blank"
        for row in ws.iter_rows()
        for c in row
        if is_number(c.value) and (ws.title, c.coordinate) not in expected
    ]


def _actuals(wb, frames: dict[str, pd.DataFrame]) -> list[str]:
    expected = rebuild.actual_cells(frames["IS"], frames["BS"], frames["CF"])
    return _compare_statements(wb, expected, forecast=False)


def _forecast(wb) -> list[str]:
    a, (inc, bal, _) = _model_inputs(wb)
    start = rebuild.Start.from_frames(inc, bal)
    expected = rebuild.forecast_cells(a, start, rebuild.forecast(a, start))
    return _compare_statements(wb, expected, forecast=True)


def _valuation(wb) -> list[str]:
    a, (inc, bal, _) = _model_inputs(wb)
    start = rebuild.Start.from_frames(inc, bal)
    steps = _steps(wb, "wacc_step", "growth_step")
    expected = rebuild.valuation_cells(a, start, rebuild.forecast(a, start), **steps)
    return _compare_sheet(wb["Valuation"], expected)


def _sensitivity(wb) -> list[str]:
    a, (inc, bal, _) = _model_inputs(wb)
    start = rebuild.Start.from_frames(inc, bal)
    steps = _steps(wb, "txn_step", "opex_step", "ni_step")
    return _compare_sheet(wb["Sensitivity Analysis"], rebuild.sensitivity_cells(a, start, **steps))


def _links(wb) -> list[str]:
    """The actuals column on the Assumptions sheet, and the results on the Model Guide."""
    a, (inc, bal, cash) = _model_inputs(wb)
    ratios: Mapping[str, float] = rebuild.last_year_ratios(inc, bal, cash)
    ws, out = wb["Assumptions"], []
    for key, row in assumption_rows().items():
        found = ws.cell(row, 3).value
        if key in ratios and _differs(found, ratios[key]):
            out.append(f"Assumptions!C{row} is {found}, should be {ratios[key]:,.4f}")
        elif key not in ratios and found is not None:
            out.append(f"Assumptions!C{row} is {found}, should be blank")

    start = rebuild.Start.from_frames(inc, bal)
    years = rebuild.forecast(a, start)
    last = {"rev": inc.loc["Total Revenue", BASE_QUARTERS].sum()}
    last["oi"] = last["rev"] - inc.loc["Operating Expenses", BASE_QUARTERS].sum()
    last["ni"] = inc.loc["Net Income", BASE_QUARTERS].sum()
    last["fcf"] = cash.loc["Free Cash Flow", BASE_QUARTERS].sum()
    guide, val = wb["Model Guide"], wb["Valuation"]
    for label, attr in (
        ("Total Revenue", "rev"),
        ("Operating Income", "oi"),
        ("Net Income", "ni"),
        ("Free Cash Flow *", "fcf"),
    ):
        row = row_of(guide, label)
        for col, want in enumerate([last[attr], *(getattr(y, attr) for y in years)], start=2):
            if _differs(guide.cell(row, col).value, want):
                out.append(f"Model Guide {label}: {guide.cell(row, col).value}, not {want:,.1f}")
    first = row_of(guide, "DCF, SBC added back (headline)")
    for i, key in enumerate(("Sum DCF", "Sum DCF ex SBC", "Sum EBITDA", "Sum Revenue")):
        if guide.cell(first + i, 2).value != val[f"B{VAL_ROW[key]}"].value:
            out.append(f"Model Guide row {first + i} differs from Valuation!B{VAL_ROW[key]}")
    return out


def _balance_sheet(wb) -> list[str]:
    ws, out = wb["Balance Sheet"], []
    for year in FCST_YEARS:
        gap = sum(
            value(ws, a, year)
            for a in (
                "Cash & Cash Equivalents",
                "Restricted Cash",
                "Receivables from Brokers",
                "Net Other Assets",
            )
        )
        gap -= sum(
            value(ws, x, year)
            for x in (
                "Accounts Payable & Accrued",
                "Securities Loaned (customer collateral)",
                "Corporate Debt",
                "Stockholders' Equity",
            )
        )
        if abs(gap) > TOLERANCE:
            out.append(f"{year} is off by {gap:,.1f}")
    return out


def _cash_tie(wb) -> list[str]:
    bs, cf, out = wb["Balance Sheet"], wb["Cash Flow"], []
    for prev, year in zip([OPENING, *FCST_YEARS], FCST_YEARS):
        ending = (
            value(bs, "Cash & Cash Equivalents", prev)
            + value(cf, "Free Cash Flow", year)
            + value(bs, "Corporate Debt", year)
            - value(bs, "Corporate Debt", prev)
        )
        for found in (
            value(bs, "Cash & Cash Equivalents", year),
            value(cf, "Ending Cash (beginning + FCF + borrowing)", year),
        ):
            if abs(found - ending) > TOLERANCE:
                out.append(f"{year}: {found:,.1f} vs {ending:,.1f}")
    return out


def _equity_roll(wb) -> list[str]:
    bs, inc, out = wb["Balance Sheet"], wb["Income Statement"], []
    for prev, year in zip([OPENING, *FCST_YEARS], FCST_YEARS):
        gap = (
            value(bs, "Stockholders' Equity", year)
            - value(bs, "Stockholders' Equity", prev)
            - value(inc, "Net Income", year)
            - value(inc, "Stock-Based Compensation", year)
        )
        if abs(gap) > TOLERANCE:
            out.append(f"{year} is off by {gap:,.1f}")
    return out


def _grid_center(wb) -> list[str]:
    ws = wb["Valuation"]
    headline = ws.cell(row_of(ws, "DCF Value per Share ($)"), 2).value
    center = ws.cell(VAL_ROW["grid_hdr"] + 3, 4).value
    if headline == center == "n/a":
        return []
    if is_number(headline) and is_number(center) and abs(headline - center) <= PRICE_TOLERANCE:
        return []
    return [f"headline {headline}, center {center}"]


def _sensitivity_centers(wb) -> list[str]:
    ws, year = wb["Sensitivity Analysis"], FCST_YEARS[0]
    targets = {
        "FCF": value(wb["Cash Flow"], "Free Cash Flow", year),
        "Net Income": value(wb["Income Statement"], "Net Income", year),
        "Total Revenue": value(wb["Income Statement"], "Total Revenue", year),
    }
    centers = {k: number(ws, row + 3, 4) for k, row in SENS_ROW.items()}
    return [
        f"{k}: table {centers[k]:,.1f}, statement {v:,.1f}"
        for k, v in targets.items()
        if abs(centers[k] - v) > 0.01
    ]


def _annual_ties(wb) -> list[str]:
    reported = yaml.safe_load((REPO_ROOT / "config" / "reported_annual.yaml").read_text())
    out, compared = [], 0
    for year, lines in reported.items():
        quarters = [f"Q{q} {year}" for q in (1, 2, 3, 4)]
        for line, expected in lines.items():
            ws = wb["Income Statement"]
            if line in (
                "Depreciation & Amortization",
                "Cash from Operations",
                "Capital Expenditures",
            ):
                ws = wb["Cash Flow"]
            headers = [c.value for c in ws[3]]
            if not all(q in headers for q in quarters):
                continue
            total = sum(value(ws, line, q) for q in quarters)
            compared += 1
            if abs(total - expected) > TOLERANCE:
                out.append(f"{line} {year}: quarters add to {total:,.1f}, reported {expected:,}")
    return out or ([] if compared else [f"No full year to compare, need {BASE_QUARTERS}"])


def _sheet_checks(wb) -> list[str]:
    ws = wb["Assumptions"]
    row = row_of(ws, CHECKS_TITLE) + 2
    out, count = [], 0
    while ws.cell(row=row, column=1).value:
        count += 1
        if abs(number(ws, row, 2)) >= 0.01 or ws.cell(row=row, column=3).value != "PASS":
            out.append(f"{ws.cell(row=row, column=1).value}: {ws.cell(row=row, column=2).value}")
        row += 1
    return out or ([] if count == 7 else [f"expected 7 checks, found {count}"])


# ---------------------------------------------------------------------------
# Entry points
# ---------------------------------------------------------------------------


def validate(path: Path, need_csvs: bool = True) -> bool:
    """Run every check on a workbook. Returns True if all of them passed.

    need_csvs=False is for a workbook on its own: if data/ has no model CSVs, the checks
    that need them are skipped with a message.
    """
    results.clear()
    logger.info("%s Model Validator: %s", TICKER, path.name)

    frames = check_files(path, need_csvs)
    if need_csvs or frames:
        check_data(frames)
    if path.exists():
        flagged = []
        manifest = DATA_DIR / "manifest.json"
        if manifest.exists():
            display = {
                "Receivables": "Receivables from Brokers",
                "Payables": "Accounts Payable & Accrued",
                "Securities Loaned": "Securities Loaned (customer collateral)",
            }
            for key, entry in json.loads(manifest.read_text()).get("statements", {}).items():
                flagged += [
                    (CSVS[key][1], display.get(c["line"], c["line"]), c["period"])
                    for c in entry.get("filled_cells", [])
                ]
        wb = load_workbook(path)
        check_structure(wb, flagged)
        wb.close()

        with tempfile.TemporaryDirectory() as tmp:
            try:
                calculated = load_workbook(recalculate(path, Path(tmp) / path.name), data_only=True)
            except RecalcError as exc:
                if recalc_required():
                    check(False, "Workbook recalculates in LibreOffice", str(exc))
                else:
                    logger.warning(
                        "\n── Recalculated values ──\n  SKIPPED: %s. The numbers were not checked.",
                        exc,
                    )
            else:
                check_values(calculated, frames)
                calculated.close()

    failed = [(name, detail) for ok, name, detail in results if not ok]
    print(
        f"\n  {len(results) - len(failed)}/{len(results)} checks passed"
        + (f", {len(failed)} FAILED" if failed else "")
    )
    for name, detail in failed:
        print(f"    ✗ {name}" + (f": {detail}" if detail else ""))
    return not failed


def main(argv: Optional[list[str]] = None) -> None:
    """Command line entry point. Exits 1 if any check failed."""
    parser = argparse.ArgumentParser(description="Validate a HOOD model workbook")
    target = parser.add_mutually_exclusive_group()
    target.add_argument("--scenario", choices=SCENARIOS, default="base")
    target.add_argument("--file", type=Path, help="path to a workbook")
    args = parser.parse_args(argv)
    path = args.file or workbook_path(args.scenario)
    sys.exit(0 if validate(path, need_csvs=args.file is None) else 1)


if __name__ == "__main__":
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO").upper(),
        format="%(message)s",
    )
    main()
