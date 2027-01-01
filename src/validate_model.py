"""
HOOD Financial Model Validator
===============================

Checks a built workbook in four layers:

  FILES      the CSVs, the manifest and the workbook exist and agree on periods
  DATA       the actuals obey the accounting identities
  STRUCTURE  every forecast, valuation and sensitivity cell holds a formula, labels sit
             where the layout says, and inputs are within bounds
  VALUES     the workbook is recalculated with LibreOffice and the numbers are checked:
             no error cells, the balance sheet balances, cash ties to the cash flow, the
             DCF equals the center of its grid, sensitivity centers equal the statements,
             and the historical quarters add up to the reported full years

Rows and columns are found by their labels, so moving a row cannot make a check read the
wrong cell. The DCF and exit values are also worked out again here in Python, from the
statement figures, so a broken Valuation formula fails even if it is still a formula.

Without LibreOffice the VALUES layer is skipped with a warning. Set REQUIRE_RECALC=1 to
turn that into a failure, as CI does.

Usage:
  python -m src.validate_model                    # base workbook
  python -m src.validate_model --scenario bull    # bull workbook
  python -m src.validate_model --file path.xlsx   # any workbook this project built

Exit code 0 if every check passed, 1 otherwise.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import tempfile
from pathlib import Path
from typing import Optional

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
from src.build_excel_model import (
    ASSUMPTION_BOUNDS,
    ASSUMPTIONS_SPEC,
    BASE_QUARTERS,
    CHECKS_TITLE,
    OPENING,
    SCENARIOS,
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
            "Exit Price": "Exit Multiple Value per Share ($)",
        },
    ),
}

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
    if isinstance(cell.value, bool) or not isinstance(cell.value, (int, float)):
        raise ValueError(f"{ws.title}!{cell.coordinate} is {cell.value!r}, not a number")
    return float(cell.value)


def value(ws, label: str, period: str) -> float:
    """A calculated number found by row label and period."""
    return number(ws, row_of(ws, label), col_of(ws, period))


def is_formula(cell) -> bool:
    return isinstance(cell.value, str) and cell.value.startswith("=")


# ---------------------------------------------------------------------------
# FILES
# ---------------------------------------------------------------------------


def check_files(path: Path) -> dict[str, pd.DataFrame]:
    """Files exist and the manifest matches them. Returns the CSVs it could load."""
    logger.info("\n── Files ──")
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
    cells = [f"{c}{r}" for r in range(R["FCF"], R["PV FCF ex SBC"] + 1) for c in "BCDE"]
    cells += [f"F{R['FCF']}", f"F{R['FCF ex SBC']}"]
    cells += [f"{c}{r}" for r in range(R["Sum PV"], R["Price"] + 1) for c in "BC"]
    cells += [f"{c}{r}" for r in range(R["Exit Metric"], R["Exit Price"] + 1) for c in "BC"]
    cells += [f"B{r}" for r in range(R["Sum DCF"], R["Sum Revenue"] + 1)]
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
    bad = [a for row in SENS_ROW.values() for a in _table_cells(row) if not is_formula(ws[a])]
    check(
        not bad,
        "Sensitivity Analysis: all axes and table cells are formulas",
        f"{len(bad)} blank or typed-in: {bad[:6]}",
    )

    ws = wb["Income Statement"]
    unlinked = [
        f"{label} {year}"
        for year in FCST_YEARS
        for label in (
            "Transaction-based Revenue",
            "Net Interest Revenue",
            "Other Revenue",
            "Operating Expenses (ex. SBC)",
            "Stock-Based Compensation",
        )
        if "Assumptions!" not in str(ws.cell(row_of(ws, label), col_of(ws, year)).value)
    ]
    check(
        not unlinked, "Revenue and cost forecasts link to the Assumptions sheet", f"{unlinked[:6]}"
    )

    ws = wb["Assumptions"]
    rows_by_key = assumption_rows()
    label_by_key = {item[3]: item[0] for item in ASSUMPTIONS_SPEC if item is not None and item[3]}
    problems = []
    for key, row in rows_by_key.items():
        v, (low, high) = ws.cell(row=row, column=2).value, ASSUMPTION_BOUNDS[key]
        if ws.cell(row=row, column=1).value != label_by_key[key]:
            problems.append(f"A{row} should be '{label_by_key[key].strip()}'")
        elif isinstance(v, bool) or not isinstance(v, (int, float)) or not low <= v <= high:
            problems.append(f"{key}={v} (allowed {low} to {high})")
    wacc, growth = (
        ws.cell(row=rows_by_key[k], column=2).value for k in ("wacc", "terminal_growth")
    )
    if isinstance(wacc, (int, float)) and isinstance(growth, (int, float)) and wacc <= growth:
        problems.append("WACC must be above terminal growth")
    check(not problems, "Every assumption is a number within bounds", "; ".join(problems[:4]))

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


def check_values(wb) -> None:
    """Checks on calculated numbers. wb is a recalculated workbook read with data_only."""
    logger.info("\n── Recalculated values ──")
    errors = [
        f"{ws.title}!{c.coordinate}={c.value}"
        for ws in wb.worksheets
        for row in ws.iter_rows()
        for c in row
        if c.data_type == "e" or (isinstance(c.value, str) and c.value.startswith(("#", "Err:")))
    ]
    check(not errors, "No error cells", f"{len(errors)} found: {errors[:5]}")

    for name, test in (
        ("Forecast income statement adds up", _income_statement),
        ("Balance sheet balances in every forecast year (±$1M)", _balance_sheet),
        ("Balance Sheet cash = Cash Flow ending cash (±$1M)", _cash_tie),
        ("Equity grows by net income + SBC (±$1M)", _equity_roll),
        ("DCF and exit values match an independent calculation", _valuation),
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
        except (KeyError, ValueError) as exc:
            problems = [str(exc)]
        check(not problems, name, "; ".join(problems[:4]))


def _income_statement(wb) -> list[str]:
    ws, out = wb["Income Statement"], []
    for year in FCST_YEARS:

        def v(label: str) -> float:
            return value(ws, label, year)

        revenue = v("Transaction-based Revenue") + v("Net Interest Revenue") + v("Other Revenue")
        operating = revenue - v("Operating Expenses (ex. SBC)") - v("Stock-Based Compensation")
        net = operating + v("Other Income") - v("Tax Expense")
        for label, expected in (
            ("Total Revenue", revenue),
            ("Operating Income", operating),
            ("Net Income", net),
            ("Diluted EPS ($)", net / v("Diluted Shares (millions)")),
        ):
            if abs(v(label) - expected) > 0.01:
                out.append(f"{label} {year} is {v(label):,.2f}, parts give {expected:,.2f}")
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


def _valuation(wb) -> list[str]:
    """Redo the DCF and exit maths from the statement sheets and compare."""
    assume, inc, bs, cf, val = (
        wb[s]
        for s in ("Assumptions", "Income Statement", "Balance Sheet", "Cash Flow", "Valuation")
    )
    a = {k: number(assume, r, 2) for k, r in assumption_rows().items()}
    last = FCST_YEARS[-1]
    fcf = [value(cf, "Free Cash Flow", y) for y in FCST_YEARS]
    sbc = [value(inc, "Stock-Based Compensation", y) for y in FCST_YEARS]
    da, capex = (
        value(cf, x, last) for x in ("Depreciation & Amortization", "Capital Expenditures")
    )
    net_debt = value(bs, "Corporate Debt", OPENING) - value(bs, "Cash & Cash Equivalents", OPENING)
    wacc, growth, shares = a["wacc"], a["terminal_growth"], a["shares_diluted"]
    periods = [i + 1 - 0.5 * a["mid_year"] for i in range(len(FCST_YEARS))]

    def dcf(flows: list[float]) -> tuple[float, float]:
        pv = sum(f / (1 + wacc) ** n for f, n in zip(flows, periods))
        terminal = (flows[-1] - da + capex) * (1 + growth) / (wacc - growth)
        return pv, terminal / (1 + wacc) ** periods[-1]

    pv, pv_tv = dcf(fcf)
    pv_cost, pv_tv_cost = dcf([f - s for f, s in zip(fcf, sbc)])
    ebitda = value(inc, "Operating Income", last) + sbc[-1] + da
    exit_factor = (1 + wacc) ** len(FCST_YEARS)
    expected = {
        "DCF, SBC added back (headline)": (pv + pv_tv - net_debt) / shares,
        "DCF, SBC as a cost": (pv_cost + pv_tv_cost - net_debt) / shares,
        "Exit EV / EBITDA": (ebitda * a["exit_ebitda_mult"] / exit_factor + pv - net_debt) / shares,
        "Exit EV / Revenue": (
            value(inc, "Total Revenue", last) * a["exit_rev_mult"] / exit_factor + pv - net_debt
        )
        / shares,
    }
    found = {label: number(val, row_of(val, label), 2) for label in expected}
    out = [
        f"{k} shows {found[k]:,.2f}, should be {v:,.2f}"
        for k, v in expected.items()
        if abs(found[k] - v) > PRICE_TOLERANCE
    ]
    share = number(val, row_of(val, "Terminal Value % of Enterprise Value"), 2)
    if abs(share - pv_tv / (pv + pv_tv)) > 1e-4:
        out.append(f"terminal value share shows {share:.1%}")
    return out


def _grid_center(wb) -> list[str]:
    ws = wb["Valuation"]
    axis = VAL_ROW["grid_hdr"]
    headline, center = number(ws, row_of(ws, "DCF Value per Share ($)"), 2), number(ws, axis + 3, 4)
    return (
        []
        if abs(headline - center) <= PRICE_TOLERANCE
        else [f"headline {headline:,.2f}, center {center:,.2f}"]
    )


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


def validate(path: Path) -> bool:
    """Run every check on a workbook. Returns True if all of them passed."""
    results.clear()
    logger.info("%s Model Validator: %s", TICKER, path.name)

    check_data(check_files(path))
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
                check_values(calculated)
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
    sys.exit(0 if validate(args.file or workbook_path(args.scenario)) else 1)


if __name__ == "__main__":
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO").upper(),
        format="%(message)s",
    )
    main()
