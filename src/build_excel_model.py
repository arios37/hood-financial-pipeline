"""
HOOD Excel Model Builder
========================

Reads the model CSVs written by hood_data_transform.py and writes
HOOD_Financial_Model.xlsx with seven sheets. Every forecast cell is an Excel formula
that leads back to the Assumptions sheet, so you can change an input and watch it flow.

INPUTS (DATA_DIR)
  model_income_statement.csv, model_balance_sheet.csv, model_cash_flow.csv
  manifest.json              which cells are estimates or carried-forward balances
  config/scenarios.yaml      bull and bear overrides

OUTPUT (OUTPUT_DIR)
  HOOD_Financial_Model.xlsx, or HOOD_Financial_Model_<scenario>.xlsx
  If LibreOffice is installed the file is saved with calculated values.

SHEETS
  1. Assumptions           inputs, the FY2025 actual beside each, integrity checks
  2. Income Statement      quarterly actuals + 4-year forecast
  3. Balance Sheet         actuals + forecast, with a real balance check
  4. Cash Flow             actuals + forecast, cash roll-forward
  5. Valuation             DCF two ways, exit multiples, WACC x growth grid
  6. Sensitivity Analysis  FCF, net income and revenue tables for year 1
  7. Model Guide           headline results, navigation, limitations

ACCOUNTING NOTES
  Costs. HOOD's OperatingExpenses tag is the total of all operating costs. It already
    holds brokerage and transaction costs and SBC. The model splits it into "ex. SBC"
    and SBC, and adds nothing else.
  Tax. Charged on pre-tax income (operating income + other income). Expense is
    positive in actuals and in the forecast.
  Balance sheet. Everything the model does not forecast (user receivables, segregated
    cash, securities borrowed, user payables and so on) sits in Net Other Assets. That
    line is a residual at the opening date. After that it only moves with capex less
    D&A, so the forecast balance check is a real test and not a plug.
  Periods. Every cross-sheet link is made by period label, never by column position.

USAGE
  python -m src.build_excel_model [--scenario bull|base|bear]
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import textwrap
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Callable, Optional

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Paths & shared layout constants (single source of truth)
# ---------------------------------------------------------------------------

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), os.pardir))
import pandas as pd
import yaml
from openpyxl import Workbook
from openpyxl.comments import Comment
from openpyxl.formatting.rule import ColorScaleRule, FormulaRule
from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
from openpyxl.utils import get_column_letter

from config import (
    BS_ROW,
    CF_ROW,
    DATA_DIR,
    FCST_YEARS,
    HIST_COL_START,
    IS_ROW,
    LABEL_COL,
    LAST_ACTUAL_YEAR,
    NUM_FCST_COLS,
    OUTPUT_DIR,
    REPO_ROOT,
    SENS_ROW,
    TICKER,
    VAL_ROW,
)
from src.recalc import RecalcError, recalculate

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# ---------------------------------------------------------------------------
# Color & style constants
# ---------------------------------------------------------------------------

# Hex colours (no leading #)
C_BLUE = "0000FF"
C_BLACK = "000000"
C_YELLOW = "FFFF00"
C_WHITE = "FFFFFF"
C_HEADER = "1F2D3D"  # dark navy for section headers
C_FCST = "EFF6FF"  # light blue tint for forecast columns
C_FCST_H = "1A56DB"  # forecast column header text
C_GREY = "F2F2F2"  # alternating row fill
C_SUBHDR = "D9D9D9"  # section sub-header fill

# Fonts
FONT_INPUT = Font(name="Calibri", size=10, color=C_BLUE, bold=False)
FONT_FORMULA = Font(name="Calibri", size=10, color=C_BLACK, bold=False)
FONT_BOLD = Font(name="Calibri", size=10, color=C_BLACK, bold=True)
FONT_TITLE = Font(name="Calibri", size=13, color=C_WHITE, bold=True)
FONT_HDR = Font(name="Calibri", size=10, color=C_WHITE, bold=True)
FONT_NOTE = Font(name="Calibri", size=9, color="595959", italic=True)

# Fills
FILL_YELLOW = PatternFill("solid", fgColor=C_YELLOW)
FILL_HEADER = PatternFill("solid", fgColor=C_HEADER)
FILL_FCST = PatternFill("solid", fgColor=C_FCST)
FILL_GREY = PatternFill("solid", fgColor=C_GREY)
FILL_SUBHDR = PatternFill("solid", fgColor=C_SUBHDR)
FILL_NONE = PatternFill()
FILL_GREEN_CF = PatternFill("solid", fgColor="C6EFCE")  # conditional format: pass / zero
FILL_RED_CF = PatternFill("solid", fgColor="FFC7CE")  # conditional format: fail / non-zero
FILL_FLAG = PatternFill("solid", fgColor="F8CBAD")  # estimate or carried-forward balance

# Borders
_THIN = Side(style="thin", color="BFBFBF")
_MEDIUM = Side(style="medium", color="808080")
_THICK = Side(style="thick", color=C_BLACK)
_DOUBLE = Side(style="double", color=C_BLACK)
BORDER_BOTTOM_MED = Border(bottom=_MEDIUM)
BORDER_BOTTOM_DOUBLE = Border(bottom=_DOUBLE)

# Number formats (per spec)
NUM_CURRENCY = '$#,##0;($#,##0);"-"'
NUM_PCT = "0.0%"
NUM_MULT = '0.0"x"'  # leverage multiples e.g. 3.2x
NUM_EPS = "$#,##0.00;($#,##0.00)"  # per-share dollars
NUM_SHARES = "#,##0.0"  # share counts, in millions
NUM_CHECK = "0.00"  # check cells, so a pass reads 0.00 and not a dash

# Column widths (per spec)
COL_W_DATA = 11.5


def cl(col_idx: int) -> str:
    """Return Excel column letter for a 1-based column index."""
    return get_column_letter(col_idx)


# ---------------------------------------------------------------------------
# Generic cell styler
# ---------------------------------------------------------------------------


def style_cell(
    cell,
    value=None,
    font: Optional[Font] = None,
    fill=None,
    num_format: Optional[str] = None,
    alignment: Optional[Alignment] = None,
    border=None,
) -> None:
    """Apply formatting to an openpyxl cell in-place (selective update).

    Convenience wrapper that allows setting only specific cell attributes without
    overwriting others. Any argument left as None is skipped, allowing fine-grained
    control over cell styling without needing to preserve/restore existing attributes.

    Args:
        cell: openpyxl Cell object to format.
        value: Cell value (any type); if None, cell value unchanged.
        font (Font, optional): Font object; if provided, overwrites cell font.
        fill (PatternFill, optional): Fill/background color object.
        num_format (str, optional): Number format code (e.g., "$#,##0" for currency).
        alignment (Alignment, optional): Alignment object (horizontal, vertical, indent).
        border (Border, optional): Border object (top, bottom, left, right).

    Returns:
        None (modifies cell in-place).
    """
    if value is not None:
        cell.value = value
    if font:
        cell.font = font
    if fill:
        cell.fill = fill
    if num_format:
        cell.number_format = num_format
    if alignment:
        cell.alignment = alignment
    if border:
        cell.border = border


# ---------------------------------------------------------------------------
# Period layout: every cross-sheet reference goes through these maps
# ---------------------------------------------------------------------------

BASE_QUARTERS = [f"Q{q} {LAST_ACTUAL_YEAR}" for q in (1, 2, 3, 4)]
PRIOR_QUARTERS = [f"Q{q} {LAST_ACTUAL_YEAR - 1}" for q in (1, 2, 3, 4)]
OPENING = BASE_QUARTERS[-1]  # last actual balance sheet = opening balance sheet
VALUATION_DATE = date(LAST_ACTUAL_YEAR, 12, 31)


def prev_period(label: str) -> str:
    """The period before a label: 'Q1 2025' -> 'Q4 2024', 'FY2026E' -> 'Q4 2025'."""
    if label.startswith("FY"):
        i = FCST_YEARS.index(label)
        return FCST_YEARS[i - 1] if i else OPENING
    quarter, year = int(label[1]), int(label[3:])
    return f"Q{quarter - 1} {year}" if quarter > 1 else f"Q4 {year - 1}"


def trailing_year(label: str) -> list[str]:
    """The four quarters ending at a quarter label, oldest first."""
    out = [label]
    while len(out) < 4:
        out.insert(0, prev_period(out[0]))
    return out


@dataclass
class Layout:
    """Period label -> column letter, for each statement sheet."""

    inc: dict[str, str]
    bal: dict[str, str]
    cash: dict[str, str]

    @classmethod
    def from_frames(cls, df_is: pd.DataFrame, df_bs: pd.DataFrame, df_cf: pd.DataFrame) -> Layout:
        def letters(df: pd.DataFrame) -> dict[str, str]:
            return {p: cl(HIST_COL_START + i) for i, p in enumerate([*df.columns, *FCST_YEARS])}

        return cls(letters(df_is), letters(df_bs), letters(df_cf))

    def is_ref(self, period: str, row: str) -> str:
        return f"'Income Statement'!{self.inc[period]}{IS_ROW[row]}"

    def bs_ref(self, period: str, row: str) -> str:
        return f"'Balance Sheet'!{self.bal[period]}{BS_ROW[row]}"

    def cf_ref(self, period: str, row: str) -> str:
        return f"'Cash Flow'!{self.cash[period]}{CF_ROW[row]}"

    def is_sum(self, periods: list[str], row: str) -> str:
        return "(" + "+".join(self.is_ref(p, row) for p in periods) + ")"

    def cf_sum(self, periods: list[str], row: str) -> str:
        return "(" + "+".join(self.cf_ref(p, row) for p in periods) + ")"


# (line, period) -> "estimated" or "forward_filled", from the transform manifest
Flags = dict[tuple[str, str], str]

FLAG_TEXT = {
    "estimated": "Estimate. Total revenue split by the Q1-Q3 segment mix of the same year.",
    "forward_filled": "Carried forward from the prior quarter. Not reported in the source data.",
}


# ---------------------------------------------------------------------------
# Shared sheet helpers
# ---------------------------------------------------------------------------


def _write_fcst_cell(
    ws, ref: str, formula, bold: bool = False, border=None, num_format: str = NUM_CURRENCY
) -> None:
    """Write a forecast cell: light-blue fill, right aligned, currency unless told otherwise."""
    style_cell(
        ws[ref],
        formula,
        font=FONT_BOLD if bold else FONT_FORMULA,
        fill=FILL_FCST,
        num_format=num_format,
        alignment=Alignment(horizontal="right"),
        border=border,
    )


def _write_hist_cell(
    ws,
    ref: str,
    value,
    bold: bool = False,
    border=None,
    num_format: str = NUM_CURRENCY,
    flag: Optional[str] = None,
) -> None:
    """Write an actual. A flagged value gets an orange fill and a comment that says why."""
    style_cell(
        ws[ref],
        value,
        font=FONT_BOLD if bold else FONT_FORMULA,
        num_format=num_format,
        alignment=Alignment(horizontal="right"),
        border=border,
        fill=FILL_FLAG if flag else None,
    )
    if flag:
        ws[ref].comment = Comment(FLAG_TEXT[flag], "model")


def _writer(period: str) -> Callable[..., None]:
    """The cell writer for a period: forecast style or actual style."""
    return _write_fcst_cell if period in FCST_YEARS else _write_hist_cell


def _row_label(ws, row: int, text: str, bold: bool = False) -> None:
    """Write a row label in column A."""
    style_cell(
        ws.cell(row=row, column=LABEL_COL),
        text,
        font=FONT_BOLD if bold else FONT_FORMULA,
        fill=FILL_SUBHDR if bold else None,
        alignment=Alignment(horizontal="left", indent=1),
    )


def _section_header(ws, row: int, text: str, last_col: int) -> None:
    """Grey section bar across the sheet."""
    style_cell(ws.cell(row=row, column=1), text, font=FONT_BOLD, fill=FILL_SUBHDR)
    ws.merge_cells(start_row=row, start_column=1, end_row=row, end_column=last_col)


def _separator(ws, row: int, last_col: int) -> None:
    """Thin grey rule across the sheet."""
    ws.row_dimensions[row].height = 6
    for ci in range(1, last_col + 1):
        ws.cell(row=row, column=ci).fill = FILL_SUBHDR


def _footnotes(ws, row: int, notes: list[str]) -> None:
    """Write italic notes, wrapped over as many rows as they need."""
    lines = [line for text in notes for line in textwrap.wrap(text, 135)]
    for i, line in enumerate(lines):
        style_cell(ws.cell(row=row + i, column=1), line, font=FONT_NOTE)


def _flag_notes(flags: Flags, kind: str) -> list[str]:
    """One footnote naming every flagged cell of a kind, or nothing."""
    cells = ", ".join(f"{line} {period}" for (line, period), k in flags.items() if k == kind)
    return [f"Orange cells: {FLAG_TEXT[kind]} ({cells})"] if cells else []


def _pass_fail_format(ws, cells: str, first: str) -> None:
    """Green when the value is zero to the cent, red otherwise."""
    for rule, fill in ((f"ABS({first})<0.01", FILL_GREEN_CF), (f"ABS({first})>=0.01", FILL_RED_CF)):
        ws.conditional_formatting.add(cells, FormulaRule(formula=[rule], fill=fill))


def _apply_title_row(ws, title: str, last_col: int, row: int = 1) -> None:
    """Dark title bar across the sheet."""
    ws.row_dimensions[row].height = 22
    style_cell(
        ws.cell(row=row, column=1),
        title,
        font=FONT_TITLE,
        fill=FILL_HEADER,
        alignment=Alignment(horizontal="left", vertical="center", indent=1),
    )
    ws.merge_cells(start_row=row, start_column=1, end_row=row, end_column=last_col)


def _start_statement(ws, title: str, quarters: list[str], width: float) -> None:
    """Title, unit note, period headers and column widths for a statement sheet.

    Actuals have a dark header and forecast years a light-blue one.
    """
    last_col = LABEL_COL + len(quarters) + NUM_FCST_COLS
    ws.column_dimensions[cl(LABEL_COL)].width = width
    for ci in range(HIST_COL_START, last_col + 1):
        ws.column_dimensions[cl(ci)].width = COL_W_DATA
    _apply_title_row(ws, title, last_col)
    style_cell(
        ws.cell(row=2, column=1),
        "$ in millions. Actuals by quarter, forecast by year.",
        font=FONT_NOTE,
    )
    ws.cell(row=3, column=1).fill = FILL_HEADER
    for ci, label in enumerate([*quarters, *FCST_YEARS], start=HIST_COL_START):
        forecast = label in FCST_YEARS
        style_cell(
            ws.cell(row=3, column=ci),
            label,
            font=Font(name="Calibri", size=10, color=C_FCST_H, bold=True) if forecast else FONT_HDR,
            fill=PatternFill("solid", fgColor="C7D8F8") if forecast else FILL_HEADER,
            alignment=Alignment(horizontal="center"),
        )
    ws.freeze_panes = "B4"


# ---------------------------------------------------------------------------
# Sheet 1: Assumptions
# ---------------------------------------------------------------------------

# Each entry: label, value, is_pct, dict-key  (None = spacer row; value=None = section header)
ASSUMPTIONS_SPEC = [
    # ---- Transaction Revenue ----
    ("Transaction Revenue Growth  (crypto / equities / options)", None, False, None),
    ("  FY2026E Growth %", 0.30, True, "txn_growth_y1"),
    ("  FY2027E Growth %", 0.25, True, "txn_growth_y2"),
    ("  FY2028E Growth %", 0.20, True, "txn_growth_y3"),
    ("  FY2029E Growth %", 0.18, True, "txn_growth_y4"),
    None,
    # ---- Net Interest Revenue ----
    ("Net Interest Revenue Growth  (sensitive to the fed funds rate)", None, False, None),
    ("  FY2026E Growth %", 0.15, True, "ni_growth_y1"),
    ("  FY2027E Growth %", 0.10, True, "ni_growth_y2"),
    ("  FY2028E Growth %", 0.08, True, "ni_growth_y3"),
    ("  FY2029E Growth %", 0.05, True, "ni_growth_y4"),
    None,
    # ---- Other Revenue ----
    ("Other Revenue Growth  (Gold subscriptions / other)", None, False, None),
    ("  FY2026E Growth %", 0.20, True, "other_growth_y1"),
    ("  FY2027E Growth %", 0.15, True, "other_growth_y2"),
    ("  FY2028E Growth %", 0.12, True, "other_growth_y3"),
    ("  FY2029E Growth %", 0.10, True, "other_growth_y4"),
    None,
    # ---- Operating Expenses (ex. SBC): declining with operating leverage ----
    ("Operating Expenses % of Revenue  (all costs, ex. SBC)", None, False, None),
    ("  FY2026E OpEx %", 0.42, True, "opex_pct_y1"),
    ("  FY2027E OpEx %", 0.40, True, "opex_pct_y2"),
    ("  FY2028E OpEx %", 0.38, True, "opex_pct_y3"),
    ("  FY2029E OpEx %", 0.37, True, "opex_pct_y4"),
    None,
    # ---- Stock-Based Compensation: declining with scale ----
    ("Stock-Based Compensation % of Revenue", None, False, None),
    ("  FY2026E SBC %", 0.07, True, "sbc_pct_y1"),
    ("  FY2027E SBC %", 0.065, True, "sbc_pct_y2"),
    ("  FY2028E SBC %", 0.06, True, "sbc_pct_y3"),
    ("  FY2029E SBC %", 0.06, True, "sbc_pct_y4"),
    None,
    # ---- Tax and other income ----
    ("Tax and Other Income", None, False, None),
    ("  FY2026E Tax Rate", 0.21, True, "tax_rate_y1"),
    ("  FY2027E Tax Rate", 0.21, True, "tax_rate_y2"),
    ("  FY2028E Tax Rate", 0.21, True, "tax_rate_y3"),
    ("  FY2029E Tax Rate", 0.21, True, "tax_rate_y4"),
    ("  Other Income per Year ($M)", 14.0, False, "other_income"),
    None,
    # ---- Balance sheet and cash flow drivers ----
    ("Balance Sheet and Cash Flow Drivers", None, False, None),
    ("  D&A % of Revenue", 0.019, True, "da_pct"),
    ("  Capital Expenditures % of Revenue", 0.01, True, "capex_pct"),
    ("  Broker Receivables % of Annual Revenue", 0.095, True, "recv_pct"),
    ("  Accounts Payable % of Annual Revenue", 0.104, True, "pay_pct"),
    ("  Minimum Cash Balance ($M)", 500.0, False, "min_cash"),
    None,
    # ---- Valuation ----
    ("Valuation Inputs", None, False, None),
    ("  Diluted Shares (millions)", 917.7, False, "shares_diluted"),
    ("  WACC", 0.12, True, "wacc"),
    ("  Terminal Growth Rate", 0.03, True, "terminal_growth"),
    ("  Exit EV / EBITDA Multiple", 20.0, False, "exit_ebitda_mult"),
    ("  Exit EV / Revenue Multiple", 5.0, False, "exit_rev_mult"),
    ("  Mid-Year Convention (1=Yes, 0=No)", 1.0, False, "mid_year"),
]

FIRST_ASSUMPTION_ROW = 4

_GROWTH = (-0.50, 2.00)
_PCT = (0.00, 1.00)
_TAX = (0.00, 0.50)

# Allowed range per key. The builder rejects a scenario outside it, and the
# validator rejects a workbook outside it.
ASSUMPTION_BOUNDS: dict[str, tuple[float, float]] = {
    **{f"{seg}_growth_y{y}": _GROWTH for seg in ("txn", "ni", "other") for y in (1, 2, 3, 4)},
    **{f"{cost}_pct_y{y}": _PCT for cost in ("opex", "sbc") for y in (1, 2, 3, 4)},
    **{f"tax_rate_y{y}": _TAX for y in (1, 2, 3, 4)},
    "da_pct": _PCT,
    "capex_pct": _PCT,
    "recv_pct": _PCT,
    "pay_pct": _PCT,
    "other_income": (-5_000.0, 5_000.0),
    "min_cash": (0.0, 50_000.0),
    "shares_diluted": (1.0, 50_000.0),
    "wacc": (0.05, 0.30),
    "terminal_growth": (0.00, 0.10),
    "exit_ebitda_mult": (0.0, 100.0),
    "exit_rev_mult": (0.0, 50.0),
    "mid_year": (0.0, 1.0),
}

_FORMATS = {
    "shares_diluted": NUM_SHARES,
    "exit_ebitda_mult": NUM_MULT,
    "exit_rev_mult": NUM_MULT,
    "mid_year": "0",
}

ASSUMPTION_NOTES = {
    "txn_growth_y1": "Growth rates are my judgment, not guidance.",
    "opex_pct_y1": "Total operating expenses less SBC. Brokerage and transaction costs are already in it.",
    "sbc_pct_y1": "Share-based compensation from the cash flow statement.",
    "tax_rate_y1": "Statutory 21%, no NOL credit: I found no sourced NOL balance.",
    "other_income": "Held at the FY2025 reported amount.",
    "da_pct": "FY2025 reported D&A was $86M.",
    "capex_pct": "Actual is property and equipment only. With $39M of capitalized software, FY2025 was 1.2%.",
    "recv_pct": "Year-end receivables from brokers and dealers / full-year revenue.",
    "pay_pct": "Year-end accounts payable and accrued expenses / full-year revenue.",
    "shares_diluted": "Q4 2025 diluted weighted average, 917,718,432, from the Feb 10, 2026 release.",
    "exit_ebitda_mult": "Applied to Adjusted EBITDA, which adds SBC back.",
}


def assumption_rows(spec: Optional[list] = None) -> dict[str, int]:
    """Assumption key -> row on the Assumptions sheet. Shared with the validator."""
    return {
        item[3]: FIRST_ASSUMPTION_ROW + i
        for i, item in enumerate(spec or ASSUMPTIONS_SPEC)
        if item is not None and item[3] is not None
    }


def _fy_actual_formulas(lay: Layout) -> dict[str, str]:
    """Assumption key -> formula for the same ratio in the last actual year."""
    fy, prior = BASE_QUARTERS, PRIOR_QUARTERS
    rev = lay.is_sum(fy, "Total Revenue")
    pretax = lay.is_sum(fy, "Pretax Income")

    out = {
        "opex_pct_y1": f"={lay.is_sum(fy, 'Operating Expenses')}/{rev}",
        "sbc_pct_y1": f"={lay.is_sum(fy, 'SBC')}/{rev}",
        "tax_rate_y1": f"={lay.is_sum(fy, 'Tax Provision')}/{pretax}",
        "other_income": f"={lay.is_sum(fy, 'Other Income')}",
        "da_pct": f"={lay.cf_sum(fy, 'DA')}/{rev}",
        "capex_pct": f"={lay.cf_sum(fy, 'Capex')}/{rev}",
        "recv_pct": f"={lay.bs_ref(OPENING, 'Receivables')}/{rev}",
        "pay_pct": f"={lay.bs_ref(OPENING, 'Payables')}/{rev}",
        "shares_diluted": f"={lay.is_ref(OPENING, 'Diluted Shares')}",
    }
    if all(p in lay.inc for p in prior):
        for key, row in (("txn", "Txn Revenue"), ("ni", "NI Revenue"), ("other", "Other Revenue")):
            out[f"{key}_growth_y1"] = f"={lay.is_sum(fy, row)}/{lay.is_sum(prior, row)}-1"
    return out


def build_assumptions(ws, lay: Layout, spec: list, scenario: str) -> tuple[dict[str, str], int]:
    """Write the inputs, the last actual year beside them, and the integration map.

    Returns (cell_refs, next_row): cell_refs maps each key to its absolute cell
    reference, next_row is where the integrity checks go.
    """
    for letter, width in (("A", 52), ("B", 15), ("C", 15), ("D", 74)):
        ws.column_dimensions[letter].width = width

    _apply_title_row(ws, f"{TICKER} Financial Model: Assumptions", 4)
    style_cell(
        ws["A2"],
        f"Scenario: {scenario}.  Yellow cells are inputs.  $ in millions unless noted.",
        font=FONT_NOTE,
    )
    for ci, label in enumerate(
        ["Driver", "Value", f"FY{LAST_ACTUAL_YEAR} actual", "Note"], start=1
    ):
        style_cell(
            ws.cell(row=3, column=ci),
            label,
            font=FONT_HDR,
            fill=FILL_HEADER,
            alignment=Alignment(horizontal="center", vertical="center"),
        )

    actuals = _fy_actual_formulas(lay)
    cell_refs: dict[str, str] = {}

    for row, item in enumerate(spec, start=FIRST_ASSUMPTION_ROW):
        if item is None:
            continue
        label, value, is_pct, key = item

        if value is None:
            _section_header(ws, row, label, 4)
            continue

        fmt = NUM_PCT if is_pct else _FORMATS.get(key, NUM_CURRENCY)
        style_cell(ws[f"A{row}"], label, font=FONT_FORMULA)
        style_cell(
            ws[f"B{row}"],
            value,
            font=FONT_INPUT,
            fill=FILL_YELLOW,
            num_format=fmt,
            alignment=Alignment(horizontal="center"),
            border=Border(bottom=_THIN),
        )
        cell_refs[key] = f"Assumptions!$B${row}"
        if key in actuals:
            style_cell(
                ws[f"C{row}"],
                actuals[key],
                font=FONT_FORMULA,
                num_format=fmt,
                alignment=Alignment(horizontal="center"),
            )
        if key in ASSUMPTION_NOTES:
            style_cell(ws[f"D{row}"], ASSUMPTION_NOTES[key], font=FONT_NOTE)

    map_start = FIRST_ASSUMPTION_ROW + len(spec) + 1
    _apply_title_row(ws, "How the Three Statements Connect", 4, row=map_start)

    map_rows = [
        (True, "Assumptions -> Income Statement"),
        (False, "Each revenue line grows at its own rate. Costs = revenue x (OpEx % + SBC %)."),
        (
            False,
            "Tax = pre-tax income x tax rate. Pre-tax income = operating income + other income.",
        ),
        (True, "Income Statement -> Balance Sheet"),
        (
            False,
            "Receivables and payables = annual revenue x their %. Equity = prior + net income + SBC.",
        ),
        (False, "Net other assets = prior + capex - D&A."),
        (True, "Balance Sheet -> Cash Flow"),
        (
            False,
            "CFO = net income + SBC + D&A + change in receivables and payables. FCF = CFO - capex.",
        ),
        (True, "Cash Flow -> Balance Sheet"),
        (
            False,
            "Cash = prior cash + FCF. If that falls below the minimum, corporate debt covers the gap.",
        ),
    ]
    for offset, (is_header, text) in enumerate(map_rows, start=1):
        r = map_start + offset
        if is_header:
            _section_header(ws, r, text, 4)
        else:
            style_cell(
                ws.cell(row=r, column=1),
                text,
                font=FONT_FORMULA,
                alignment=Alignment(horizontal="left", indent=1),
            )
            ws.merge_cells(start_row=r, start_column=1, end_row=r, end_column=4)

    return cell_refs, map_start + len(map_rows) + 2


# ---------------------------------------------------------------------------
# Sheet 2: Income Statement
# ---------------------------------------------------------------------------


def build_income_statement(
    ws, df_is: pd.DataFrame, cell_refs: dict[str, str], lay: Layout, flags: Flags
) -> None:
    """Build the Income Statement: quarterly actuals, then four forecast years.

    Year 1 revenue grows from the four quarters of the last actual year, one segment
    at a time. Later years grow from the year before.

    Total Costs equals the reported total operating expenses. It is shown as two
    lines (ex. SBC, and SBC), and there is no separate cost of revenue: HOOD's
    brokerage and transaction costs are part of operating expenses.

    Other Income in actuals is net income less operating income plus tax expense.
    """
    periods = [*df_is.columns, *FCST_YEARS]
    total_cols = LABEL_COL + len(periods)
    _start_statement(ws, f"{TICKER} Income Statement", list(df_is.columns), width=44)
    R = IS_ROW

    labels = [
        ("Txn Revenue", "  Transaction-based Revenue", False),
        ("NI Revenue", "  Net Interest Revenue", False),
        ("Other Revenue", "  Other Revenue", False),
        ("Total Revenue", "Total Revenue", True),
        ("Operating Expenses", "  Operating Expenses (ex. SBC)", False),
        ("SBC", "  Stock-Based Compensation", False),
        ("Total Costs", "Total Operating Expenses", True),
        ("Operating Income", "Operating Income", True),
        ("Other Income", "  Other Income", False),
        ("Pretax Income", "  Pre-Tax Income", False),
        ("Tax Provision", "  Tax Expense", False),
        ("Net Income", "Net Income", True),
        ("Diluted Shares", "  Diluted Shares (millions)", False),
        ("EPS", "  Diluted EPS ($)", False),
        ("Op Margin", "  Operating Margin", False),
        ("Net Margin", "  Net Margin", False),
        ("FCF Margin", "  FCF Margin (forecast only)", False),
        ("SBC Pct", "  SBC % Revenue", False),
        ("OpEx Pct", "  OpEx % Revenue (ex. SBC)", False),
        ("Tax Rate", "  Tax % Pre-Tax Income", False),
    ]
    for key, label, bold in labels:
        _row_label(ws, R[key], label, bold)
    for key in ("sep_top", "sep_costs", "sep_oi", "sep_ni", "sep_margin", "sep_ltm"):
        _separator(ws, R[key], total_cols)
    _section_header(ws, R["margin_header"], "Margin Analysis", total_cols)

    # ---- Actuals straight from the CSV ----
    for key, csv_label in {
        "Txn Revenue": "Transaction-based Revenue",
        "NI Revenue": "Net Interest Revenue",
        "Other Revenue": "Other Revenue",
        "Total Revenue": "Total Revenue",
        "SBC": "Stock-Based Compensation",
        "Tax Provision": "Tax Provision",
        "Net Income": "Net Income",
        "Diluted Shares": "Diluted Shares",
    }.items():
        if csv_label not in df_is.index:
            continue
        for period in df_is.columns:
            value = df_is.loc[csv_label, period]
            if pd.notna(value):
                _write_hist_cell(
                    ws,
                    f"{lay.inc[period]}{R[key]}",
                    value,
                    bold=key in ("Total Revenue", "Net Income"),
                    num_format=NUM_SHARES if key == "Diluted Shares" else NUM_CURRENCY,
                    flag=flags.get((csv_label, period)),
                )

    for period in df_is.columns:
        L = lay.inc[period]
        opex = df_is.loc["Operating Expenses", period]
        sbc = df_is.loc["Stock-Based Compensation", period]
        if pd.notna(opex) and pd.notna(sbc):
            _write_hist_cell(ws, f"{L}{R['Operating Expenses']}", opex - sbc)
        _write_hist_cell(
            ws,
            f"{L}{R['Other Income']}",
            f"={L}{R['Net Income']}-{L}{R['Operating Income']}+{L}{R['Tax Provision']}",
        )

    # ---- Forecast drivers ----
    for i, period in enumerate(FCST_YEARS, start=1):
        L, prev = lay.inc[period], lay.inc[prev_period(period)]

        def put(key: str, formula: str, **style) -> None:
            _write_fcst_cell(ws, f"{L}{R[key]}", formula, **style)

        for key, driver in (
            ("Txn Revenue", "txn"),
            ("NI Revenue", "ni"),
            ("Other Revenue", "other"),
        ):
            base = (
                f"SUM({lay.inc[BASE_QUARTERS[0]]}{R[key]}:{lay.inc[OPENING]}{R[key]})"
                if i == 1
                else f"{prev}{R[key]}"
            )
            put(key, f"={base}*(1+{cell_refs[f'{driver}_growth_y{i}']})")
        put(
            "Total Revenue",
            f"=SUM({L}{R['Txn Revenue']}:{L}{R['Other Revenue']})",
            bold=True,
            border=BORDER_BOTTOM_MED,
        )
        put("Operating Expenses", f"={L}{R['Total Revenue']}*{cell_refs[f'opex_pct_y{i}']}")
        put("SBC", f"={L}{R['Total Revenue']}*{cell_refs[f'sbc_pct_y{i}']}")
        put("Other Income", f"={cell_refs['other_income']}")
        put("Tax Provision", f"=MAX({L}{R['Pretax Income']},0)*{cell_refs[f'tax_rate_y{i}']}")
        put(
            "Net Income",
            f"={L}{R['Pretax Income']}-{L}{R['Tax Provision']}",
            bold=True,
            border=BORDER_BOTTOM_DOUBLE,
        )
        put("Diluted Shares", f"={cell_refs['shares_diluted']}", num_format=NUM_SHARES)
        put(
            "FCF Margin",
            f"={lay.cf_ref(period, 'FCF')}/{L}{R['Total Revenue']}",
            num_format=NUM_PCT,
        )
        growth_base = f"{L}{R['LTM Revenue']}" if i == 1 else f"{prev}{R['Total Revenue']}"
        put("Implied Growth", f"={L}{R['Total Revenue']}/{growth_base}-1", num_format=NUM_PCT)

    # ---- Rows with the same formula in actuals and forecast ----
    for period in periods:
        L = lay.inc[period]
        write = _writer(period)
        write(
            ws,
            f"{L}{R['Total Costs']}",
            f"={L}{R['Operating Expenses']}+{L}{R['SBC']}",
            bold=True,
            border=BORDER_BOTTOM_MED,
        )
        write(
            ws,
            f"{L}{R['Operating Income']}",
            f"={L}{R['Total Revenue']}-{L}{R['Total Costs']}",
            bold=True,
            border=BORDER_BOTTOM_MED,
        )
        write(ws, f"{L}{R['Pretax Income']}", f"={L}{R['Operating Income']}+{L}{R['Other Income']}")
        write(
            ws,
            f"{L}{R['EPS']}",
            f'=IF(ISNUMBER({L}{R["Diluted Shares"]}),{L}{R["Net Income"]}/{L}{R["Diluted Shares"]},"")',
            num_format=NUM_EPS,
        )
        for key, top, bottom in (
            ("Op Margin", "Operating Income", "Total Revenue"),
            ("Net Margin", "Net Income", "Total Revenue"),
            ("SBC Pct", "SBC", "Total Revenue"),
            ("OpEx Pct", "Operating Expenses", "Total Revenue"),
            ("Tax Rate", "Tax Provision", "Pretax Income"),
        ):
            write(ws, f"{L}{R[key]}", f"={L}{R[top]}/{L}{R[bottom]}", num_format=NUM_PCT)

    # ---- Year 1 revenue base ----
    _row_label(ws, R["LTM Revenue"], f"  Memo: FY{LAST_ACTUAL_YEAR} Revenue (base for year 1)")
    _row_label(ws, R["Implied Growth"], "  Memo: Total Revenue Growth %")
    _write_fcst_cell(
        ws,
        f"{lay.inc[FCST_YEARS[0]]}{R['LTM Revenue']}",
        f"=SUM({lay.inc[BASE_QUARTERS[0]]}{R['Total Revenue']}:"
        f"{lay.inc[OPENING]}{R['Total Revenue']})",
    )

    _footnotes(
        ws,
        R["Implied Growth"] + 2,
        [
            "Total Operating Expenses is the reported total. It already holds brokerage and transaction "
            "costs, so there is no cost of revenue line to subtract.",
            "Tax Expense is positive when it lowers net income. Q4 2024 is negative: a $369M deferred tax "
            "benefit from releasing most of the valuation allowance.",
            "Other Income in actuals = net income - operating income + tax expense.",
            "Q1 2023 SBC includes a $485M charge for the cancelled 2021 Founders Award.",
            *_flag_notes(flags, "estimated"),
        ],
    )


# ---------------------------------------------------------------------------
# Sheets 3 & 4: Balance Sheet and Cash Flow
# ---------------------------------------------------------------------------


def _write_hist_rows(
    ws, df: pd.DataFrame, rows: list, letters: dict[str, str], flags: Flags
) -> None:
    """Write row labels and actuals. rows is a list of (sheet_row, label, is_bold, csv_label)."""
    for sheet_row, label, is_bold, csv_label in rows:
        _row_label(ws, sheet_row, label, is_bold)
        if csv_label not in df.index:
            continue
        for period in df.columns:
            value = df.loc[csv_label, period]
            if pd.notna(value):
                _write_hist_cell(
                    ws,
                    f"{letters[period]}{sheet_row}",
                    value,
                    bold=is_bold,
                    flag=flags.get((csv_label, period)),
                )


def build_balance_sheet(
    ws, df_bs: pd.DataFrame, cell_refs: dict[str, str], lay: Layout, flags: Flags
) -> None:
    """Build the Balance Sheet: actuals, then four forecast years.

    Forecast:
      Cash              = prior cash + FCF, floored at the minimum balance
      Receivables       = annual revenue x recv_pct
      Payables          = annual revenue x pay_pct
      Net Other Assets  = prior + capex - D&A
      Securities Loaned = flat. Its matching assets sit in Net Other Assets.
      Corporate Debt    = prior + whatever is needed to hold the minimum cash balance
      Equity            = prior + net income + SBC. No buybacks or dividends.

    Each line comes from its own driver. None is solved to make the sheet balance, so
    Assets - Liabilities - Equity = 0 tests the cash flow statement against it.

    Interest does not depend on debt, which keeps the model free of circular links.
    """
    total_cols = LABEL_COL + len(df_bs.columns) + NUM_FCST_COLS
    _start_statement(ws, f"{TICKER} Balance Sheet", list(df_bs.columns), width=44)
    R = BS_ROW

    _write_hist_rows(
        ws,
        df_bs,
        [
            (R["Cash"], "Cash & Cash Equivalents", True, "Cash & Cash Equivalents"),
            (R["Restricted Cash"], "  Restricted Cash", False, "Restricted Cash"),
            (R["Receivables"], "  Receivables from Brokers", False, "Receivables"),
            (R["Net Other Assets"], "  Net Other Assets", False, ""),
            (R["Payables"], "  Accounts Payable & Accrued", False, "Payables"),
            (
                R["Securities Loaned"],
                "  Securities Loaned (customer collateral)",
                False,
                "Securities Loaned",
            ),
            (R["Corporate Debt"], "Corporate Debt", True, "Corporate Debt"),
            (R["Equity"], "Stockholders' Equity", True, "Stockholders' Equity"),
        ],
        lay.bal,
        flags,
    )

    assets = [R[k] for k in ("Cash", "Restricted Cash", "Receivables")]
    liabilities = [R[k] for k in ("Payables", "Securities Loaned", "Corporate Debt", "Equity")]

    for period in df_bs.columns:
        L = lay.bal[period]
        known = ",".join(f"{L}{r}" for r in assets + liabilities)
        _write_hist_cell(
            ws,
            f"{L}{R['Net Other Assets']}",
            f"=IF(COUNT({known})=7,SUM({L}{liabilities[0]}:{L}{liabilities[-1]})"
            f'-SUM({L}{assets[0]}:{L}{assets[-1]}),"")',
        )

    for period in FCST_YEARS:
        L, prev = lay.bal[period], lay.bal[prev_period(period)]
        rev = lay.is_ref(period, "Total Revenue")
        cash_raw = f"({prev}{R['Cash']}+{lay.cf_ref(period, 'FCF')})"
        min_cash = cell_refs["min_cash"]

        def put(key: str, formula: str, **style) -> None:
            _write_fcst_cell(ws, f"{L}{R[key]}", formula, **style)

        put("Cash", f"=MAX({cash_raw},{min_cash})", bold=True, border=BORDER_BOTTOM_MED)
        put("Restricted Cash", f"={prev}{R['Restricted Cash']}")
        put("Receivables", f"={rev}*{cell_refs['recv_pct']}")
        put(
            "Net Other Assets",
            f"={prev}{R['Net Other Assets']}"
            f"+{lay.cf_ref(period, 'Capex')}-{lay.cf_ref(period, 'DA')}",
        )
        put("Payables", f"={rev}*{cell_refs['pay_pct']}")
        put("Securities Loaned", f"={prev}{R['Securities Loaned']}")
        put(
            "Corporate Debt",
            f"={prev}{R['Corporate Debt']}+MAX(0,{min_cash}-{cash_raw})",
            bold=True,
            border=BORDER_BOTTOM_MED,
        )
        put(
            "Equity",
            f"={prev}{R['Equity']}+{lay.is_ref(period, 'Net Income')}+{lay.is_ref(period, 'SBC')}",
            bold=True,
            border=BORDER_BOTTOM_MED,
        )

    # ---- Balance check ----
    _separator(ws, R["sep_check"], total_cols)
    _section_header(ws, R["check_header"], "Balance Check (forecast)", total_cols)
    _row_label(ws, R["Total Assets"], "  Cash + Receivables + Net Other Assets")
    _row_label(ws, R["Total LE"], "  Liabilities + Equity")
    _row_label(ws, R["Check"], "Assets - Liabilities - Equity", True)
    for period in FCST_YEARS:
        L = lay.bal[period]
        _write_fcst_cell(
            ws, f"{L}{R['Total Assets']}", f"=SUM({L}{R['Cash']}:{L}{R['Net Other Assets']})"
        )
        _write_fcst_cell(ws, f"{L}{R['Total LE']}", f"=SUM({L}{R['Payables']}:{L}{R['Equity']})")
        _write_fcst_cell(
            ws,
            f"{L}{R['Check']}",
            f"=ROUND({L}{R['Total Assets']}-{L}{R['Total LE']},6)",
            bold=True,
            num_format=NUM_CHECK,
        )
    first, last = lay.bal[FCST_YEARS[0]], lay.bal[FCST_YEARS[-1]]
    _pass_fail_format(ws, f"{first}{R['Check']}:{last}{R['Check']}", f"{first}{R['Check']}")

    # ---- Credit metrics on trailing-twelve-month EBITDA ----
    _separator(ws, R["sep_credit"], total_cols)
    _section_header(ws, R["credit_header"], "Credit Metrics", total_cols)
    _row_label(ws, R["EBITDA"], "  Adj. EBITDA, trailing 12 months")
    _row_label(ws, R["Debt_EBITDA"], "  Corporate Debt / EBITDA")
    _row_label(ws, R["NetDebt_EBITDA"], "  Net Debt / EBITDA (negative = net cash)")

    for period in [*df_bs.columns, *FCST_YEARS]:
        L = lay.bal[period]
        if period in FCST_YEARS:
            window = [period]
        else:
            window = trailing_year(period)
            if not all(q in lay.inc and q in lay.cash for q in window):
                continue
        write = _writer(period)
        write(
            ws,
            f"{L}{R['EBITDA']}",
            f"={lay.is_sum(window, 'Operating Income')}+{lay.is_sum(window, 'SBC')}"
            f"+{lay.cf_sum(window, 'DA')}",
        )
        write(
            ws,
            f"{L}{R['Debt_EBITDA']}",
            f"={L}{R['Corporate Debt']}/{L}{R['EBITDA']}",
            num_format=NUM_MULT,
        )
        write(
            ws,
            f"{L}{R['NetDebt_EBITDA']}",
            f"=({L}{R['Corporate Debt']}-{L}{R['Cash']})/{L}{R['EBITDA']}",
            num_format=NUM_MULT,
        )

    _footnotes(
        ws,
        R["note"],
        [
            "Net Other Assets is everything else on the reported balance sheet, net: segregated cash, user "
            "receivables, securities borrowed and fixed assets, less user payables and other liabilities. "
            "It is a residual in actuals. In the forecast it moves only with capex - D&A.",
            "Adj. EBITDA = operating income + SBC + D&A. Actuals use four quarters, so they compare with the "
            "annual forecast. Blank where fewer than four quarters of D&A are in the data.",
            "Corporate Debt is the Credit Card Funding Trust balance. There were no borrowings on the revolving "
            "credit facilities at year end. The line draws only if cash would fall below the minimum.",
            "Securities Loaned is cash collateral owed back to borrowers of customer stock. It is not "
            "corporate debt and is not in net debt.",
            *_flag_notes(flags, "forward_filled"),
        ],
    )


def build_cash_flow(
    ws, df_cf: pd.DataFrame, cell_refs: dict[str, str], lay: Layout, flags: Flags
) -> None:
    """Build the Cash Flow sheet: actuals, then four forecast years.

    Forecast CFO = net income + SBC + D&A + change in receivables and payables.
    FCF = CFO - capex. The roll-forward takes opening cash plus FCF plus net borrowing
    to an ending balance, which must equal cash on the Balance Sheet.

    Historical CFO is reported CFO. For a broker that includes customer cash and
    securities lending, so it swings by billions and is not comparable to the forecast.
    """
    total_cols = LABEL_COL + len(df_cf.columns) + NUM_FCST_COLS
    _start_statement(ws, f"{TICKER} Cash Flow Statement", list(df_cf.columns), width=44)
    R = CF_ROW

    _write_hist_rows(
        ws,
        df_cf,
        [
            (R["Net Income"], "  Net Income", False, "Net Income"),
            (R["SBC"], "  Stock-Based Compensation", False, "Stock-Based Compensation"),
            (R["DA"], "  Depreciation & Amortization", False, "Depreciation & Amortization"),
            (R["WC"], "  Change in Receivables & Payables", False, ""),
            (R["CFO"], "Cash from Operations", True, "Cash from Operations"),
            (R["Capex"], "  Capital Expenditures", False, "Capital Expenditures"),
            (R["FCF"], "Free Cash Flow", True, "Free Cash Flow"),
        ],
        lay.cash,
        flags,
    )

    for period in FCST_YEARS:
        L, prev = lay.cash[period], prev_period(period)
        rev = lay.is_ref(period, "Total Revenue")

        def put(key: str, formula: str, **style) -> None:
            _write_fcst_cell(ws, f"{L}{R[key]}", formula, **style)

        put("Net Income", f"={lay.is_ref(period, 'Net Income')}")
        put("SBC", f"={lay.is_ref(period, 'SBC')}")
        put("DA", f"={rev}*{cell_refs['da_pct']}")
        put(
            "WC",
            f"=({lay.bs_ref(period, 'Payables')}-{lay.bs_ref(prev, 'Payables')})"
            f"-({lay.bs_ref(period, 'Receivables')}-{lay.bs_ref(prev, 'Receivables')})",
        )
        put("CFO", f"=SUM({L}{R['Net Income']}:{L}{R['WC']})", bold=True, border=BORDER_BOTTOM_MED)
        put("Capex", f"={rev}*{cell_refs['capex_pct']}")
        put("FCF", f"={L}{R['CFO']}-{L}{R['Capex']}", bold=True, border=BORDER_BOTTOM_MED)

    # ---- Cash roll-forward ----
    _separator(ws, R["sep_bridge"], total_cols)
    _section_header(ws, R["bridge_header"], "Cash Roll-Forward", total_cols)
    _row_label(ws, R["Begin Cash"], "  Beginning Cash (Balance Sheet)")
    _row_label(ws, R["Net Borrowing"], "  Net Borrowing (change in Corporate Debt)")
    _row_label(ws, R["End Cash"], "  Ending Cash (beginning + FCF + borrowing)")
    _row_label(ws, R["Bridge Check"], "Balance Sheet Cash - Ending Cash", True)

    for period in [*df_cf.columns, *FCST_YEARS]:
        L, prev = lay.cash[period], prev_period(period)
        if prev not in lay.bal or period not in lay.bal:
            continue
        write = _writer(period)
        debt, prev_debt = lay.bs_ref(period, "Corporate Debt"), lay.bs_ref(prev, "Corporate Debt")
        write(ws, f"{L}{R['Begin Cash']}", f"={lay.bs_ref(prev, 'Cash')}")
        write(
            ws,
            f"{L}{R['Net Borrowing']}",
            f'=IF(COUNT({debt},{prev_debt})=2,{debt}-{prev_debt},"")',
        )
        write(
            ws,
            f"{L}{R['End Cash']}",
            f"=SUM({L}{R['Begin Cash']},{L}{R['FCF']},{L}{R['Net Borrowing']})",
        )
        write(
            ws,
            f"{L}{R['Bridge Check']}",
            f"=ROUND({lay.bs_ref(period, 'Cash')}-{L}{R['End Cash']},6)",
            bold=True,
            border=BORDER_BOTTOM_DOUBLE,
            num_format=NUM_CHECK if period in FCST_YEARS else NUM_CURRENCY,
        )

    first, last = lay.cash[FCST_YEARS[0]], lay.cash[FCST_YEARS[-1]]
    _pass_fail_format(
        ws, f"{first}{R['Bridge Check']}:{last}{R['Bridge Check']}", f"{first}{R['Bridge Check']}"
    )

    _footnotes(
        ws,
        R["note"],
        [
            "ACTUALS AND FORECAST ARE NOT COMPARABLE. Reported CFO includes customer cash, segregated cash and "
            "securities lending, which swing by billions in a quarter. Forecast CFO is corporate only.",
            "The last row is zero in the forecast. In actuals it is everything the model does not track: "
            "customer balances, buybacks, acquisitions and investments.",
            "Historical capex is purchases of property, software and equipment. It excludes capitalized "
            "internally developed software ($39M in FY2025).",
        ],
    )


# ---------------------------------------------------------------------------
# Sheet 5: Valuation
# ---------------------------------------------------------------------------


def build_valuation(ws, cell_refs: dict[str, str], lay: Layout) -> None:
    """Build the Valuation sheet: DCF two ways, exit multiples, WACC x growth grid.

    DCF. FCF is discounted to the valuation date. Terminal value is Gordon growth on
    the last forecast year, with D&A set equal to capex: a company cannot depreciate
    more than it invests forever. It is shown twice:
      SBC added back    the headline. Generous, because paying staff in stock is free here.
      SBC as a cost     FCF less SBC in every year.

    Exit multiples. The multiple gives an enterprise value at the end of year 4. That
    is discounted four full years, and the FCF earned in between is added, so both
    methods value the same cash from the same date.

    Equity = enterprise value - corporate debt + cash at the valuation date.
    """
    R = VAL_ROW
    last_col = 6
    for letter, width in zip("ABCDEF", (46, 22, 22, 18, 18, 20)):
        ws.column_dimensions[letter].width = width

    wacc, tgr, shares = cell_refs["wacc"], cell_refs["terminal_growth"], cell_refs["shares_diluted"]
    mid_year = cell_refs["mid_year"]
    last_year = FCST_YEARS[-1]
    cols = {period: cl(2 + i) for i, period in enumerate(FCST_YEARS)}  # B..E
    end = cols[last_year]
    net_debt = f"={lay.bs_ref(OPENING, 'Corporate Debt')}-{lay.bs_ref(OPENING, 'Cash')}"

    def put(
        ref: str, formula: str | date, bold: bool = False, num_format: str = NUM_CURRENCY
    ) -> None:
        _write_fcst_cell(
            ws,
            ref,
            formula,
            bold=bold,
            num_format=num_format,
            border=BORDER_BOTTOM_MED if bold else None,
        )

    def header(row: int, labels: list[str]) -> None:
        for ci, label in enumerate(labels, start=1):
            style_cell(
                ws.cell(row=row, column=ci),
                label,
                font=FONT_HDR,
                fill=FILL_HEADER,
                alignment=Alignment(horizontal="left" if ci == 1 else "center"),
            )

    def note(row: int, text: str) -> None:
        style_cell(
            ws.cell(row=row, column=4),
            text,
            font=FONT_NOTE,
            alignment=Alignment(horizontal="left", vertical="center", indent=1),
        )

    _apply_title_row(ws, f"{TICKER} Valuation", last_col)
    style_cell(
        ws["A2"],
        "$ in millions except per share. Inputs are on the Assumptions sheet. "
        "Illustrative only, not investment advice.",
        font=FONT_NOTE,
    )
    _row_label(ws, R["date"], "Valuation Date", True)
    put(f"B{R['date']}", VALUATION_DATE, bold=True, num_format="mm/dd/yyyy")

    # ---- Section 1: DCF ----
    _section_header(ws, R["sec_dcf"], "1. Discounted Cash Flow", last_col)
    header(R["hdr_dcf"], ["", *FCST_YEARS, "Terminal Year"])
    for key, label in (
        ("FCF", "Free Cash Flow (SBC added back)"),
        ("FCF ex SBC", "Free Cash Flow (SBC as a cost)"),
        ("Period", "  Discount Period (years)"),
        ("Factor", "  Discount Factor"),
        ("PV FCF", "  PV of FCF (SBC added back)"),
        ("PV FCF ex SBC", "  PV of FCF (SBC as a cost)"),
    ):
        _row_label(ws, R[key], label)

    for i, (period, L) in enumerate(cols.items()):
        put(f"{L}{R['FCF']}", f"={lay.cf_ref(period, 'FCF')}")
        put(f"{L}{R['FCF ex SBC']}", f"={L}{R['FCF']}-{lay.is_ref(period, 'SBC')}")
        put(f"{L}{R['Period']}", f"={i + 1}-0.5*{mid_year}", num_format="0.0")
        put(f"{L}{R['Factor']}", f"=1/(1+{wacc})^{L}{R['Period']}", num_format="0.000")
        put(f"{L}{R['PV FCF']}", f"={L}{R['FCF']}*{L}{R['Factor']}")
        put(f"{L}{R['PV FCF ex SBC']}", f"={L}{R['FCF ex SBC']}*{L}{R['Factor']}")

    excess_da = f"({lay.cf_ref(last_year, 'DA')}-{lay.cf_ref(last_year, 'Capex')})"
    for key in ("FCF", "FCF ex SBC"):
        put(f"F{R[key]}", f"=({end}{R[key]}-{excess_da})*(1+{tgr})")
    _separator(ws, R["sep"], last_col)

    header(R["hdr_ev"], ["", "SBC added back (headline)", "SBC as a cost", "Notes", "", ""])
    for key, label, bold in (
        ("Sum PV", "Sum of PV of FCF", False),
        ("TV", "Terminal Value", False),
        ("PV TV", "PV of Terminal Value", False),
        ("EV", "Enterprise Value", True),
        ("TV Share", "  Terminal Value % of Enterprise Value", False),
        ("Net Debt", "  Net Debt (corporate debt - cash)", False),
        ("Equity", "Equity Value", True),
        ("Price", "DCF Value per Share ($)", True),
    ):
        _row_label(ws, R[key], label, bold)

    for L, fcf, pv in (("B", "FCF", "PV FCF"), ("C", "FCF ex SBC", "PV FCF ex SBC")):
        put(f"{L}{R['Sum PV']}", f"=SUM(B{R[pv]}:{end}{R[pv]})")
        put(f"{L}{R['TV']}", f"=F{R[fcf]}/({wacc}-{tgr})")
        put(f"{L}{R['PV TV']}", f"={L}{R['TV']}*{end}{R['Factor']}")
        put(f"{L}{R['EV']}", f"={L}{R['Sum PV']}+{L}{R['PV TV']}", bold=True)
        put(f"{L}{R['TV Share']}", f"={L}{R['PV TV']}/{L}{R['EV']}", num_format=NUM_PCT)
        put(f"{L}{R['Net Debt']}", net_debt)
        put(f"{L}{R['Equity']}", f"={L}{R['EV']}-{L}{R['Net Debt']}", bold=True)
        put(f"{L}{R['Price']}", f"={L}{R['Equity']}/{shares}", bold=True, num_format=NUM_EPS)

    note(R["Sum PV"], "Discounted to the valuation date above.")
    note(R["TV"], "Terminal FCF / (WACC - growth). Terminal D&A = capex.")
    note(R["PV TV"], "Discounted like the last year of FCF, mid-year included.")
    note(R["TV Share"], "How much of the value sits beyond the forecast.")
    note(R["Net Debt"], "Excludes securities loaned (customer collateral).")
    note(R["Price"], "The headline is the generous one: it treats SBC as free.")

    # ---- Section 2: Exit multiples ----
    _section_header(
        ws,
        R["sec_exit"],
        f"2. Exit Multiples on {last_year}, Discounted to the Valuation Date",
        last_col,
    )
    header(R["hdr_exit"], ["", "EV / EBITDA", "EV / Revenue", "Notes", "", ""])
    for key, label, bold in (
        ("Exit Metric", f"{last_year} Metric (Adj. EBITDA, Revenue)", False),
        ("Exit Multiple", "Exit Multiple", False),
        ("Exit EV", f"Enterprise Value at 12/31/{last_year[2:6]}", False),
        ("Exit Factor", "  Discount Factor (4 years)", False),
        ("PV Exit EV", "PV of Exit Enterprise Value", False),
        ("Exit PV FCF", "  + PV of Interim FCF (SBC added back)", False),
        ("Exit EV Today", "Enterprise Value Today", True),
        ("Exit Net Debt", "  Net Debt (corporate debt - cash)", False),
        ("Exit Equity", "Equity Value (exit multiple)", True),
        ("Exit Price", "Exit Multiple Value per Share ($)", True),
    ):
        _row_label(ws, R[key], label, bold)

    for L, metric, multiple in (
        ("B", lay.bs_ref(last_year, "EBITDA"), cell_refs["exit_ebitda_mult"]),
        ("C", lay.is_ref(last_year, "Total Revenue"), cell_refs["exit_rev_mult"]),
    ):
        put(f"{L}{R['Exit Metric']}", f"={metric}")
        put(f"{L}{R['Exit Multiple']}", f"={multiple}", num_format=NUM_MULT)
        put(f"{L}{R['Exit EV']}", f"={L}{R['Exit Metric']}*{L}{R['Exit Multiple']}")
        put(f"{L}{R['Exit Factor']}", f"=1/(1+{wacc})^{NUM_FCST_COLS}", num_format="0.000")
        put(f"{L}{R['PV Exit EV']}", f"={L}{R['Exit EV']}*{L}{R['Exit Factor']}")
        put(f"{L}{R['Exit PV FCF']}", f"=B{R['Sum PV']}")
        put(f"{L}{R['Exit EV Today']}", f"={L}{R['PV Exit EV']}+{L}{R['Exit PV FCF']}", bold=True)
        put(f"{L}{R['Exit Net Debt']}", net_debt)
        put(
            f"{L}{R['Exit Equity']}", f"={L}{R['Exit EV Today']}-{L}{R['Exit Net Debt']}", bold=True
        )
        put(
            f"{L}{R['Exit Price']}",
            f"={L}{R['Exit Equity']}/{shares}",
            bold=True,
            num_format=NUM_EPS,
        )

    note(R["Exit Metric"], "Adj. EBITDA adds SBC back, like the headline DCF.")
    note(R["Exit Factor"], "The exit is at year end, so no mid-year shift.")
    note(R["Exit PV FCF"], "Cash earned before the exit belongs to the owner too.")

    # ---- Section 3: Summary ----
    _section_header(ws, R["sec_summary"], "3. Value per Share Summary", last_col)
    header(R["hdr_summary"], ["Method", "$ per share", "", "", "", ""])
    for key, label, source in (
        ("Sum DCF", "DCF, SBC added back (headline)", f"=B{R['Price']}"),
        ("Sum DCF ex SBC", "DCF, SBC as a cost", f"=C{R['Price']}"),
        ("Sum EBITDA", "Exit EV / EBITDA", f"=B{R['Exit Price']}"),
        ("Sum Revenue", "Exit EV / Revenue", f"=C{R['Exit Price']}"),
    ):
        _row_label(ws, R[key], label)
        put(f"B{R[key]}", source, bold=True, num_format=NUM_EPS)
    _footnotes(
        ws,
        R["note"],
        [
            "The share count is held at the Q4 2025 diluted average. New shares from SBC are not modeled."
        ],
    )

    # ---- Section 4: WACC x terminal growth ----
    _section_header(
        ws,
        R["sec_grid"],
        "4. DCF Value per Share: WACC x Terminal Growth (SBC added back)",
        last_col,
    )
    _footnotes(
        ws,
        R["grid_note"],
        [
            "The center cell is the model's own case and equals the headline DCF. Axis steps are the yellow cells."
        ],
    )
    step_row, axis_row = R["grid_hdr"] - 1, R["grid_hdr"]
    _row_label(ws, step_row, "  Axis steps: WACC, terminal growth")
    for L, step in (("B", 0.01), ("C", 0.005)):
        _step_cell(ws, f"{L}{step_row}", step)
    _write_axes(
        ws, axis_row, "WACC (down) / growth (across)", wacc, f"$B${step_row}", tgr, f"$C${step_row}"
    )

    tail = f"($B${R['FCF']}:${end}${R['FCF']}/(1+$A{{r}})^$B${R['Period']}:${end}${R['Period']})"
    for r in range(axis_row + 1, axis_row + 6):
        for ci in range(2, 7):
            L, w, g = cl(ci), f"$A{r}", f"{cl(ci)}${axis_row}"
            terminal = (
                f"(${end}${R['FCF']}-{excess_da})*(1+{g})/({w}-{g})/(1+{w})^${end}${R['Period']}"
            )
            put(
                f"{L}{r}",
                f"=IF({w}>{g},(SUMPRODUCT({tail.format(r=r)})+{terminal}"
                f'-$B${R["Net Debt"]})/{shares},"n/a")',
                num_format=NUM_EPS,
            )
    _finish_table(ws, axis_row)


# ---------------------------------------------------------------------------
# Sheet 6: Sensitivity Analysis
# ---------------------------------------------------------------------------


def _step_cell(ws, ref: str, step: float) -> None:
    """An editable axis step."""
    style_cell(
        ws[ref],
        step,
        font=FONT_INPUT,
        fill=FILL_YELLOW,
        num_format=NUM_PCT,
        alignment=Alignment(horizontal="center"),
    )


def _write_axes(
    ws, axis_row: int, corner: str, row_base: str, row_step: str, col_base: str, col_step: str
) -> None:
    """Write both axes of a 5x5 table as base +/- steps, so the center is always the model's case."""
    style_cell(
        ws.cell(row=axis_row, column=1),
        corner,
        font=FONT_HDR,
        fill=FILL_HEADER,
        alignment=Alignment(horizontal="center"),
    )
    for i, offset in enumerate((-2, -1, 0, 1, 2)):
        for cell, base, step in (
            (ws.cell(row=axis_row + 1 + i, column=1), row_base, row_step),
            (ws.cell(row=axis_row, column=2 + i), col_base, col_step),
        ):
            style_cell(
                cell,
                f"={base}{offset:+d}*{step}" if offset else f"={base}",
                font=FONT_HDR,
                fill=FILL_HEADER,
                num_format=NUM_PCT,
                alignment=Alignment(horizontal="center"),
            )


def _finish_table(ws, axis_row: int) -> None:
    """Color scale over the 5x5 body, and a box around the center cell."""
    ws.conditional_formatting.add(
        f"B{axis_row + 1}:F{axis_row + 5}",
        ColorScaleRule(
            start_type="min",
            start_color="FFC7CE",
            mid_type="percentile",
            mid_value=50,
            mid_color="FFEB9C",
            end_type="max",
            end_color="C6EFCE",
        ),
    )
    center = ws.cell(row=axis_row + 3, column=4)
    center.font = FONT_BOLD
    center.border = Border(top=_THICK, bottom=_THICK, left=_THICK, right=_THICK)


def build_sensitivity(ws, cell_refs: dict[str, str], lay: Layout) -> None:
    """Build three 5x5 tables for the first forecast year.

      1. FCF            transaction growth x OpEx %
      2. Net income     transaction growth x OpEx %
      3. Total revenue  net interest growth x transaction growth

    Each axis is the scenario's own assumption +/- steps, so the boxed center cell
    equals the statement sheets in every scenario. Table 1 includes working capital.
    """
    year1 = FCST_YEARS[0]
    for letter, width in zip("ABCDEF", (50, 15, 15, 15, 15, 15)):
        ws.column_dimensions[letter].width = width

    _apply_title_row(ws, f"{TICKER} Sensitivity Analysis, {year1}", 6)
    style_cell(
        ws["A2"],
        "$ in millions. The boxed center cell is the model's own case. "
        "Everything not on an axis stays at its assumption.",
        font=FONT_NOTE,
    )
    style_cell(
        ws["A3"], "Axis steps: transaction growth, OpEx %, net interest growth", font=FONT_NOTE
    )
    for ref, step in (("B3", 0.10), ("C3", 0.05), ("D3", 0.10)):
        _step_cell(ws, ref, step)

    def fy_sum(row: str) -> str:
        return (
            f"SUM('Income Statement'!{lay.inc[BASE_QUARTERS[0]]}{IS_ROW[row]}"
            f":{lay.inc[OPENING]}{IS_ROW[row]})"
        )

    txn, opex, nii = (cell_refs[k] for k in ("txn_growth_y1", "opex_pct_y1", "ni_growth_y1"))
    other_rev = lay.is_ref(year1, "Other Revenue")
    sbc = cell_refs["sbc_pct_y1"]

    def revenue(txn_growth: str) -> str:
        return (
            f"({fy_sum('Txn Revenue')}*(1+{txn_growth})"
            f"+{lay.is_ref(year1, 'NI Revenue')}+{other_rev})"
        )

    def net_income(rev: str, opex_pct: str) -> str:
        pretax = f"({rev}*(1-{opex_pct}-{sbc})+{cell_refs['other_income']})"
        return f"({pretax}-MAX({pretax},0)*{cell_refs['tax_rate_y1']})"

    def fcf(rev: str, opex_pct: str) -> str:
        opening_wc = f"({lay.bs_ref(OPENING, 'Payables')}-{lay.bs_ref(OPENING, 'Receivables')})"
        return (
            f"{net_income(rev, opex_pct)}"
            f"+{rev}*({sbc}+{cell_refs['da_pct']}-{cell_refs['capex_pct']})"
            f"+{rev}*({cell_refs['pay_pct']}-{cell_refs['recv_pct']})-{opening_wc}"
        )

    tables = [
        (
            "FCF",
            "Free Cash Flow",
            "Transaction growth (down) / OpEx % (across)",
            (txn, "$B$3"),
            (opex, "$C$3"),
            lambda r, c: fcf(revenue(r), c),
        ),
        (
            "Net Income",
            "Net Income",
            "Transaction growth (down) / OpEx % (across)",
            (txn, "$B$3"),
            (opex, "$C$3"),
            lambda r, c: net_income(revenue(r), c),
        ),
        (
            "Total Revenue",
            "Total Revenue",
            "Net interest growth (down) / transaction growth (across)",
            (nii, "$D$3"),
            (txn, "$B$3"),
            lambda r, c: (
                f"{fy_sum('Txn Revenue')}*(1+{c})+{fy_sum('NI Revenue')}*(1+{r})+{other_rev}"
            ),
        ),
    ]
    for key, title, axes, row_axis, col_axis, formula in tables:
        axis_row = SENS_ROW[key]
        _section_header(ws, axis_row - 2, f"{year1} {title}", 6)
        style_cell(ws.cell(row=axis_row - 1, column=1), axes, font=FONT_NOTE)
        _write_axes(ws, axis_row, "", *row_axis, *col_axis)
        for r in range(axis_row + 1, axis_row + 6):
            for ci in range(2, 7):
                _write_fcst_cell(
                    ws, f"{cl(ci)}{r}", "=" + formula(f"$A{r}", f"{cl(ci)}${axis_row}")
                )
        _finish_table(ws, axis_row)


# ---------------------------------------------------------------------------
# Model Integrity Checks (appended to the Assumptions sheet)
# ---------------------------------------------------------------------------

CHECKS_TITLE = "Integrity Checks (all four forecast years, every value should be 0)"


def build_checks_section(ws, start_row: int, lay: Layout) -> None:
    """Append live checks below the assumptions.

    Each one compares two figures that reach their cell by different routes. None is
    true by construction.
    """
    _apply_title_row(ws, CHECKS_TITLE, 4, row=start_row)
    for ci, label in enumerate(["Check", "Value", "Status"], start=1):
        style_cell(
            ws.cell(row=start_row + 1, column=ci),
            label,
            font=FONT_HDR,
            fill=FILL_HEADER,
            alignment=Alignment(horizontal="left" if ci == 1 else "center"),
        )

    def worst(parts: list[str]) -> str:
        return "=MAX(" + ",".join(f"ABS({p})" for p in parts) + ")"

    final = FCST_YEARS[-1]
    grid = VAL_ROW["grid_hdr"] + 3
    sens = {key: f"'Sensitivity Analysis'!D{row + 3}" for key, row in SENS_ROW.items()}
    year1 = FCST_YEARS[0]
    checks = [
        (
            "Balance sheet balances: assets = liabilities + equity",
            worst([lay.bs_ref(y, "Check") for y in FCST_YEARS]),
        ),
        (
            "Balance Sheet cash = Cash Flow ending cash",
            worst([lay.cf_ref(y, "Bridge Check") for y in FCST_YEARS]),
        ),
        (
            "Net income = revenue - costs + other income - tax",
            worst(
                [
                    f"{lay.is_ref(y, 'Net Income')}-({lay.is_ref(y, 'Txn Revenue')}+{lay.is_ref(y, 'NI Revenue')}"
                    f"+{lay.is_ref(y, 'Other Revenue')}-{lay.is_ref(y, 'Operating Expenses')}"
                    f"-{lay.is_ref(y, 'SBC')}+{lay.is_ref(y, 'Other Income')}-{lay.is_ref(y, 'Tax Provision')})"
                    for y in FCST_YEARS
                ]
            ),
        ),
        (
            "Equity change over 4 years = net income + SBC",
            f"=ABS({lay.bs_ref(final, 'Equity')}-{lay.bs_ref(OPENING, 'Equity')}"
            f"-{lay.is_sum(FCST_YEARS, 'Net Income')}-{lay.is_sum(FCST_YEARS, 'SBC')})",
        ),
        (
            f"FY{LAST_ACTUAL_YEAR} segments add up to reported total revenue",
            worst(
                [
                    f"{lay.is_ref(q, 'Total Revenue')}-{lay.is_ref(q, 'Txn Revenue')}"
                    f"-{lay.is_ref(q, 'NI Revenue')}-{lay.is_ref(q, 'Other Revenue')}"
                    for q in BASE_QUARTERS
                ]
            ),
        ),
        (
            "Headline DCF = center of the WACC x growth grid",
            f"=ABS(Valuation!B{VAL_ROW['Price']}-Valuation!D{grid})",
        ),
        (
            "Sensitivity centers = FCF, net income and revenue on the statements",
            worst(
                [
                    f"{sens['FCF']}-{lay.cf_ref(year1, 'FCF')}",
                    f"{sens['Net Income']}-{lay.is_ref(year1, 'Net Income')}",
                    f"{sens['Total Revenue']}-{lay.is_ref(year1, 'Total Revenue')}",
                ]
            ),
        ),
    ]
    for r, (label, formula) in enumerate(checks, start=start_row + 2):
        style_cell(ws.cell(row=r, column=1), label, font=FONT_FORMULA)
        style_cell(
            ws.cell(row=r, column=2),
            formula,
            font=FONT_BOLD,
            num_format=NUM_CHECK,
            alignment=Alignment(horizontal="center"),
        )
        style_cell(
            ws.cell(row=r, column=3),
            f'=IF(B{r}<0.01,"PASS","FAIL")',
            font=FONT_BOLD,
            alignment=Alignment(horizontal="center"),
        )
    first, last = start_row + 2, start_row + 1 + len(checks)
    _pass_fail_format(ws, f"B{first}:C{last}", f"$B{first}")


# ---------------------------------------------------------------------------
# Sheet 7: Model Guide
# ---------------------------------------------------------------------------


def build_model_guide(ws, cell_refs: dict[str, str], lay: Layout) -> None:
    """Build the Model Guide: headline results, navigation, key inputs, limitations.

    Every number on this sheet is a link, so it cannot drift from the model.
    """
    for letter, width in zip("ABCDEF", (44, 17, 17, 17, 17, 17)):
        ws.column_dimensions[letter].width = width
    _apply_title_row(ws, f"{TICKER} Model Guide", 6)

    def header(row: int, labels: list[str]) -> None:
        for ci in range(1, 7):
            label = labels[ci - 1] if ci <= len(labels) else ""
            style_cell(
                ws.cell(row=row, column=ci),
                label,
                font=FONT_HDR,
                fill=FILL_HEADER,
                alignment=Alignment(horizontal="left" if ci == 1 else "center"),
            )

    row = 3
    _section_header(ws, row, "Headline Results ($ in millions)", 6)
    header(row + 1, ["", f"FY{LAST_ACTUAL_YEAR}A", *FCST_YEARS])
    row += 2
    for label, sheet, key in (
        ("Total Revenue", "inc", "Total Revenue"),
        ("Operating Income", "inc", "Operating Income"),
        ("Net Income", "inc", "Net Income"),
        ("Free Cash Flow *", "cash", "FCF"),
    ):
        one, many = (lay.is_ref, lay.is_sum) if sheet == "inc" else (lay.cf_ref, lay.cf_sum)
        _row_label(ws, row, label)
        _write_hist_cell(ws, f"B{row}", f"={many(BASE_QUARTERS, key)}")
        for i, period in enumerate(FCST_YEARS):
            _write_fcst_cell(ws, f"{cl(3 + i)}{row}", f"={one(period, key)}")
        row += 1
    _footnotes(
        ws,
        row,
        [
            f"* FY{LAST_ACTUAL_YEAR} FCF includes customer cash and securities lending. "
            "Forecast FCF is corporate only. Do not compare them."
        ],
    )

    row += 2
    header(row, ["Value per Share ($)"])
    for label, key in (
        ("DCF, SBC added back (headline)", "Sum DCF"),
        ("DCF, SBC as a cost", "Sum DCF ex SBC"),
        ("Exit EV / EBITDA, discounted", "Sum EBITDA"),
        ("Exit EV / Revenue, discounted", "Sum Revenue"),
    ):
        row += 1
        _row_label(ws, row, label)
        _write_fcst_cell(ws, f"B{row}", f"=Valuation!B{VAL_ROW[key]}", num_format=NUM_EPS)

    row += 2
    _section_header(ws, row, "Sheets", 6)
    for name, purpose in (
        (
            "Assumptions",
            "Every input, with the last actual year beside it. Integrity checks at the bottom.",
        ),
        ("Income Statement", "Quarterly actuals, then four forecast years by revenue segment."),
        ("Balance Sheet", "Actuals and forecast, with a balance check that is not a plug."),
        ("Cash Flow", "CFO = net income + SBC + D&A + working capital. FCF = CFO - capex."),
        ("Valuation", "DCF two ways, exit multiples, WACC x terminal growth grid."),
        ("Sensitivity Analysis", "Year 1 FCF, net income and revenue tables."),
    ):
        row += 1
        style_cell(
            ws.cell(row=row, column=1),
            name,
            font=FONT_BOLD,
            alignment=Alignment(horizontal="left", indent=1),
        )
        style_cell(ws.cell(row=row, column=2), purpose, font=FONT_FORMULA)

    row += 2
    _section_header(ws, row, "Limitations", 6)
    for text in (
        "Growth rates, margins, WACC and multiples are judgment. They are not guidance or consensus.",
        "The share count is static. Dilution from SBC, buybacks and dividends are not modeled.",
        "The terminal value is most of the DCF. See its share on the Valuation sheet.",
        "Tax is a flat 21% with no credit for net operating losses.",
        "Securities loaned and customer balances are held flat. Net interest revenue is not tied to them.",
        "Other income is flat, so the cash the model builds up earns nothing extra.",
        "Adj. EBITDA adds SBC back. It is not a GAAP measure.",
        "Shaded orange cells are estimates or carried-forward balances, not reported figures.",
    ):
        row += 1
        style_cell(
            ws.cell(row=row, column=1),
            text,
            font=FONT_FORMULA,
            alignment=Alignment(horizontal="left", indent=1),
        )


# ---------------------------------------------------------------------------
# Input checks
# ---------------------------------------------------------------------------

_REQUIRED_ROWS = {
    "Income Statement": [
        "Transaction-based Revenue",
        "Net Interest Revenue",
        "Other Revenue",
        "Total Revenue",
        "Operating Expenses",
        "Stock-Based Compensation",
        "Tax Provision",
        "Net Income",
    ],
    "Balance Sheet": [
        "Cash & Cash Equivalents",
        "Restricted Cash",
        "Receivables",
        "Payables",
        "Securities Loaned",
        "Corporate Debt",
        "Stockholders' Equity",
    ],
    "Cash Flow": [
        "Depreciation & Amortization",
        "Cash from Operations",
        "Capital Expenditures",
        "Free Cash Flow",
    ],
}


def _validate_csv(frames: dict[str, pd.DataFrame]) -> None:
    """Stop early if a row or a number the forecast starts from is missing.

    The forecast needs all four quarters of the last actual year and a complete
    opening balance sheet. A blank there would read as zero in Excel.
    """
    for name, df in frames.items():
        missing_rows = [r for r in _REQUIRED_ROWS[name] if r not in df.index]
        if missing_rows:
            raise ValueError(f"{name} CSV is missing rows {missing_rows}. Re-run make transform.")
        needed = [OPENING] if name == "Balance Sheet" else BASE_QUARTERS
        missing_periods = [p for p in needed if p not in df.columns]
        if missing_periods:
            raise ValueError(
                f"{name} CSV has no {missing_periods}. The forecast starts from "
                f"FY{LAST_ACTUAL_YEAR}, so all of it must be in the data."
            )
        blank = [f"{r} {p}" for r in _REQUIRED_ROWS[name] for p in needed if pd.isna(df.loc[r, p])]
        if blank:
            raise ValueError(
                f"{name} CSV has blanks the model starts from: {blank}. "
                "Fill them in from the filing, then re-run with --skip-extract."
            )


def _load_manifest(frames: dict[str, pd.DataFrame]) -> Flags:
    """Check the CSVs against manifest.json and return the cells it marks as filled in."""
    path = DATA_DIR / "manifest.json"
    if not path.exists():
        logger.warning("  manifest.json not found. Estimated cells cannot be marked.")
        return {}
    statements = json.loads(path.read_text()).get("statements", {})
    flags: Flags = {}
    for key, name in (("IS", "Income Statement"), ("BS", "Balance Sheet"), ("CF", "Cash Flow")):
        entry = statements.get(key, {})
        if entry.get("periods") != list(frames[name].columns):
            raise RuntimeError(
                f"[MANIFEST MISMATCH] {name}: periods in the CSV differ from "
                "manifest.json. Re-run make transform."
            )
        flags.update({(c["line"], c["period"]): c["kind"] for c in entry.get("filled_cells", [])})
    return flags


# ---------------------------------------------------------------------------
# Scenarios
# ---------------------------------------------------------------------------

SCENARIOS = ("bull", "base", "bear")


def apply_scenario(overrides: dict, name: str = "scenario") -> list:
    """Return ASSUMPTIONS_SPEC with overrides applied. Rejects unknown keys and bad values."""
    unknown = set(overrides) - set(ASSUMPTION_BOUNDS)
    if unknown:
        raise ValueError(
            f"Scenario '{name}' has unknown assumption key(s): {sorted(unknown)}. "
            f"Valid keys are: {sorted(ASSUMPTION_BOUNDS)}"
        )
    for key, value in overrides.items():
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"Scenario '{name}': {key}={value!r} is not a number")
        low, high = ASSUMPTION_BOUNDS[key]
        if not low <= value <= high:
            raise ValueError(f"Scenario '{name}': {key}={value} is outside {low} to {high}")
    return [
        item
        if item is None or item[3] not in overrides
        else (item[0], overrides[item[3]], item[2], item[3])
        for item in ASSUMPTIONS_SPEC
    ]


def load_scenario(name: str) -> list:
    """Read a scenario from config/scenarios.yaml and return the full assumption spec."""
    with open(REPO_ROOT / "config" / "scenarios.yaml") as fh:
        scenarios = yaml.safe_load(fh)
    return apply_scenario(scenarios[name] or {}, name)


def workbook_path(scenario: str = "base") -> Path:
    """Where the workbook for a scenario is written."""
    suffix = "" if scenario == "base" else f"_{scenario}"
    return OUTPUT_DIR / f"{TICKER}_Financial_Model{suffix}.xlsx"


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def build(scenario: str = "base") -> Path:
    """Build the workbook for one scenario and return its path."""
    logger.info("%s Excel Model Builder (%s case)", TICKER, scenario)
    spec = load_scenario(scenario)

    files = {
        "Income Statement": "model_income_statement.csv",
        "Balance Sheet": "model_balance_sheet.csv",
        "Cash Flow": "model_cash_flow.csv",
    }
    missing = [f for f in files.values() if not (DATA_DIR / f).exists()]
    if missing:
        raise FileNotFoundError(
            f"Missing {missing} in {DATA_DIR}. Run: python -m src.hood_data_transform"
        )
    frames = {name: pd.read_csv(DATA_DIR / f, index_col=0) for name, f in files.items()}
    flags = _load_manifest(frames)
    _validate_csv(frames)
    df_is, df_bs, df_cf = frames.values()
    lay = Layout.from_frames(df_is, df_bs, df_cf)

    wb = Workbook()
    ws_assump = wb.active
    ws_assump.title = "Assumptions"
    cell_refs, checks_start = build_assumptions(ws_assump, lay, spec, scenario)
    build_checks_section(ws_assump, checks_start, lay)
    build_income_statement(wb.create_sheet("Income Statement"), df_is, cell_refs, lay, flags)
    build_balance_sheet(wb.create_sheet("Balance Sheet"), df_bs, cell_refs, lay, flags)
    build_cash_flow(wb.create_sheet("Cash Flow"), df_cf, cell_refs, lay, flags)
    build_valuation(wb.create_sheet("Valuation"), cell_refs, lay)
    build_sensitivity(wb.create_sheet("Sensitivity Analysis"), cell_refs, lay)
    build_model_guide(wb.create_sheet("Model Guide"), cell_refs, lay)

    for ws in wb.worksheets:  # one page wide, landscape, so it prints and exports cleanly
        ws.page_setup.orientation = "landscape"
        ws.page_setup.fitToWidth = 1
        ws.page_setup.fitToHeight = 0
        ws.sheet_properties.pageSetUpPr.fitToPage = True
        ws.sheet_view.showGridLines = False

    output = workbook_path(scenario)
    wb.save(output)
    try:
        recalculate(output, output)
        logger.info("  Saved with calculated values: %s", output)
    except RecalcError as exc:
        logger.warning(
            "  Saved without values (%s). Excel will calculate when you open it: %s", exc, output
        )
    return output


def main(argv: Optional[list[str]] = None) -> None:
    """Command line entry point."""
    parser = argparse.ArgumentParser(description="Build the HOOD Excel model")
    parser.add_argument("--scenario", choices=SCENARIOS, default="base")
    build(parser.parse_args(argv).scenario)


if __name__ == "__main__":
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO").upper(),
        format="%(message)s",
    )
    main()
