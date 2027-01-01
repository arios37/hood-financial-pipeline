"""
Folders, sheet names, and the row of every line in the workbook.

The builder writes to these rows, and the validator and the tests read from them. To
move a line, change its number here.
"""

import os
from pathlib import Path

# ---------------------------------------------------------------------------
# Ticker
# ---------------------------------------------------------------------------
# The assumptions, scenarios, reported totals and revenue segments are all Robinhood's.
# Changing this alone will not give you a model of another company.
TICKER = "HOOD"

# ---------------------------------------------------------------------------
# Repo paths
# ---------------------------------------------------------------------------
REPO_ROOT = Path(__file__).resolve().parents[1]
# The tests point these two at a temp folder, so they never touch data/ or output/.
DATA_DIR = Path(os.environ.get("HOOD_DATA_DIR", REPO_ROOT / "data"))
OUTPUT_DIR = Path(os.environ.get("HOOD_OUTPUT_DIR", REPO_ROOT / "output"))
SAMPLE_DIR = REPO_ROOT / "data" / "sample"  # committed snapshot, see SOURCES.md

# ---------------------------------------------------------------------------
# Sheet names
# ---------------------------------------------------------------------------
# In workbook order.
EXPECTED_SHEETS = [
    "Assumptions",
    "Income Statement",
    "Balance Sheet",
    "Cash Flow",
    "Valuation",
    "Sensitivity Analysis",
    "Model Guide",
]

# ---------------------------------------------------------------------------
# Column layout
# ---------------------------------------------------------------------------
# Excel columns are 1-based: A = 1, B = 2, etc.

LABEL_COL = 1  # column A, row labels
HIST_COL_START = 2  # column B, the oldest quarter

NUM_FCST_COLS = 4
FCST_YEARS = ["FY2026E", "FY2027E", "FY2028E", "FY2029E"]

# Last fiscal year of actuals. Year 1 grows from its four quarters, and the
# valuation date is its December 31.
LAST_ACTUAL_YEAR = int(FCST_YEARS[0][2:6]) - 1

# ---------------------------------------------------------------------------
# Income Statement row indices
# ---------------------------------------------------------------------------
# Rows that start with "sep_" are grey rules and hold no data.

IS_ROW: dict[str, int] = {
    "title": 1,
    "unit_note": 2,
    "col_headers": 3,
    "sep_top": 4,
    "Txn Revenue": 5,  # Transaction-based Revenue (segment)
    "NI Revenue": 6,  # Net Interest Revenue (segment)
    "Other Revenue": 7,  # Other Revenue (segment)
    "Total Revenue": 8,
    "sep_costs": 9,
    "Operating Expenses": 10,  # shown net of SBC
    "SBC": 11,
    "Total Costs": 12,  # equals reported total operating expenses
    "sep_oi": 13,
    "Operating Income": 14,
    "Other Income": 15,  # non-operating items
    "Pretax Income": 16,
    "Tax Provision": 17,  # positive = expense, in actuals and forecast
    "sep_ni": 18,
    "Net Income": 19,
    "Diluted Shares": 20,
    "EPS": 21,
    "sep_margin": 22,
    "margin_header": 23,
    "Op Margin": 24,
    "Net Margin": 25,
    "FCF Margin": 26,  # FCF / Revenue (forecast only)
    "SBC Pct": 27,  # SBC as % of Revenue
    "OpEx Pct": 28,  # Op. Exp. (ex. SBC) as % of Revenue
    "Tax Rate": 29,  # tax / pre-tax income
    "sep_ltm": 30,  # thin separator before LTM memo
    "LTM Revenue": 31,  # memo: trailing-12-month revenue
    "Implied Growth": 32,  # implied revenue growth %
}

# ---------------------------------------------------------------------------
# Balance Sheet row indices
# ---------------------------------------------------------------------------

BS_ROW: dict[str, int] = {
    "Cash": 4,
    "Restricted Cash": 5,
    "Receivables": 6,
    "Net Other Assets": 7,  # everything not modelled, net. See the sheet note.
    "Payables": 8,
    "Securities Loaned": 9,  # customer collateral, not corporate debt
    "Corporate Debt": 10,
    "Equity": 11,
    "sep_check": 12,
    "check_header": 13,
    "Total Assets": 14,
    "Total LE": 15,
    "Check": 16,  # Assets - Liabilities - Equity, forecast years only
    "sep_credit": 18,
    "credit_header": 19,
    "EBITDA": 20,  # LTM Adjusted EBITDA (OI + SBC + D&A)
    "Debt_EBITDA": 21,
    "NetDebt_EBITDA": 22,
    "note": 24,
}

# ---------------------------------------------------------------------------
# Cash Flow row indices
# ---------------------------------------------------------------------------

CF_ROW: dict[str, int] = {
    "Net Income": 4,
    "SBC": 5,
    "DA": 6,
    "WC": 7,  # change in receivables and payables (forecast only)
    "CFO": 8,
    "Capex": 9,
    "FCF": 10,
    "sep_bridge": 11,
    "bridge_header": 12,
    "Begin Cash": 13,  # prior period Balance Sheet cash
    "Net Borrowing": 14,  # change in corporate debt
    "End Cash": 15,  # beginning + FCF + net borrowing
    "Bridge Check": 16,  # Balance Sheet cash less ending cash; 0 in forecast
    "note": 18,
}

# ---------------------------------------------------------------------------
# Valuation and Sensitivity Analysis positions
# ---------------------------------------------------------------------------

VAL_ROW: dict[str, int] = {
    "date": 3,
    "sec_dcf": 5,
    "hdr_dcf": 6,
    "FCF": 7,  # SBC added back (headline)
    "FCF ex SBC": 8,  # SBC treated as a cost
    "Period": 9,
    "Factor": 10,
    "PV FCF": 11,
    "PV FCF ex SBC": 12,
    "sep": 13,
    "hdr_ev": 14,
    "Sum PV": 15,
    "TV": 16,
    "PV TV": 17,
    "EV": 18,
    "TV Share": 19,
    "Net Debt": 20,
    "Equity": 21,
    "Price": 22,
    "sec_exit": 24,
    "hdr_exit": 25,
    "Exit Metric": 26,
    "Exit Multiple": 27,
    "Exit EV": 28,
    "Exit Factor": 29,
    "PV Exit EV": 30,
    "Exit PV FCF": 31,
    "Exit EV Today": 32,
    "Exit Net Debt": 33,
    "Exit Equity": 34,
    "Exit Price": 35,
    "sec_summary": 37,
    "hdr_summary": 38,
    "Sum DCF": 39,
    "Sum DCF ex SBC": 40,
    "Sum EBITDA": 41,
    "Sum Revenue": 42,
    "note": 43,
    "sec_grid": 45,
    "grid_note": 46,
    "grid_hdr": 48,  # growth-rate axis; the five WACC rows follow
}

# Each 5x5 table starts at its axis row. Data is the next five rows, columns B-F.
SENS_ROW: dict[str, int] = {"FCF": 6, "Net Income": 15, "Total Revenue": 24}
