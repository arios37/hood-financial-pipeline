"""The numbers in README.md, and in the committed sample workbook, must match the model."""

from __future__ import annotations

import re

import pytest
from openpyxl import load_workbook

from config import FCST_YEARS, LAST_ACTUAL_YEAR, REPO_ROOT, VAL_ROW
from src.build_excel_model import BASE_QUARTERS, assumption_rows
from src.recalc import recalculate
from src.validate_model import value

README = (REPO_ROOT / "README.md").read_text()
SAMPLE = REPO_ROOT / "sample" / "HOOD_Financial_Model.xlsx"


def table(header):
    """Rows of the README table whose header row has these columns: label -> cells."""
    lines = README.splitlines()
    start = next(i for i, line in enumerate(lines)
                 if [c.strip() for c in line.strip("|").split("|")][1:] == header)
    rows = {}
    for line in lines[start + 2:]:
        if not line.startswith("|"):
            break
        label, *cells = [c.strip() for c in line.strip("|").split("|")]
        rows[label] = cells
    return rows


def test_headline_table(calculated):
    wb = calculated["base"]
    rows = table([f"FY{LAST_ACTUAL_YEAR}A", *FCST_YEARS])
    assert len(rows) == 4
    for label, sheet, line in (("Revenue", "Income Statement", "Total Revenue"),
                               ("Operating income", "Income Statement", "Operating Income"),
                               ("Net income", "Income Statement", "Net Income"),
                               ("Free cash flow", "Cash Flow", "Free Cash Flow")):
        model = [sum(value(wb[sheet], line, q) for q in BASE_QUARTERS)]
        model += [value(wb[sheet], line, y) for y in FCST_YEARS]
        assert rows[label] == [f"{v:,.0f}" for v in model], label


def test_valuation_table(calculated):
    rows = table(["Bear", "Base", "Bull"])
    assert len(rows) == 4
    for cells, key in zip(rows.values(), ("Sum DCF", "Sum DCF ex SBC", "Sum EBITDA", "Sum Revenue")):
        model = [calculated[s]["Valuation"][f"B{VAL_ROW[key]}"].value for s in ("bear", "base", "bull")]
        assert cells == [f"${v:,.2f}" for v in model], key


def test_numbers_in_the_text(calculated):
    wb = calculated["base"]
    val, assume, text = wb["Valuation"], wb["Assumptions"], " ".join(README.split())
    rows, axis = assumption_rows(), VAL_ROW["grid_hdr"]
    actual = {k: assume.cell(rows[k], 3).value for k in ("opex_pct_y1", "tax_rate_y1")}
    bear = calculated["bear"]["Assumptions"]
    grid = [val.cell(axis + 1 + i, 2 + j).value for i in range(5) for j in range(5)]
    tv_share = val.cell(VAL_ROW["TV Share"], 2).value
    for phrase in (
        f"It is {tv_share:.0%} of enterprise value",
        f"uses {assume.cell(rows['wacc'], 2).value:.0%} and {assume.cell(rows['terminal_growth'], 2).value:.0%}",
        f"Across {val[f'A{axis + 1}'].value:.0%} to {val[f'A{axis + 5}'].value:.0%} and "
        f"{val[f'B{axis}'].value:.0%} to {val[f'F{axis}'].value:.0%}",
        f"from ${min(grid):.2f} to ${max(grid):.2f}",
        f"from {actual['opex_pct_y1']:.1%} of revenue in FY2025 to {assume.cell(rows['opex_pct_y1'], 2).value:.0%}",
        f"{assume.cell(rows['opex_pct_y4'], 2).value:.0%} by FY2029",
        f"{bear.cell(rows['opex_pct_y1'], 2).value:.0%} falling to {bear.cell(rows['opex_pct_y4'], 2).value:.0%}",
        f"the {assume.cell(rows['tax_rate_y1'], 2).value:.0%} statutory rate",
        f"FY2025 rate was {actual['tax_rate_y1']:.1%}",
        f"debt is ${value(wb['Balance Sheet'], 'Corporate Debt', 'Q4 2025'):.0f} million",
        f"${value(wb['Balance Sheet'], 'Securities Loaned (customer collateral)', 'Q4 2025') / 1000:.1f} billion",
        f"average of {assume.cell(rows['shares_diluted'], 2).value} million",
        f"Exit at {assume.cell(rows['exit_ebitda_mult'], 2).value:.0f}x EBITDA",
        f"Exit at {assume.cell(rows['exit_rev_mult'], 2).value:.0f}x revenue",
    ):
        assert phrase in text, phrase


def test_readme_style():
    assert not re.search("[\u2013\u2014]", README), "no en or em dashes"
    for name in re.findall(r"\]\(((?:assets|sample|config|data)/[^)]+)\)", README):
        assert (REPO_ROOT / name).exists(), name


def test_committed_workbook_matches_a_fresh_build(calculated, tmp_path):
    """Same formulas, same numbers, and it was saved with values."""
    saved = load_workbook(SAMPLE, data_only=True)
    again = load_workbook(recalculate(SAMPLE, tmp_path / "sample.xlsx"), data_only=True)
    for ws in calculated["base"].worksheets:
        for row in ws.iter_rows():
            for cell in row:
                for other in (saved, again):
                    found = other[ws.title][cell.coordinate].value
                    if isinstance(cell.value, float):
                        assert found == pytest.approx(cell.value, abs=1e-6), cell.coordinate
                    else:
                        assert found == cell.value, f"{ws.title}!{cell.coordinate}"
