"""
Break the workbook on purpose and check that the validator notices.

Each mutation is a mistake this project has made or could make. An unbroken workbook is
checked in test_pipeline.py, so a validator that fails everything would not pass either.

Run this file as a script to print what the validator says about each one:
    python -m tests.test_mutations
"""

from __future__ import annotations

import pytest
from openpyxl import load_workbook

from config import BS_ROW, FCST_YEARS, IS_ROW, SENS_ROW, VAL_ROW
from src import validate_model
from src.build_excel_model import CHECKS_TITLE, assumption_rows
from src.recalc import recalculate
from src.validate_model import STEP_CELLS, WACC_CHECK, col_of, results, row_of, validate


def cells(wb, sheet, label):
    """The four forecast cells of a row."""
    ws = wb[sheet]
    return [ws.cell(row_of(ws, label), col_of(ws, y)) for y in FCST_YEARS]


def wild_assumptions(wb):
    rows = assumption_rows()
    for key, v in (("wacc", 0.9), ("terminal_growth", 0.5), ("tax_rate_y1", 0.95)):
        wb["Assumptions"].cell(rows[key], 2).value = v


def typed_in_forecast(wb):
    for label in (
        "Total Operating Expenses",
        "Operating Income",
        "Other Income",
        "Diluted EPS ($)",
    ):
        for cell in cells(wb, "Income Statement", label):
            cell.value = 12345


def valuation_erased(wb):
    for row in wb["Valuation"].iter_rows(min_row=VAL_ROW["Period"]):
        for cell in row:
            if type(cell).__name__ != "MergedCell":
                cell.value = None


def error_cells(wb):
    for cell in cells(wb, "Balance Sheet", "Stockholders' Equity"):
        cell.value = "=1/0"
    cells(wb, "Cash Flow", "Cash from Operations")[0].value = '="abc"'


def integrity_checks_overwritten(wb):
    ws = wb["Assumptions"]
    first = row_of(ws, CHECKS_TITLE) + 2
    for r in range(first, first + 7):
        ws.cell(r, 2).value = 999


def terminal_value_from_empty_cell(wb):
    """The bug this project shipped with: PV of terminal value pointed at a blank cell."""
    r = VAL_ROW
    wb["Valuation"][f"B{r['PV TV']}"] = f"=F{r['TV']}*E{r['Factor']}"


def costs_counted_twice(wb):
    """The other one: a 15% cost of revenue on top of total operating expenses."""
    for cell in cells(wb, "Income Statement", "Operating Income"):
        rev = f"{cell.column_letter}{IS_ROW['Total Revenue']}"
        cell.value = f"{cell.value}-{rev}*0.15"


def collateral_in_net_debt(wb):
    """And the third: securities loaned treated as corporate debt."""
    cell = wb["Valuation"][f"B{VAL_ROW['Net Debt']}"]
    cell.value = cell.value.replace(
        str(BS_ROW["Corporate Debt"]), str(BS_ROW["Securities Loaned"]), 1
    )


def equity_without_sbc(wb):
    for cell in cells(wb, "Balance Sheet", "Stockholders' Equity"):
        cell.value = cell.value.rsplit("+", 1)[0]


def grid_axis_typed_in(wb):
    wb["Valuation"][f"D{VAL_ROW['grid_hdr']}"] = 0.03


def sensitivity_table_drops_working_capital(wb):
    ws = wb["Sensitivity Analysis"]
    for row in ws.iter_rows(
        min_row=SENS_ROW["FCF"] + 1, max_row=SENS_ROW["FCF"] + 5, min_col=2, max_col=6
    ):
        for cell in row:
            cell.value += "+100"


def wrong_quarter_in_actuals(wb):
    ws = wb["Income Statement"]
    ws.cell(row_of(ws, "Tax Expense"), col_of(ws, "Q4 2024")).value = 358


def put(wb, sheet, label, period, v):
    """Overwrite one cell of a statement sheet."""
    ws = wb[sheet]
    ws.cell(row_of(ws, label), col_of(ws, period)).value = v


def edit_formula(wb, sheet, label, period, old, new):
    """Change part of one formula. Fails if the part is not there."""
    ws = wb[sheet]
    cell = ws.cell(row_of(ws, label), col_of(ws, period))
    assert old in cell.value, cell.value
    cell.value = cell.value.replace(old, new)


def opening_cash_typo(wb):
    put(wb, "Balance Sheet", "Cash & Cash Equivalents", "Q4 2025", 14261)


def opening_debt_typo(wb):
    put(wb, "Balance Sheet", "Corporate Debt", "Q4 2025", 60)


def old_quarter_typo(wb):
    """Nothing in the forecast reads this quarter."""
    put(wb, "Income Statement", "Transaction-based Revenue", "Q3 2022", 100)


def actual_depreciation_typo(wb):
    put(wb, "Cash Flow", "Depreciation & Amortization", "Q3 2024", 73)


def one_year_of_tax_halved(wb):
    edit_formula(wb, "Income Statement", "Tax Expense", "FY2028E", "=MAX", "=0.5*MAX")


def one_year_of_depreciation_tripled(wb):
    edit_formula(wb, "Cash Flow", "Depreciation & Amortization", "FY2027E", "=", "=3*")


def link_to_year1(wb, label, key):
    rows = assumption_rows()
    old, new = (f"$B${rows[f'{key}_y{y}']}" for y in (2, 1))
    edit_formula(wb, "Income Statement", label, "FY2027E", old, new)


def interest_growth_from_the_wrong_year(wb):
    link_to_year1(wb, "Net Interest Revenue", "ni_growth")


def sbc_from_the_wrong_year(wb):
    link_to_year1(wb, "Stock-Based Compensation", "sbc_pct")


def same_rate_from_the_wrong_year(wb):
    """FY2028 and FY2029 tax are both 21%, so only the link is wrong and no number moves."""
    rows = assumption_rows()
    old, new = f"$B${rows['tax_rate_y4']}", f"$B${rows['tax_rate_y3']}"
    edit_formula(wb, "Income Statement", "Tax Expense", "FY2029E", old, new)


def grid_cell_replaced(wb):
    wb["Valuation"][f"B{VAL_ROW['grid_hdr'] + 1}"] = "=99"


def sensitivity_cell_replaced(wb):
    wb["Sensitivity Analysis"][f"F{SENS_ROW['FCF'] + 5}"] = "=1+1"


def upside_points_at_another_method(wb):
    wb["Valuation"][f"D{VAL_ROW['Sum EBITDA']}"] = f"=D{VAL_ROW['Sum DCF']}"


def number_in_an_empty_cell(wb):
    put(wb, "Cash Flow", "Change in Receivables & Payables", "Q4 2025", 250)


def fiscal_year_ratio_typed_in(wb):
    wb["Assumptions"].cell(assumption_rows()["opex_pct_y1"], 3).value = 0.42


MUTATIONS = [
    wild_assumptions,
    typed_in_forecast,
    valuation_erased,
    error_cells,
    integrity_checks_overwritten,
    terminal_value_from_empty_cell,
    costs_counted_twice,
    collateral_in_net_debt,
    equity_without_sbc,
    grid_axis_typed_in,
    sensitivity_table_drops_working_capital,
    wrong_quarter_in_actuals,
    opening_cash_typo,
    opening_debt_typo,
    old_quarter_typo,
    actual_depreciation_typo,
    one_year_of_tax_halved,
    one_year_of_depreciation_tripled,
    interest_growth_from_the_wrong_year,
    sbc_from_the_wrong_year,
    same_rate_from_the_wrong_year,
    grid_cell_replaced,
    sensitivity_cell_replaced,
    upside_points_at_another_method,
    number_in_an_empty_cell,
    fiscal_year_ratio_typed_in,
]


def run(mutate, source, folder):
    """Apply a mutation to a copy of source and return the names of the failed checks."""
    wb = load_workbook(source)
    mutate(wb)
    path = folder / f"{mutate.__name__}.xlsx"
    wb.save(path)
    wb.close()
    passed = validate(path)
    failed = [name for ok, name, _ in results if not ok]
    assert passed == (not failed)
    return failed


@pytest.mark.parametrize("mutate", MUTATIONS, ids=lambda f: f.__name__)
def test_validator_catches(built, soffice, tmp_path, mutate):
    assert run(mutate, built["base"], tmp_path), f"{mutate.__name__} was not caught"


def set_inputs(wb, **values):
    rows = assumption_rows()
    for key, v in values.items():
        wb["Assumptions"].cell(rows[key], 2).value = v


def loss_making_years(wb):
    """No tax in two years, and a high cash floor, so debt has to be drawn."""
    set_inputs(wb, opex_pct_y1=1.0, opex_pct_y2=1.0, min_cash=5000.0, mid_year=0)


def every_kind_of_input(wb):
    """Something new in every block of yellow cells, the axis steps included."""
    set_inputs(wb, txn_growth_y1=0.22, ni_growth_y3=-0.1, other_growth_y1=0.57)
    set_inputs(wb, opex_pct_y1=0.487, sbc_pct_y4=0.08, tax_rate_y2=0.10, other_income=-50)
    set_inputs(wb, da_pct=0.03, capex_pct=0.05, recv_pct=0.2, pay_pct=0.02, min_cash=0)
    set_inputs(wb, shares_diluted=900, wacc=0.09, terminal_growth=0.04, market_price=0)
    set_inputs(wb, exit_ebitda_mult=12, exit_rev_mult=8)
    for sheet, ref in STEP_CELLS.values():
        wb[sheet][ref].value = 0.02


@pytest.mark.parametrize("edit", [loss_making_years, every_kind_of_input], ids=lambda f: f.__name__)
def test_a_user_can_change_inputs_and_still_pass(built, soffice, tmp_path, edit):
    assert run(edit, built["base"], tmp_path) == []


def test_wacc_below_growth_shows_na_and_nothing_else_breaks(built, soffice, tmp_path):
    def no_answer(wb):
        set_inputs(wb, wacc=0.05, terminal_growth=0.06)

    assert run(no_answer, built["base"], tmp_path) == [WACC_CHECK]
    wb = load_workbook(
        recalculate(tmp_path / "no_answer.xlsx", tmp_path / "out.xlsx"), data_only=True
    )
    ws = wb["Valuation"]
    for key in ("TV", "PV TV", "EV", "TV Share", "Equity", "Price", "TV EBITDA", "TV Revenue"):
        assert [ws[f"{c}{VAL_ROW[key]}"].value for c in "BC"] == ["n/a", "n/a"], key
    assert ws[f"D{VAL_ROW['Sum DCF']}"].value == "n/a"
    assert isinstance(ws[f"B{VAL_ROW['Sum EBITDA']}"].value, float)


def test_a_workbook_can_be_checked_without_the_csvs(built, soffice, tmp_path, monkeypatch, caplog):
    """--file on a fresh clone, where data/ is empty."""
    gone = {k: (tmp_path / csv.name, sheet) for k, (csv, sheet) in validate_model.CSVS.items()}
    monkeypatch.setattr(validate_model, "CSVS", gone)
    monkeypatch.setattr(validate_model, "DATA_DIR", tmp_path)
    assert validate(built["base"], need_csvs=False)
    assert "has no model CSVs" in caplog.text
    assert not validate(built["base"])


if __name__ == "__main__":
    import contextlib
    import io
    import tempfile
    from pathlib import Path

    from src.build_excel_model import workbook_path

    with tempfile.TemporaryDirectory() as tmp:
        for mutation in [lambda wb: None, *MUTATIONS]:
            with contextlib.redirect_stdout(io.StringIO()):
                failures = run(mutation, workbook_path(), Path(tmp))
            name = "unchanged workbook" if mutation.__name__ == "<lambda>" else mutation.__name__
            print(f"{name}: {len(failures)} failed")
            for failure in failures:
                print(f"    {failure}")
