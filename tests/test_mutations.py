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
from src.build_excel_model import CHECKS_TITLE, assumption_rows
from src.validate_model import col_of, results, row_of, validate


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


def test_a_user_can_change_inputs_and_still_pass(built, soffice, tmp_path):
    """Loss-making years with a high cash floor: no tax, and debt has to be drawn."""

    def stress(wb):
        rows = assumption_rows()
        for key, v in (
            ("opex_pct_y1", 1.0),
            ("opex_pct_y2", 1.0),
            ("min_cash", 5000.0),
            ("mid_year", 0.0),
        ):
            wb["Assumptions"].cell(rows[key], 2).value = v

    assert run(stress, built["base"], tmp_path) == []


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
