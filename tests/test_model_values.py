"""
Compare every number in the recalculated workbook with src/rebuild.py, fed from the raw
snapshot and scenarios.yaml.

The validator makes the same comparison from the workbook's own cells. Here nothing comes
from the workbook or the model CSVs, so a wrong input fails too.
"""

from __future__ import annotations

import pandas as pd
import pytest

from config import FCST_YEARS, SAMPLE_DIR, SENS_ROW, VAL_ROW
from src import rebuild
from src.build_excel_model import SCENARIOS, load_scenario
from src.hood_data_transform import LABEL_MAP
from src.validate_model import STEP_CELLS, _compare_sheet, _compare_statements


def raw(stmt):
    """A snapshot CSV in $ millions to one decimal, with quarter labels, oldest first."""
    df = pd.read_csv(SAMPLE_DIR / f"HOOD_companyfacts_{stmt}_10Q.csv", index_col=0)
    df = (df / 1e6).round(1)
    df.columns = [f"Q{int(d[5:7]) // 3} {d[:4]}" for d in df.columns]
    return df.rename(index=LABEL_MAP)[df.columns[::-1]]


def inputs(name):
    return {item[3]: item[1] for item in load_scenario(name) if item is not None and item[3]}


def snapshot_start():
    return rebuild.Start.from_frames(raw("IS"), raw("BS"))


@pytest.fixture(params=SCENARIOS)
def case(request, calculated):
    """(workbook, inputs, start, forecast years) for each scenario."""
    a, start = inputs(request.param), snapshot_start()
    return calculated[request.param], a, start, rebuild.forecast(a, start)


def test_actuals(calculated):
    expected = rebuild.actual_cells(raw("IS"), raw("BS"), raw("CF"))
    assert len(expected) > 400
    assert _compare_statements(calculated["base"], expected, forecast=False) == []


def test_forecast(case):
    wb, a, start, years = case
    expected = rebuild.forecast_cells(a, start, years)
    assert len(expected) == 1 + 4 * (21 + 14 + 11)
    assert _compare_statements(wb, expected, forecast=True) == []


def test_valuation(case):
    wb, a, start, years = case
    expected = rebuild.valuation_cells(a, start, years, wacc_step=0.01, growth_step=0.005)
    assert _compare_sheet(wb["Valuation"], expected) == []


def test_sensitivity_tables(case):
    wb, a, start, _ = case
    steps = {"txn_step": 0.10, "opex_step": 0.05, "ni_step": 0.10}
    expected = rebuild.sensitivity_cells(a, start, **steps)
    assert _compare_sheet(wb["Sensitivity Analysis"], expected) == []


def test_step_cells_are_where_the_validator_reads_them(calculated):
    found = {k: calculated["base"][sheet][ref].value for k, (sheet, ref) in STEP_CELLS.items()}
    assert found == {
        "wacc_step": 0.01,
        "growth_step": 0.005,
        "txn_step": 0.10,
        "opex_step": 0.05,
        "ni_step": 0.10,
    }
    assert set(SENS_ROW) == {"FCF", "Net Income", "Total Revenue"}


def test_rebuild_by_hand():
    """One year small enough to work out on paper, so the rebuild itself is checked."""
    a = inputs("base") | {f"{g}_growth_y{y}": 0.0 for g in rebuild.GROWTH for y in (1, 2, 3, 4)}
    a |= {f"opex_pct_y{y}": 0.50 for y in (1, 2, 3, 4)}
    a |= {f"sbc_pct_y{y}": 0.10 for y in (1, 2, 3, 4)}
    a |= {f"tax_rate_y{y}": 0.25 for y in (1, 2, 3, 4)}
    a |= {"other_income": 0.0, "da_pct": 0.02, "capex_pct": 0.02, "recv_pct": 0.1, "pay_pct": 0.1}
    a |= {"wacc": 0.10, "terminal_growth": 0.0, "mid_year": 0, "shares_diluted": 10.0}
    start = rebuild.Start((600.0, 300.0, 100.0), 600.0, 0.0, 100.0, 100.0, 0.0, 100.0, 400.0)
    years = rebuild.forecast(a, start)
    # 1,000 revenue, 600 costs, 100 tax: 300 net income. Add 100 SBC.
    assert [y.ni for y in years] == [300.0] * 4
    assert [y.fcf for y in years] == [400.0] * 4
    assert years[-1].cash == 600 + 1600
    # 400 a year forever at 10% is 4,000. Net cash is 500. Ten shares.
    assert rebuild.headline(a, start) == pytest.approx(450.0)
    assert rebuild.dcf(a, start, years, sbc_is_cost=True).price == pytest.approx(350.0)
    cells = rebuild.valuation_cells(a, start, years, 0.01, 0.005)
    # EBITDA is 400 of operating income, 100 of SBC and 20 of D&A.
    assert cells["Valuation", f"B{VAL_ROW['TV EBITDA']}"] == pytest.approx(4000 / 520)
    assert len(FCST_YEARS) == 4


def test_implied_growth_gives_back_the_exit_value(calculated):
    """Put the implied growth into the DCF and it must return the exit multiple's price."""
    a, start = inputs("base"), snapshot_start()
    ws = calculated["base"]["Valuation"]
    for col, key in (("B", "Sum EBITDA"), ("C", "Sum Revenue")):
        growth = ws[f"{col}{VAL_ROW['Exit Growth']}"].value
        price = rebuild.headline({**a, "terminal_growth": growth}, start)
        assert price == pytest.approx(ws[f"B{VAL_ROW[key]}"].value)


def test_scenarios_rank_bull_base_bear():
    prices = [rebuild.headline(inputs(n), snapshot_start()) for n in ("bull", "base", "bear")]
    assert prices == sorted(prices, reverse=True)
