"""
Rebuild the forecast, the DCF and every table in plain Python, straight from the raw
snapshot and scenarios.yaml, and compare with the recalculated workbook.

Nothing here uses the workbook's formulas or the model CSVs, so a mistake would have to be
made twice, in two different ways, to get past it.
"""

from __future__ import annotations

import csv

import pytest

from config import FCST_YEARS, SAMPLE_DIR, SENS_ROW, VAL_ROW
from src.build_excel_model import SCENARIOS, load_scenario
from src.validate_model import value


def raw(stmt):
    with open(SAMPLE_DIR / f"HOOD_companyfacts_{stmt}_10Q.csv") as fh:
        return {
            r["Line Item"]: {k: float(v) / 1e6 for k, v in r.items() if k != "Line Item" and v}
            for r in csv.DictReader(fh)
        }


def inputs(name):
    return {item[3]: item[1] for item in load_scenario(name) if item is not None and item[3]}


def fy2025(series):
    return sum(v for date, v in series.items() if date.startswith("2025"))


def forecast(a):
    """Four forecast years as dicts, from assumptions a."""
    inc, bal = raw("IS"), raw("BS")
    open_ = {k: v["2025-12-31"] for k, v in bal.items()}
    seg = [
        fy2025(inc[k])
        for k in ("Transaction-based Revenue", "Net Interest Revenue", "Other Revenue")
    ]
    cash, debt, equity = open_["Cash & Equivalents"], open_["Corporate Debt"], open_["Total Equity"]
    recv, pay = open_["Receivables"], open_["Payables"]
    years = []
    for y in (1, 2, 3, 4):
        seg = [s * (1 + a[f"{k}_growth_y{y}"]) for s, k in zip(seg, ("txn", "ni", "other"))]
        rev = sum(seg)
        sbc = rev * a[f"sbc_pct_y{y}"]
        oi = rev - rev * a[f"opex_pct_y{y}"] - sbc
        pretax = oi + a["other_income"]
        ni = pretax - max(pretax, 0) * a[f"tax_rate_y{y}"]
        da, capex = rev * a["da_pct"], rev * a["capex_pct"]
        new_recv, new_pay = rev * a["recv_pct"], rev * a["pay_pct"]
        fcf = ni + sbc + da - (new_recv - recv) + (new_pay - pay) - capex
        recv, pay = new_recv, new_pay
        draw = max(0, a["min_cash"] - cash - fcf)
        cash, debt, equity = cash + fcf + draw, debt + draw, equity + ni + sbc
        years.append(
            {
                "rev": rev,
                "oi": oi,
                "ni": ni,
                "sbc": sbc,
                "da": da,
                "capex": capex,
                "fcf": fcf,
                "cash": cash,
                "debt": debt,
                "equity": equity,
            }
        )
    return years


def per_share(years, a, wacc=None, growth=None, sbc_is_cost=False):
    """(DCF, exit EBITDA, exit revenue) per share, at 12/31/2025."""
    wacc, growth = wacc or a["wacc"], growth if growth is not None else a["terminal_growth"]
    bal = raw("BS")
    net_cash = bal["Cash & Equivalents"]["2025-12-31"] - bal["Corporate Debt"]["2025-12-31"]
    flows = [y["fcf"] - (y["sbc"] if sbc_is_cost else 0) for y in years]
    timing = [0.5, 1.5, 2.5, 3.5]
    pv = sum(f / (1 + wacc) ** t for f, t in zip(flows, timing))
    last = years[-1]
    terminal = (flows[-1] - last["da"] + last["capex"]) * (1 + growth) / (wacc - growth)
    exit_ = [
        (m * metric) / (1 + wacc) ** 4
        for m, metric in (
            (a["exit_ebitda_mult"], last["oi"] + last["sbc"] + last["da"]),
            (a["exit_rev_mult"], last["rev"]),
        )
    ]
    return tuple(
        (ev + net_cash) / a["shares_diluted"]
        for ev in (pv + terminal / (1 + wacc) ** 3.5, pv + exit_[0], pv + exit_[1])
    )


@pytest.mark.parametrize("name", SCENARIOS)
def test_statements_match_an_independent_rebuild(calculated, name):
    wb, years = calculated[name], forecast(inputs(name))
    where = {
        "rev": ("Income Statement", "Total Revenue"),
        "oi": ("Income Statement", "Operating Income"),
        "ni": ("Income Statement", "Net Income"),
        "sbc": ("Income Statement", "Stock-Based Compensation"),
        "da": ("Cash Flow", "Depreciation & Amortization"),
        "fcf": ("Cash Flow", "Free Cash Flow"),
        "cash": ("Balance Sheet", "Cash & Cash Equivalents"),
        "debt": ("Balance Sheet", "Corporate Debt"),
        "equity": ("Balance Sheet", "Stockholders' Equity"),
    }
    for year, mine in zip(FCST_YEARS, years):
        for key, (sheet, label) in where.items():
            assert value(wb[sheet], label, year) == pytest.approx(mine[key], abs=1e-4), (
                year,
                label,
            )


@pytest.mark.parametrize("name", SCENARIOS)
def test_valuation_matches_an_independent_rebuild(calculated, name):
    ws, a = calculated[name]["Valuation"], inputs(name)
    years = forecast(a)
    dcf, exit_ebitda, exit_rev = per_share(years, a)
    dcf_cost = per_share(years, a, sbc_is_cost=True)[0]
    for key, mine in (
        ("Sum DCF", dcf),
        ("Sum DCF ex SBC", dcf_cost),
        ("Sum EBITDA", exit_ebitda),
        ("Sum Revenue", exit_rev),
    ):
        assert ws[f"B{VAL_ROW[key]}"].value == pytest.approx(mine, abs=1e-4), key
    assert dcf_cost < dcf

    axis = VAL_ROW["grid_hdr"]
    for i in range(5):
        for j in range(5):
            wacc, growth = a["wacc"] + (i - 2) * 0.01, a["terminal_growth"] + (j - 2) * 0.005
            cell = ws.cell(axis + 1 + i, 2 + j)
            assert cell.value == pytest.approx(per_share(years, a, wacc, growth)[0], abs=1e-4)


@pytest.mark.parametrize("name", SCENARIOS)
def test_every_sensitivity_cell_matches_a_full_rerun(calculated, name):
    """Each cell equals the whole model run again with that pair of inputs."""
    ws, a = calculated[name]["Sensitivity Analysis"], inputs(name)
    steps = {"txn_growth_y1": 0.10, "opex_pct_y1": 0.05, "ni_growth_y1": 0.10}
    for table, key, down, across in (
        ("FCF", "fcf", "txn_growth_y1", "opex_pct_y1"),
        ("Net Income", "ni", "txn_growth_y1", "opex_pct_y1"),
        ("Total Revenue", "rev", "ni_growth_y1", "txn_growth_y1"),
    ):
        for i in range(5):
            for j in range(5):
                case = {
                    **a,
                    down: a[down] + (i - 2) * steps[down],
                    across: a[across] + (j - 2) * steps[across],
                }
                cell = ws.cell(SENS_ROW[table] + 1 + i, 2 + j)
                assert cell.value == pytest.approx(forecast(case)[0][key], abs=1e-4), (
                    cell.coordinate
                )


def test_scenarios_rank_bull_base_bear(calculated):
    prices = [
        calculated[n]["Valuation"][f"B{VAL_ROW['Sum DCF']}"].value for n in ("bull", "base", "bear")
    ]
    assert prices == sorted(prices, reverse=True)
