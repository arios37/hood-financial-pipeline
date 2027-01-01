"""The numbers in README.md, and in the committed sample workbook, must match the model."""

from __future__ import annotations

import re

import pytest
import yaml
from openpyxl import load_workbook

from config import FCST_YEARS, LAST_ACTUAL_YEAR, REPO_ROOT, VAL_ROW
from src import rebuild
from src.build_excel_model import BASE_QUARTERS, assumption_rows
from src.recalc import recalculate
from src.validate_model import value
from tests.test_model_values import inputs, raw, snapshot_start

README = (REPO_ROOT / "README.md").read_text()
TEXT = " ".join(README.split())
SAMPLE = REPO_ROOT / "sample" / "HOOD_Financial_Model.xlsx"
METHODS = ("Sum DCF", "Sum DCF ex SBC", "Sum EBITDA", "Sum Revenue")


def table(header):
    """Rows of the README table whose header row has these columns: label -> cells."""
    lines = README.splitlines()
    start = next(
        i
        for i, line in enumerate(lines)
        if [c.strip() for c in line.strip("|").split("|")][1:] == header
    )
    rows = {}
    for line in lines[start + 2 :]:
        if not line.startswith("|"):
            break
        label, *cells = [c.strip() for c in line.strip("|").split("|")]
        rows[label] = cells
    return rows


def signed(v, digits=1):
    """A percentage, with brackets for a negative one."""
    return f"({-v:.{digits}%})" if v < 0 else f"{v:.{digits}%}"


def assert_in_text(*phrases):
    for phrase in phrases:
        assert phrase in TEXT, phrase


def test_headline_table(calculated):
    wb = calculated["base"]
    rows = table([f"FY{LAST_ACTUAL_YEAR}A", *FCST_YEARS])
    assert len(rows) == 4
    for label, sheet, line in (
        ("Revenue", "Income Statement", "Total Revenue"),
        ("Operating income", "Income Statement", "Operating Income"),
        ("Net income", "Income Statement", "Net Income"),
        ("Free cash flow", "Cash Flow", "Free Cash Flow"),
    ):
        model = [sum(value(wb[sheet], line, q) for q in BASE_QUARTERS)]
        model += [value(wb[sheet], line, y) for y in FCST_YEARS]
        assert rows[label] == [f"{v:,.0f}" for v in model], label


def test_valuation_table(calculated):
    rows = list(table(["Bear", "Base", "Bull", "Base vs. close"]).values())
    cases = ("bear", "base", "bull")
    assert len(rows) == 7
    for cells, key in zip(rows, METHODS):
        model = [calculated[s]["Valuation"][f"B{VAL_ROW[key]}"].value for s in cases]
        gap = calculated["base"]["Valuation"][f"D{VAL_ROW[key]}"].value
        assert cells == [*(f"${v:,.2f}" for v in model), signed(gap, 0)], key
    a = [inputs(s) for s in cases]
    assert rows[4] == [*(f"{x['wacc']:.1%}" for x in a), ""]
    assert rows[5] == [*(f"{x['terminal_growth']:.1%}" for x in a), ""]
    assert rows[6] == [*(f"{x['exit_ebitda_mult']:.0f}x, {x['exit_rev_mult']:.0f}x" for x in a), ""]
    assert_in_text(f"the stock closed at ${a[1]['market_price']:.2f}")


def test_how_much_of_the_spread_is_operations():
    start, case = snapshot_start(), {n: inputs(n) for n in ("bear", "base", "bull")}
    rates = ("wacc", "terminal_growth")
    price = {n: rebuild.headline(a, start) for n, a in case.items()}
    ops, rates_first = {}, {}
    for n in ("bull", "bear"):
        ops[n] = rebuild.headline({**case[n], **{k: case["base"][k] for k in rates}}, start)
        both = rebuild.headline({**case["base"], **{k: case[n][k] for k in rates}}, start)
        rates_first[n] = abs(both - price["base"])
    spread = {n: abs(price[n] - price["base"]) for n in ops}
    from_ops = {n: abs(ops[n] - price["base"]) for n in ops}
    assert_in_text(
        f"bull drops to ${ops['bull']:.2f} and bear rises to ${ops['bear']:.2f}",
        f"operations explain ${from_ops['bull']:.2f} of the ${spread['bull']:.2f} between base and",
        f"explain the other ${spread['bull'] - from_ops['bull']:.2f}.",
        f"it is ${from_ops['bear']:.2f} and ${spread['bear'] - from_ops['bear']:.2f}.",
        f"explain ${rates_first['bull']:.2f} of bull and ${rates_first['bear']:.2f} of bear",
    )


def test_tracking_table():
    reported = yaml.safe_load((REPO_ROOT / "config" / "reported_2026.yaml").read_text())
    nine = reported.pop("nine_months")
    for line, total in nine.items():
        assert sum(q[line] for q in reported.values()) == total, line
    for q in [*reported.values(), nine]:
        assert sum(q[s] for s in rebuild.SEGMENTS) == q["Total Revenue"]
        pretax = q["Total Revenue"] - q["Total Operating Expenses"] + q["Other Income"]
        assert pretax - q["Tax Expense"] == q["Net Income"]

    last = raw("IS")
    year = rebuild.forecast(inputs("base"), snapshot_start())[0]
    full = dict(zip((*rebuild.SEGMENTS, "Total Revenue"), (*year.segments, year.rev)))
    rows = list(table(["First 9 months of 2026", "Base case, full year", "Needed in Q4"]).values())
    assert len(rows) == 6
    for cells, (line, base) in zip(rows, full.items()):
        before, q4 = last.loc[line, BASE_QUARTERS[:3]].sum(), last.loc[line, BASE_QUARTERS[3]]
        growth = (nine[line] / before, base / (before + q4), (base - nine[line]) / q4)
        assert cells == [signed(g - 1) for g in growth], line

    def costs(q):
        return q["Total Operating Expenses"] - q["Stock-Based Compensation"]

    q4_revenue = year.rev - nine["Total Revenue"]
    q4_costs = (year.opex - costs(nine)) / q4_revenue
    so_far = (costs(nine) / nine["Total Revenue"], year.opex / year.rev, q4_costs)
    assert rows[4] == [f"{v:.1%}" for v in so_far]
    pretax = nine["Net Income"] + nine["Tax Expense"]
    q4_tax = (year.tax - nine["Tax Expense"]) / (year.pretax - pretax)
    assert rows[5] == [
        f"{v:.1%}" for v in (nine["Tax Expense"] / pretax, year.tax / year.pretax, q4_tax)
    ]

    q3, bear = reported["Q3 2026"], rebuild.forecast(inputs("bear"), snapshot_start())[0]
    other = nine["Other Revenue"] / year.segments[2]
    assert_in_text(
        f"Q4 revenue would have to be ${q4_revenue:,.0f} million. Q3 was ${q3['Total Revenue']:,}",
        f"fall to {q4_costs:.1%} of revenue. Q3 was {costs(q3) / q3['Total Revenue']:.1%}.",
        f"already reached {other:.0%} of my full-year number",
        f"bear case ({bear.rev / sum(snapshot_start().segments) - 1:.1%})",
        f"my bear case ({bear.opex / bear.rev:.0%})",
    )


def test_interest_on_corporate_cash_is_sized():
    """Flat interest forever, and interest that grows with the model, both after tax."""
    a, shares = inputs("base"), inputs("base")["shares_diluted"]

    def size(interest):
        # Mid-year discounting, like the model.
        flat = interest * (1 - a["tax_rate_y1"]) / a["wacc"] * (1 + a["wacc"]) ** 0.5 / shares
        # Growing: the value with this much less net interest revenue, and no cost attached.
        start = rebuild.Start(
            (0.0, interest, 0.0), 0.0, 0.0, 0.0, 0.0, 0.0, debt=0.0, equity=interest
        )
        free = {k: 0.0 for k in a if k[:4] in ("opex", "sbc_") or k[-4:] == "_pct"}
        return flat, rebuild.headline({**a, **free, "other_income": 0.0, "min_cash": 0.0}, start)

    (cash_flat, cash_growing), (debt_flat, debt_growing) = size(167), size(32)
    assert_in_text(
        f"${cash_flat:.2f} a share if the interest stays flat, and ${cash_growing:.2f} if it grows",
        f"by ${debt_flat:.2f} to ${debt_growing:.2f}, because that debt is also subtracted",
    )


def test_adjusted_ebitda_ties_to_the_reported_figure(calculated):
    wb = calculated["base"]
    mine = value(wb["Balance Sheet"], "Adj. EBITDA, trailing 12 months", "Q4 2025")
    other = sum(value(wb["Income Statement"], "Other Income", q) for q in BASE_QUARTERS)
    interest, gain, reported = 32, 9, 2522
    assert mine + interest + other - gain == reported
    assert_in_text(
        f"${mine:,.0f} million for FY2025. Robinhood reports ${reported:,} million",
        f"${interest} million of interest on credit facilities and includes ${other:.0f} million",
    )


def test_numbers_in_the_text(calculated):
    wb = calculated["base"]
    val, assume, balance = wb["Valuation"], wb["Assumptions"], wb["Balance Sheet"]
    rows, axis = assumption_rows(), VAL_ROW["grid_hdr"]
    actual = {k: assume.cell(rows[k], 3).value for k in ("opex_pct_y1", "tax_rate_y1")}
    a, bear = inputs("base"), inputs("bear")
    grid = [val.cell(axis + 1 + i, 2 + j).value for i in range(5) for j in range(5)]
    implied = {
        k: val[f"{c}{VAL_ROW[k]}"].value for k, c in (("TV EBITDA", "B"), ("TV Revenue", "B"))
    }
    growth = {c: val[f"{c}{VAL_ROW['Exit Growth']}"].value for c in "BC"}
    loaned = value(balance, "Securities Loaned (customer collateral)", "Q4 2025")
    costs = value(wb["Income Statement"], "Total Operating Expenses", "FY2026E")
    assert_in_text(
        f"It is {val.cell(VAL_ROW['TV Share'], 2).value:.0%} of enterprise value",
        f"uses {a['wacc']:.0%} and {a['terminal_growth']:.0%}",
        f"Across {val[f'A{axis + 1}'].value:.0%} to {val[f'A{axis + 5}'].value:.0%} and "
        f"{val[f'B{axis}'].value:.0%} to {val[f'F{axis}'].value:.0%}",
        f"from ${min(grid):.2f} to ${max(grid):.2f}",
        f"from {actual['opex_pct_y1']:.1%} of revenue in FY2025 to {a['opex_pct_y1']:.0%}",
        f"{a['opex_pct_y4']:.0%} by FY2029",
        f"{bear['opex_pct_y1']:.0%} falling to {bear['opex_pct_y4']:.0%}",
        f"FY2026 costs with SBC are ${costs:,.0f} million",
        f"the {a['tax_rate_y1']:.0%} statutory rate",
        f"FY2025 rate was {actual['tax_rate_y1']:.1%}",
        f"debt is ${value(balance, 'Corporate Debt', 'Q4 2025'):.0f} million",
        f"${loaned / 1000:.1f} billion",
        f"average of {a['shares_diluted']} million",
        f"Exit at {a['exit_ebitda_mult']:.0f}x EBITDA",
        f"Exit at {a['exit_rev_mult']:.0f}x revenue",
        f"works out to {implied['TV EBITDA']:.1f}x FY2029 EBITDA",
        f"ends on {implied['TV Revenue']:.1f}x revenue, and {a['exit_rev_mult']:.0f}x implies "
        f"{growth['C']:.1%} growth",
        f"have to grow {growth['B']:.1%} a year forever, and I assume {a['terminal_growth']:.0%}",
    )


def test_readme_links_and_counts():
    from tests.test_mutations import MUTATIONS

    for name in re.findall(r"\]\(((?:assets|sample|config|data|src)/[^)]+)\)", README):
        assert (REPO_ROOT / name).exists(), name
    assert_in_text(f"break the workbook in {len(MUTATIONS)} ways")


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
