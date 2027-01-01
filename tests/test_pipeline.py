"""Pipeline, transform, workbook structure and scenario tests. All offline."""

from __future__ import annotations

import json

import pandas as pd
import pytest
import yaml
from openpyxl import load_workbook

from config import (
    BS_ROW,
    CF_ROW,
    DATA_DIR,
    EXPECTED_SHEETS,
    FCST_YEARS,
    IS_ROW,
    REPO_ROOT,
    SAMPLE_DIR,
    SENS_ROW,
    VAL_ROW,
)
from src import build_excel_model as model
from src import hood_data_transform as transform
from src.pipeline import run_pipeline
from src.validate_model import check_structure, col_of, results, row_of, validate

SEGMENTS = transform.SEGMENTS


@pytest.fixture()
def wb(built):
    """Base workbook, as formulas."""
    workbook = load_workbook(built["base"])
    yield workbook
    workbook.close()


@pytest.fixture()
def frames(built):
    return {
        k: pd.read_csv(DATA_DIR / f"model_{n}.csv", index_col=0)
        for k, n in (("IS", "income_statement"), ("BS", "balance_sheet"), ("CF", "cash_flow"))
    }


def raw_csv(tmp_path, stmt, edit):
    """Copy a snapshot CSV to tmp_path, with edit(df) applied."""
    name = transform.INPUT_NAMES[stmt]
    df = pd.read_csv(SAMPLE_DIR / name, index_col=0)
    edit(df)
    df.to_csv(tmp_path / name)
    return str(tmp_path / name)


# -- Whole pipeline ---------------------------------------------------------


def test_sample_pipeline_runs_and_validates():
    run_pipeline(sample=True)
    assert all(ok for ok, _, _ in results)


def test_data_folders_are_redirected():
    """Tests must not write into the repo."""
    assert REPO_ROOT not in DATA_DIR.parents


@pytest.mark.parametrize("scenario", ["base", "bull", "bear"])
def test_validator_passes_every_scenario(built, soffice, scenario):
    assert validate(built[scenario]), [r for r in results if not r[0]]


# -- Snapshot and transform -------------------------------------------------


def test_snapshot_identities(frames):
    """Every quarter: segments = revenue, and revenue - costs + other - tax = net income."""
    inc = frames["IS"]
    assert (inc.loc[SEGMENTS].sum() == inc.loc["Total Revenue"]).all()
    other = (
        inc.loc["Net Income"]
        - inc.loc["Total Revenue"]
        + inc.loc["Operating Expenses"]
        + inc.loc["Tax Provision"]
    )
    assert other["Q4 2025"] == 11
    assert other[[f"Q{q} 2025" for q in (1, 2, 3, 4)]].sum() == 14
    assert other.abs().max() <= 14


def test_snapshot_needs_no_filling(built):
    manifest = json.loads((DATA_DIR / "manifest.json").read_text())
    for entry in manifest["statements"].values():
        assert entry["filled_cells"] == []


def test_reported_q4_segments_are_kept(frames):
    assert frames["IS"].loc[SEGMENTS, "Q4 2025"].tolist() == [776, 411, 96]


def test_missing_q4_segments_are_estimated_and_flagged(tmp_path):
    def blank(df):
        df.loc[SEGMENTS, "2025-12-31"] = None

    df, flags = transform.load_and_transform(raw_csv(tmp_path, "IS", blank), "IS")
    assert df.loc[SEGMENTS, "Q4 2025"].sum() == pytest.approx(1283)
    assert [(f["line"], f["period"], f["kind"]) for f in flags] == [
        (s, "Q4 2025", "estimated") for s in SEGMENTS
    ]


def test_missing_balance_is_carried_forward_and_flagged(tmp_path):
    def blank(df):
        df.loc["Receivables", "2025-12-31"] = None

    df, flags = transform.load_and_transform(raw_csv(tmp_path, "BS", blank), "BS")
    assert df.loc["Receivables", "Q4 2025"] == 482
    assert flags == [{"line": "Receivables", "period": "Q4 2025", "kind": "forward_filled"}]


def test_quarters_after_the_base_year_are_dropped(tmp_path):
    def add(df):
        df["2026-03-31"] = df["2025-12-31"]

    df, _ = transform.load_and_transform(raw_csv(tmp_path, "BS", add), "BS")
    assert df.columns[-1] == "Q4 2025"


def test_raw_file_missing_message(tmp_path):
    with pytest.raises(FileNotFoundError, match="--sample"):
        transform.main(tmp_path)


# -- Builder input checks ---------------------------------------------------


def test_builder_refuses_a_blank_opening_balance(frames):
    frames["BS"].loc["Corporate Debt", "Q4 2025"] = None
    with pytest.raises(ValueError, match="Corporate Debt Q4 2025"):
        model._validate_csv(
            {
                "Income Statement": frames["IS"],
                "Balance Sheet": frames["BS"],
                "Cash Flow": frames["CF"],
            }
        )


def test_builder_refuses_a_missing_quarter(frames):
    with pytest.raises(ValueError, match="Q3 2025"):
        model._validate_csv(
            {
                "Income Statement": frames["IS"].drop(columns="Q3 2025"),
                "Balance Sheet": frames["BS"],
                "Cash Flow": frames["CF"],
            }
        )


def test_columns_are_matched_by_label_not_position(frames):
    """Statements cover different quarters, so the same quarter sits in different columns."""
    lay = model.Layout.from_frames(frames["IS"], frames["BS"], frames["CF"])
    assert len({lay.inc["Q4 2025"], lay.bal["Q4 2025"], lay.cash["Q4 2025"]}) == 3
    for df, letters in ((frames["IS"], lay.inc), (frames["BS"], lay.bal), (frames["CF"], lay.cash)):
        assert letters["Q3 2024"] == model.cl(2 + list(df.columns).index("Q3 2024"))
    assert model.prev_period("Q1 2025") == "Q4 2024"
    assert model.prev_period("FY2026E") == "Q4 2025"
    assert model.trailing_year("Q2 2025") == ["Q3 2024", "Q4 2024", "Q1 2025", "Q2 2025"]


# -- Workbook structure -----------------------------------------------------


def test_exactly_seven_sheets(wb):
    assert wb.sheetnames == EXPECTED_SHEETS


def test_flagged_cells_are_marked(frames):
    """An estimate gets an orange fill, a comment and a footnote, and the validator checks it."""
    lay = model.Layout.from_frames(frames["IS"], frames["BS"], frames["CF"])
    book = model.Workbook()
    flags = {("Receivables", "Q4 2025"): "forward_filled"}
    refs = {k: "Assumptions!$B$1" for k in model.ASSUMPTION_BOUNDS}
    ws = book.active
    model.build_balance_sheet(ws, frames["BS"], refs, lay, flags)
    cell = ws[f"{lay.bal['Q4 2025']}{BS_ROW['Receivables']}"]
    assert "Carried forward" in cell.comment.text
    assert cell.fill.fgColor.rgb.endswith("F8CBAD")
    assert any("Receivables Q4 2025" in str(c.value) for c in ws["A"])


def test_validator_notices_an_unmarked_estimate(wb):
    results.clear()
    check_structure(wb, [("Income Statement", "Other Revenue", "Q4 2025")])
    assert [name for ok, name, _ in results if not ok] == [
        "Estimated and carried-forward cells are marked in the workbook"
    ]


def test_no_cost_of_revenue_line(wb):
    labels = [str(c.value) for c in wb["Income Statement"]["A"]]
    assert not [
        x for x in labels if x.strip() in ("Cost of Revenue", "Gross Profit", "Gross Margin")
    ]


def test_net_debt_ignores_securities_loaned(wb):
    formula = wb["Valuation"][f"B{VAL_ROW['Net Debt']}"].value
    col = [c.column_letter for c in wb["Balance Sheet"][3] if c.value == "Q4 2025"][0]
    assert f"{col}{BS_ROW['Corporate Debt']}" in formula
    assert f"{col}{BS_ROW['Securities Loaned']}" not in formula


def test_tax_has_one_sign_convention(wb, frames):
    """Expense is positive in actuals and the forecast formula."""
    ws = wb["Income Statement"]
    r = row_of(ws, "Tax Expense")
    assert ws.cell(r, col_of(ws, "Q4 2025")).value == frames["IS"].loc["Tax Provision", "Q4 2025"]
    assert str(ws.cell(r, col_of(ws, "FY2026E")).value).startswith("=MAX(")


def test_shares_are_a_count_not_dollars(wb):
    ws = wb["Assumptions"]
    cell = ws.cell(model.assumption_rows()["shares_diluted"], 2)
    assert cell.value == 917.7
    assert "$" not in cell.number_format


def test_axes_center_on_the_assumption(wb):
    """No typed-in axis values, so the center follows the scenario."""
    for sheet, rows in (
        ("Valuation", [VAL_ROW["grid_hdr"]]),
        ("Sensitivity Analysis", SENS_ROW.values()),
    ):
        for row in rows:
            for cell in (wb[sheet][f"D{row}"], wb[sheet][f"A{row + 3}"]):
                assert cell.value.startswith("=") and "Assumptions" in cell.value
                assert "+" not in cell.value


def test_layout_rows_are_unique():
    for layout in (IS_ROW, BS_ROW, CF_ROW, VAL_ROW):
        assert len(set(layout.values())) == len(layout)


# -- Scenarios --------------------------------------------------------------


@pytest.fixture()
def scenarios():
    return yaml.safe_load((REPO_ROOT / "config" / "scenarios.yaml").read_text())


def test_three_scenarios_and_base_is_empty(scenarios):
    assert set(scenarios) == set(model.SCENARIOS)
    assert not scenarios["base"]


def test_every_assumption_has_bounds():
    assert set(model.assumption_rows()) == set(model.ASSUMPTION_BOUNDS)


def test_bull_beats_base_beats_bear_in_every_year():
    """Cost ratios run the other way: lower is better."""

    def inputs(name):
        return {i[3]: i[1] for i in model.load_scenario(name) if i is not None and i[3]}

    bull, base, bear = (inputs(n) for n in ("bull", "base", "bear"))
    for y in (1, 2, 3, 4):
        assert bull[f"opex_pct_y{y}"] < base[f"opex_pct_y{y}"] < bear[f"opex_pct_y{y}"]
        for seg in ("txn", "ni"):
            key = f"{seg}_growth_y{y}"
            assert bull[key] > base[key] > bear[key]
        assert bull[f"other_growth_y{y}"] >= base[f"other_growth_y{y}"] > bear[f"other_growth_y{y}"]
    assert bull["wacc"] < base["wacc"] < bear["wacc"]


@pytest.mark.parametrize(
    "overrides, message",
    [
        ({"opex_pct": 0.38}, "unknown assumption"),
        ({"wacc": 0.9}, "outside"),
        ({"wacc": "12%"}, "not a number"),
    ],
)
def test_bad_scenario_values_are_rejected(overrides, message):
    with pytest.raises(ValueError, match=message):
        model.apply_scenario(overrides)


def test_forecast_years_follow_the_base_year():
    assert FCST_YEARS[0] == f"FY{model.LAST_ACTUAL_YEAR + 1}E"
