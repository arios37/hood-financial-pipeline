"""Extractor unit tests on synthetic CompanyFacts data. No network."""

from __future__ import annotations

import math

import pandas as pd
import pytest

from src import hood_sec_extract_v3 as x


def fact(start, end, val, fp, form, filed):
    d = {"end": end, "val": val, "fp": fp, "form": form, "filed": filed}
    if start:
        d["start"] = start
    return d


def facts(**tags):
    return {"facts": {"us-gaap": {t: {"units": {"USD": v}} for t, v in tags.items()}}}


Q1 = fact("2025-01-01", "2025-03-31", 110, "Q1", "10-Q", "2025-05-01")
Q2 = fact("2025-04-01", "2025-06-30", 120, "Q2", "10-Q", "2025-08-01")
H1 = fact("2025-01-01", "2025-06-30", 230, "Q2", "10-Q", "2025-08-01")
Q3 = fact("2025-07-01", "2025-09-30", 130, "Q3", "10-Q", "2025-11-01")
M9 = fact("2025-01-01", "2025-09-30", 360, "Q3", "10-Q", "2025-11-01")
FY = fact("2025-01-01", "2025-12-31", 500, "FY", "10-K", "2026-02-15")


def by_end(df, col):
    return dict(zip(df["end"].dt.strftime("%Y-%m-%d"), df[col]))


# -- Balance sheet ----------------------------------------------------------


def balances(*pairs):
    return [fact(None, *p) for p in pairs]


def test_balance_sheet_keeps_year_end_from_the_10k():
    """The December balance is tagged fp=FY and only exists in the 10-K."""
    data = facts(
        StockholdersEquity=balances(
            ("2025-06-30", 120, "Q2", "10-Q", "2025-08-01"),
            ("2025-09-30", 130, "Q3", "10-Q", "2025-11-01"),
            ("2025-12-31", 999, "FY", "10-K", "2026-02-15"),
        )
    )
    wide, _ = x.build_companyfacts_statement(
        data,
        [
            x.LineSpec("Total Equity", ["StockholdersEquity"]),
            x.LineSpec("Securities Loaned", ["SecuritiesLoaned"]),
        ],
    )
    row = wide.set_index("Line Item").loc["Total Equity"]
    assert row["2025-12-31"] == 999
    assert row["2025-09-30"] == 130


def test_balance_sheet_uses_latest_filing_for_a_restated_date():
    data = facts(
        StockholdersEquity=balances(
            ("2024-12-31", 100, "FY", "10-K", "2025-02-15"),
            ("2024-12-31", 101, "Q1", "10-Q", "2025-05-01"),
        )
    )
    assert by_end(x.extract_fact_all(data, "StockholdersEquity"), "StockholdersEquity") == {
        "2024-12-31": 101
    }


def test_overlapping_debt_tags_are_not_added_up():
    d = balances(("2025-09-30", 500, "Q3", "10-Q", "2025-11-01"))
    data = facts(LongTermDebt=d, LongTermDebtNoncurrent=d)
    got = x.coalesce_tags_by_end(data, ["LongTermDebt", "LongTermDebtNoncurrent"])
    assert got["value"].tolist() == [500]


# -- Q4 from the annual figure ----------------------------------------------


@pytest.mark.parametrize("order", [[Q1, H1, Q2, M9, Q3, FY], [Q1, Q2, H1, Q3, M9, FY]])
def test_q4_is_annual_less_three_quarters_in_any_order(order):
    """3-month and YTD facts share an end date and fp. Only the length differs."""
    got = by_end(x.derive_q4_from_annual(facts(Revenues=order), "Revenues"), "Revenues")
    assert got == {"2025-03-31": 110, "2025-06-30": 120, "2025-09-30": 130, "2025-12-31": 140}


def test_q4_is_not_derived_when_a_quarter_is_missing():
    data = facts(Revenues=[Q1, H1, M9, Q3, FY])
    got = by_end(x.derive_q4_from_annual(data, "Revenues"), "Revenues")
    assert "2025-12-31" not in got
    assert "2025-06-30" not in got, "the 6-month figure is not a quarter"


def test_q4_missing_tag_gives_empty_frame():
    assert x.derive_q4_from_annual(facts(), "Revenues").empty


# -- Year to date to quarterly ----------------------------------------------


def test_ytd_facts_ignore_three_month_facts_with_the_same_end_date():
    data = facts(CFO=[Q1, H1, Q2, M9, Q3, FY])
    ytd = x.extract_fact_all(data, "CFO", ytd_only=True)
    assert ytd["CFO"].tolist() == [110, 230, 360, 500]
    assert x.ytd_to_quarterly(ytd, "CFO")["CFO"].tolist() == [110, 120, 130, 140]


def test_ytd_gap_gives_blank_not_a_two_quarter_number():
    df = pd.DataFrame(
        {"end": ["2023-09-30", "2023-12-31", "2024-03-31", "2024-09-30"], "c": [300, 400, 90, 250]}
    )
    got = x.ytd_to_quarterly(df, "c")["c"].tolist()
    assert math.isnan(got[0]), "9 months with no June figure is not a quarter"
    assert got[1:3] == [100, 90]
    assert math.isnan(got[3])


# -- The whole CompanyFacts step, offline -----------------------------------


def test_companyfacts_pipeline_wiring(monkeypatch):
    """Run the live code path on made-up filings, with the network calls replaced."""

    def flow(q1, q2, q3, fy):
        out = []
        for (s, e, v, fp, form, filed), val in zip(
            [
                ("2025-01-01", "2025-03-31", 0, "Q1", "10-Q", "2025-05-01"),
                ("2025-04-01", "2025-06-30", 0, "Q2", "10-Q", "2025-08-01"),
                ("2025-07-01", "2025-09-30", 0, "Q3", "10-Q", "2025-11-01"),
                ("2025-01-01", "2025-12-31", 0, "FY", "10-K", "2026-02-15"),
            ],
            (q1, q2, q3, fy),
        ):
            out.append(fact(s, e, val, fp, form, filed))
        return out

    def ytd(q1, h1, m9, fy):
        return [
            fact("2025-01-01", e, v, fp, form, filed)
            for v, (e, fp, form, filed) in zip(
                (q1, h1, m9, fy),
                [
                    ("2025-03-31", "Q1", "10-Q", "2025-05-01"),
                    ("2025-06-30", "Q2", "10-Q", "2025-08-01"),
                    ("2025-09-30", "Q3", "10-Q", "2025-11-01"),
                    ("2025-12-31", "FY", "10-K", "2026-02-15"),
                ],
            )
        ]

    def bal(*vals):
        return balances(
            *[
                (e, v, fp, form, filed)
                for v, (e, fp, form, filed) in zip(
                    vals,
                    [
                        ("2025-09-30", "Q3", "10-Q", "2025-11-01"),
                        ("2025-12-31", "FY", "10-K", "2026-02-15"),
                    ],
                )
            ]
        )

    data = facts(
        Revenues=flow(10, 20, 30, 100),
        OperatingExpenses=flow(5, 6, 7, 25),
        IncomeTaxExpenseBenefit=flow(1, 1, 1, 4),
        NetIncomeLoss=flow(4, 13, 22, 71),
        ShareBasedCompensation=ytd(1, 3, 6, 10),
        DepreciationDepletionAndAmortization=ytd(2, 4, 6, 9),
        NetCashProvidedByUsedInOperatingActivities=ytd(7, 9, 30, 20),
        PaymentsToAcquireProductiveAssets=ytd(1, 2, 3, 5),
        CashAndCashEquivalentsAtCarryingValue=bal(50, 60),
        StockholdersEquity=bal(70, 80),
        SecuritiesLoaned=bal(900, 800),
        LongTermDebt=bal(3, 4),
    )
    data["facts"]["us-gaap"]["WeightedAverageNumberOfDilutedSharesOutstanding"] = {
        "units": {"shares": flow(100, 101, 102, 101)}
    }
    monkeypatch.setattr(x, "get_companyfacts", lambda cik: data)
    monkeypatch.setattr(
        x,
        "get_last_10q_accessions",
        lambda cik, n: [("c", "2025-09-30"), ("b", "2025-06-30"), ("a", "2025-03-31")],
    )
    monkeypatch.setattr(
        x,
        "extract_revenue_segments",
        lambda accn, **kw: {
            "Transaction-based Revenue": 1.0,
            "Net Interest Revenue": 2.0,
            "Other Revenue": 3.0,
        },
    )

    is_tbl, bs_tbl, cf_tbl, report = x.run_companyfacts_pipeline("HOOD", "0", 10)
    q4 = "2025-12-31"
    inc, bs, cf = (t.set_index("Line Item") for t in (is_tbl, bs_tbl, cf_tbl))
    assert inc.loc["Total Revenue", q4] == 40
    assert inc.loc["Operating Expenses", q4] == 7
    assert inc.loc["Tax Provision", q4] == 1
    assert inc.loc["Stock-Based Compensation", q4] == 4
    assert pd.isna(inc.loc["Diluted Shares", q4])
    assert inc.loc["Diluted Shares", "2025-09-30"] == 102
    assert cf.loc["Depreciation & Amortization", q4] == 3
    assert cf.loc["Cash From Operations (CFO)", q4] == -10
    assert cf.loc["Free Cash Flow", q4] == -12
    assert bs.loc["Total Equity", q4] == 80
    assert bs.loc["Securities Loaned", q4] == 800
    assert bs.loc["Corporate Debt", q4] == 4
    assert "Cost of Revenue" not in inc.index


# -- Revenue segments from the filing's workbook ----------------------------


def revenue_note(path):
    """A small copy of the revenue note's layout, in $ millions."""
    rows = [
        ["Transaction-based revenues", None],
        ["Total transaction-based revenues", 730],
        ["Net interest revenues", None],
        ["Total net interest revenues", 456],
        ["Other revenues", None],
        ["Total other revenues", 88],
        ["Total net revenues", 1274],
    ]
    pd.DataFrame(rows).to_excel(
        path, sheet_name="REVENUES - Schedule of Revenue", header=False, index=False
    )


def test_segments_are_read_from_a_downloaded_workbook(monkeypatch, tmp_path):
    downloads = []

    def download(url, out_path):
        downloads.append(url)
        revenue_note(out_path)

    monkeypatch.setattr(x, "list_accession_files", lambda cik, accn: ["Financial_Report.xlsx"])
    monkeypatch.setattr(x, "download_file", download)
    for _ in range(2):  # the second call reuses the file
        assert x.extract_revenue_segments("1-2-3", out_dir=str(tmp_path), cik10="1") == {
            "Transaction-based Revenue": 730e6,
            "Net Interest Revenue": 456e6,
            "Other Revenue": 88e6,
        }
    assert len(downloads) == 1


def test_segments_fall_back_to_the_html_page(monkeypatch, tmp_path):
    def no_workbook(url):
        raise RuntimeError("Failed GET JSON")

    page = (
        "<td>Total transaction-based revenues</td><td>$ 730</td>"
        "<td>Total net interest revenues</td><td>456</td>"
        "<td>Total net revenues</td><td>1,274</td>"
    )
    monkeypatch.setattr(x, "get_json", no_workbook)
    monkeypatch.setattr(x, "_find_revenue_disagg_htm_url", lambda cik, accn: "page")
    monkeypatch.setattr(x, "get_text", lambda url: page)
    got = x.extract_revenue_segments("1-2-3", out_dir=str(tmp_path), cik10="1")
    assert list(got.values()) == [730e6, 456e6, 88e6]
