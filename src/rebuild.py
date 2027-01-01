"""
The model worked out a second time, in plain Python.

Nothing here reads a formula. The validator feeds it the workbook's own yellow cells and
actuals, and compares every number it returns with what the workbook calculated. The tests
feed it the raw snapshot and scenarios.yaml instead. A mistake has to be made twice, in two
different ways, to get past either one.

Cells on the statement sheets are keyed by (sheet, row label, period). The other sheets have
repeated labels, so those cells are keyed by (sheet, address). None means the workbook should
show "n/a".
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Mapping, Optional

import pandas as pd

from config import FCST_YEARS, LAST_ACTUAL_YEAR, SENS_ROW, VAL_ROW

IS, BS, CF = "Income Statement", "Balance Sheet", "Cash Flow"
SEGMENTS = ("Transaction-based Revenue", "Net Interest Revenue", "Other Revenue")
GROWTH = ("txn", "ni", "other")
QUARTERS = [f"Q{q} {LAST_ACTUAL_YEAR}" for q in (1, 2, 3, 4)]
COLUMNS = "BCDEF"  # the body of every 5x5 table

Inputs = Mapping[str, float]
StatementCells = dict[tuple[str, str, str], float]
SheetCells = dict[tuple[str, str], Optional[float]]


# ---------------------------------------------------------------------------
# Forecast
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Start:
    """What the forecast starts from: a year of revenue and the opening balance sheet."""

    segments: tuple[float, ...]
    cash: float
    restricted: float
    receivables: float
    payables: float
    securities_loaned: float
    debt: float
    equity: float

    @classmethod
    def from_frames(cls, inc: pd.DataFrame, bal: pd.DataFrame) -> Start:
        """From the model CSVs, or from tables with the same row names."""
        last = bal[QUARTERS[-1]]
        return cls(
            segments=tuple(float(inc.loc[s, QUARTERS].sum()) for s in SEGMENTS),
            cash=float(last["Cash & Cash Equivalents"]),
            restricted=float(last["Restricted Cash"]),
            receivables=float(last["Receivables"]),
            payables=float(last["Payables"]),
            securities_loaned=float(last["Securities Loaned"]),
            debt=float(last["Corporate Debt"]),
            equity=float(last["Stockholders' Equity"]),
        )

    @property
    def other_assets(self) -> float:
        """Everything the model does not track, net. A residual at the opening date only."""
        owed = self.payables + self.securities_loaned + self.debt + self.equity
        return owed - self.cash - self.restricted - self.receivables

    @property
    def net_debt(self) -> float:
        return self.debt - self.cash


@dataclass(frozen=True)
class Year:
    """One forecast year."""

    segments: tuple[float, ...]
    rev: float
    opex: float
    sbc: float
    oi: float
    other_income: float
    pretax: float
    tax: float
    ni: float
    da: float
    wc: float
    cfo: float
    capex: float
    fcf: float
    cash: float
    debt: float
    equity: float
    receivables: float
    payables: float
    other_assets: float

    @property
    def ebitda(self) -> float:
        return self.oi + self.sbc + self.da


def forecast(a: Inputs, start: Start) -> list[Year]:
    """The four forecast years."""
    years: list[Year] = []
    segments = start.segments
    cash, debt, equity = start.cash, start.debt, start.equity
    receivables, payables, other_assets = start.receivables, start.payables, start.other_assets
    for y in range(1, len(FCST_YEARS) + 1):
        segments = tuple(s * (1 + a[f"{g}_growth_y{y}"]) for s, g in zip(segments, GROWTH))
        rev = sum(segments)
        opex, sbc = rev * a[f"opex_pct_y{y}"], rev * a[f"sbc_pct_y{y}"]
        oi = rev - opex - sbc
        pretax = oi + a["other_income"]
        tax = max(pretax, 0) * a[f"tax_rate_y{y}"]
        ni = pretax - tax
        da, capex = rev * a["da_pct"], rev * a["capex_pct"]
        owed_to_us, owed_by_us = rev * a["recv_pct"], rev * a["pay_pct"]
        wc = (owed_by_us - payables) - (owed_to_us - receivables)
        receivables, payables = owed_to_us, owed_by_us
        cfo = ni + sbc + da + wc
        fcf = cfo - capex
        draw = max(0.0, a["min_cash"] - cash - fcf)
        cash, debt, equity = cash + fcf + draw, debt + draw, equity + ni + sbc
        other_assets += capex - da
        years.append(
            Year(
                segments=segments,
                rev=rev,
                opex=opex,
                sbc=sbc,
                oi=oi,
                other_income=a["other_income"],
                pretax=pretax,
                tax=tax,
                ni=ni,
                da=da,
                wc=wc,
                cfo=cfo,
                capex=capex,
                fcf=fcf,
                cash=cash,
                debt=debt,
                equity=equity,
                receivables=receivables,
                payables=payables,
                other_assets=other_assets,
            )
        )
    return years


def _ratios(
    rev: float, opex: float, sbc: float, oi: float, pretax: float, tax: float, ni: float
) -> dict[str, float]:
    """The margin rows, the same in actuals and forecast."""
    return {
        "Operating Margin": oi / rev,
        "Net Margin": ni / rev,
        "SBC % Revenue": sbc / rev,
        "OpEx % Revenue (ex. SBC)": opex / rev,
        "Tax % Pre-Tax Income": tax / pretax,
    }


def forecast_cells(a: Inputs, start: Start, years: list[Year]) -> StatementCells:
    """Every forecast cell on the three statement sheets."""
    out: StatementCells = {}
    last_year_revenue = sum(start.segments)
    out[IS, f"Memo: FY{LAST_ACTUAL_YEAR} Revenue (base for year 1)", FCST_YEARS[0]] = (
        last_year_revenue
    )
    opening_cash, opening_debt = start.cash, start.debt
    for period, y in zip(FCST_YEARS, years):
        inc = {
            **dict(zip(SEGMENTS, y.segments)),
            "Total Revenue": y.rev,
            "Operating Expenses (ex. SBC)": y.opex,
            "Stock-Based Compensation": y.sbc,
            "Total Operating Expenses": y.opex + y.sbc,
            "Operating Income": y.oi,
            "Other Income": y.other_income,
            "Pre-Tax Income": y.pretax,
            "Tax Expense": y.tax,
            "Net Income": y.ni,
            "Diluted Shares (millions)": a["shares_diluted"],
            "Diluted EPS ($)": y.ni / a["shares_diluted"],
            **_ratios(y.rev, y.opex, y.sbc, y.oi, y.pretax, y.tax, y.ni),
            "FCF Margin (forecast only)": y.fcf / y.rev,
            "Memo: Total Revenue Growth %": y.rev / last_year_revenue - 1,
        }
        bal = {
            "Cash & Cash Equivalents": y.cash,
            "Restricted Cash": start.restricted,
            "Receivables from Brokers": y.receivables,
            "Net Other Assets": y.other_assets,
            "Accounts Payable & Accrued": y.payables,
            "Securities Loaned (customer collateral)": start.securities_loaned,
            "Corporate Debt": y.debt,
            "Stockholders' Equity": y.equity,
            "All Cash + Receivables + Net Other Assets": y.cash
            + start.restricted
            + y.receivables
            + y.other_assets,
            "Liabilities + Equity": y.payables + start.securities_loaned + y.debt + y.equity,
            "Assets - Liabilities - Equity": 0.0,
            "Adj. EBITDA, trailing 12 months": y.ebitda,
            "Corporate Debt / EBITDA": y.debt / y.ebitda,
            "Net Debt / EBITDA (negative = net cash)": (y.debt - y.cash) / y.ebitda,
        }
        cash = {
            "Net Income": y.ni,
            "Stock-Based Compensation": y.sbc,
            "Depreciation & Amortization": y.da,
            "Change in Receivables & Payables": y.wc,
            "Cash from Operations": y.cfo,
            "Capital Expenditures": y.capex,
            "Free Cash Flow": y.fcf,
            "Beginning Cash (Balance Sheet)": opening_cash,
            "Net Borrowing (change in Corporate Debt)": y.debt - opening_debt,
            "Ending Cash (beginning + FCF + borrowing)": y.cash,
            "Balance Sheet Cash - Ending Cash": 0.0,
        }
        for sheet, rows in ((IS, inc), (BS, bal), (CF, cash)):
            out.update({(sheet, label, period): v for label, v in rows.items()})
        last_year_revenue, opening_cash, opening_debt = y.rev, y.cash, y.debt
    return out


# ---------------------------------------------------------------------------
# Actuals
# ---------------------------------------------------------------------------


def actual_cells(inc: pd.DataFrame, bal: pd.DataFrame, cash: pd.DataFrame) -> StatementCells:
    """Every actual on the three statement sheets, reported and worked out.

    A cell that is missing here must be blank in the workbook. A worked-out figure is NaN
    where the source has a gap.
    """
    cells: dict[tuple[str, str, str], float] = {}
    reported = {*inc.index, *bal.index, *cash.index} - {"Operating Expenses"}
    reported |= {
        "Total Operating Expenses",
        "Tax Expense",
        "Diluted Shares (millions)",
        "Receivables from Brokers",
        "Accounts Payable & Accrued",
        "Securities Loaned (customer collateral)",
    }

    def put(sheet: str, label: str, period: str, v: float) -> None:
        if pd.notna(v) or label not in reported:
            cells[sheet, label, period] = float(v)

    for q in inc.columns:
        c = inc[q]
        rev, sbc, ni, tax = (
            c[x]
            for x in ("Total Revenue", "Stock-Based Compensation", "Net Income", "Tax Provision")
        )
        total = c["Operating Expenses"]
        oi = rev - total
        pretax = ni + tax
        for label, v in {
            **{s: c[s] for s in SEGMENTS},
            "Total Revenue": rev,
            "Operating Expenses (ex. SBC)": total - sbc,
            "Stock-Based Compensation": sbc,
            "Total Operating Expenses": total,
            "Operating Income": oi,
            "Other Income": pretax - oi,
            "Pre-Tax Income": pretax,
            "Tax Expense": tax,
            "Net Income": ni,
            "Diluted Shares (millions)": c["Diluted Shares"],
            "Diluted EPS ($)": ni / c["Diluted Shares"],
            **_ratios(rev, total - sbc, sbc, oi, pretax, tax, ni),
        }.items():
            put(IS, label, q, v)

    for q in bal.columns:
        c = bal[q]
        assets = c["Cash & Cash Equivalents"] + c["Restricted Cash"] + c["Receivables"]
        owed = c["Payables"] + c["Securities Loaned"] + c["Corporate Debt"]
        for label, v in {
            "Cash & Cash Equivalents": c["Cash & Cash Equivalents"],
            "Restricted Cash": c["Restricted Cash"],
            "Receivables from Brokers": c["Receivables"],
            "Net Other Assets": owed + c["Stockholders' Equity"] - assets,
            "Accounts Payable & Accrued": c["Payables"],
            "Securities Loaned (customer collateral)": c["Securities Loaned"],
            "Corporate Debt": c["Corporate Debt"],
            "Stockholders' Equity": c["Stockholders' Equity"],
        }.items():
            put(BS, label, q, v)

        end = list(inc.columns).index(q) + 1 if q in inc.columns else 0
        window = list(inc.columns[max(end - 4, 0) : end])
        if len(window) == 4 and set(window) <= set(cash.columns):
            ebitda = float(
                (inc.loc["Total Revenue", window] - inc.loc["Operating Expenses", window]).sum()
                + inc.loc["Stock-Based Compensation", window].sum()
                + cash.loc["Depreciation & Amortization", window].sum()
            )
            debt = c["Corporate Debt"]
            put(BS, "Adj. EBITDA, trailing 12 months", q, ebitda)
            put(BS, "Corporate Debt / EBITDA", q, debt / ebitda)
            put(
                BS,
                "Net Debt / EBITDA (negative = net cash)",
                q,
                (debt - c["Cash & Cash Equivalents"]) / ebitda,
            )

    for q in cash.columns:
        c = cash[q]
        for label in (
            "Net Income",
            "Stock-Based Compensation",
            "Depreciation & Amortization",
            "Cash from Operations",
            "Capital Expenditures",
            "Free Cash Flow",
        ):
            put(CF, label, q, c[label])
        before = list(bal.columns).index(q) - 1 if q in bal.columns else -1
        if before < 0:
            continue
        prev, now = bal.iloc[:, before], bal[q]
        borrowed = now["Corporate Debt"] - prev["Corporate Debt"]
        ending = prev["Cash & Cash Equivalents"] + c["Free Cash Flow"]
        ending += 0 if pd.isna(borrowed) else borrowed
        put(CF, "Beginning Cash (Balance Sheet)", q, prev["Cash & Cash Equivalents"])
        put(CF, "Net Borrowing (change in Corporate Debt)", q, borrowed)
        put(CF, "Ending Cash (beginning + FCF + borrowing)", q, ending)
        put(CF, "Balance Sheet Cash - Ending Cash", q, now["Cash & Cash Equivalents"] - ending)
    return cells


def last_year_ratios(inc: pd.DataFrame, bal: pd.DataFrame, cash: pd.DataFrame) -> Inputs:
    """The "actual" column on the Assumptions sheet: assumption key -> last year's figure."""
    fy, last = inc[QUARTERS].sum(axis=1), bal[QUARTERS[-1]]
    flows = cash[QUARTERS].sum(axis=1)
    rev = fy["Total Revenue"]
    pretax = fy["Net Income"] + fy["Tax Provision"]
    out = {
        "opex_pct_y1": (fy["Operating Expenses"] - fy["Stock-Based Compensation"]) / rev,
        "sbc_pct_y1": fy["Stock-Based Compensation"] / rev,
        "tax_rate_y1": fy["Tax Provision"] / pretax,
        "other_income": pretax - (rev - fy["Operating Expenses"]),
        "da_pct": flows["Depreciation & Amortization"] / rev,
        "capex_pct": flows["Capital Expenditures"] / rev,
        "recv_pct": last["Receivables"] / rev,
        "pay_pct": last["Payables"] / rev,
        "shares_diluted": inc.loc["Diluted Shares", QUARTERS[-1]],
    }
    prior = [q.replace(str(LAST_ACTUAL_YEAR), str(LAST_ACTUAL_YEAR - 1)) for q in QUARTERS]
    if set(prior) <= set(inc.columns):
        for segment, g in zip(SEGMENTS, GROWTH):
            out[f"{g}_growth_y1"] = fy[segment] / inc.loc[segment, prior].sum() - 1
    return {k: float(v) for k, v in out.items()}


# ---------------------------------------------------------------------------
# Valuation
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Dcf:
    """One DCF. The terminal figures are None when WACC is not above terminal growth."""

    flows: list[float]
    pv_flows: list[float]
    pv: float
    normal_fcf: float  # last year's FCF, with D&A set equal to capex
    terminal: Optional[float]
    pv_terminal: Optional[float]
    ev: Optional[float]
    price: Optional[float]


def discounting(a: Inputs) -> tuple[list[float], list[float]]:
    """Discount periods in years, and discount factors."""
    periods = [i + 1 - 0.5 * a["mid_year"] for i in range(len(FCST_YEARS))]
    return periods, [1 / (1 + a["wacc"]) ** n for n in periods]


def dcf(a: Inputs, start: Start, years: list[Year], sbc_is_cost: bool = False) -> Dcf:
    """Value at the end of the last actual year."""
    _, factors = discounting(a)
    flows = [y.fcf - (y.sbc if sbc_is_cost else 0) for y in years]
    pv_flows = [f * d for f, d in zip(flows, factors)]
    normal = flows[-1] - years[-1].da + years[-1].capex
    pv, spread = sum(pv_flows), a["wacc"] - a["terminal_growth"]
    if round(spread, 6) <= 0:
        return Dcf(flows, pv_flows, pv, normal, None, None, None, None)
    terminal = normal * (1 + a["terminal_growth"]) / spread
    ev = pv + terminal * factors[-1]
    price = (ev - start.net_debt) / a["shares_diluted"]
    return Dcf(flows, pv_flows, pv, normal, terminal, terminal * factors[-1], ev, price)


def headline(a: Inputs, start: Start) -> float:
    """DCF value per share with SBC added back. Needs WACC above terminal growth."""
    price = dcf(a, start, forecast(a, start)).price
    if price is None:
        raise ValueError("WACC must be above terminal growth")
    return price


def valuation_cells(
    a: Inputs, start: Start, years: list[Year], wacc_step: float, growth_step: float
) -> SheetCells:
    """Every number on the Valuation sheet."""
    R, last = VAL_ROW, years[-1]
    out: dict[str, Optional[float]] = {}
    periods, factors = discounting(a)
    added, cost = dcf(a, start, years), dcf(a, start, years, sbc_is_cost=True)
    exit_factor = 1 / (1 + a["wacc"]) ** len(years)

    for i, L in enumerate("BCDE"):
        for key, v in (
            ("FCF", added.flows[i]),
            ("FCF ex SBC", cost.flows[i]),
            ("Period", periods[i]),
            ("Factor", factors[i]),
            ("PV FCF", added.pv_flows[i]),
            ("PV FCF ex SBC", cost.pv_flows[i]),
        ):
            out[f"{L}{R[key]}"] = v

    for L, d in (("B", added), ("C", cost)):
        # The DCF's terminal value as of 12/31 of the last year, like an exit value.
        at_exit = None if d.pv_terminal is None else d.pv_terminal / exit_factor
        for key, value in (
            ("Sum PV", d.pv),
            ("Norm FCF", d.normal_fcf),
            ("TV", d.terminal),
            ("PV TV", d.pv_terminal),
            ("EV", d.ev),
            ("TV Share", None if d.ev is None or d.pv_terminal is None else d.pv_terminal / d.ev),
            ("Net Debt", start.net_debt),
            ("Equity", None if d.ev is None else d.ev - start.net_debt),
            ("Price", d.price),
            ("TV EBITDA", None if at_exit is None else at_exit / last.ebitda),
            ("TV Revenue", None if at_exit is None else at_exit / last.rev),
        ):
            out[f"{L}{R[key]}"] = value

    exits = []
    for L, metric, multiple in (
        ("B", last.ebitda, a["exit_ebitda_mult"]),
        ("C", last.rev, a["exit_rev_mult"]),
    ):
        exit_ev = metric * multiple
        today = exit_ev * exit_factor + added.pv
        price = (today - start.net_debt) / a["shares_diluted"]
        exits.append(price)
        # The growth rate at which the DCF's own terminal value would equal this exit value.
        flow = added.normal_fcf * factors[-1] / exit_factor
        for key, v in (
            ("Exit Metric", metric),
            ("Exit Multiple", multiple),
            ("Exit EV", exit_ev),
            ("Exit Factor", exit_factor),
            ("PV Exit EV", exit_ev * exit_factor),
            ("Exit PV FCF", added.pv),
            ("Exit EV Today", today),
            ("Exit Net Debt", start.net_debt),
            ("Exit Equity", today - start.net_debt),
            ("Exit Price", price),
            ("Exit Growth", (exit_ev * a["wacc"] - flow) / (exit_ev + flow)),
        ):
            out[f"{L}{R[key]}"] = v

    market = a["market_price"]
    for key, price_ in zip(
        ("Sum DCF", "Sum DCF ex SBC", "Sum EBITDA", "Sum Revenue"),
        (added.price, cost.price, *exits),
    ):
        out[f"B{R[key]}"] = price_
        out[f"C{R[key]}"] = market if market > 0 else None
        out[f"D{R[key]}"] = price_ / market - 1 if price_ is not None and market > 0 else None

    axis = R["grid_hdr"]
    out[f"B{axis - 1}"], out[f"C{axis - 1}"] = wacc_step, growth_step
    for i in range(5):
        wacc = a["wacc"] + (i - 2) * wacc_step
        growth = a["terminal_growth"] + (i - 2) * growth_step
        out[f"A{axis + 1 + i}"], out[f"{COLUMNS[i]}{axis}"] = wacc, growth
        for j, L in enumerate(COLUMNS):
            case = {**a, "wacc": wacc, "terminal_growth": a["terminal_growth"]}
            case["terminal_growth"] += (j - 2) * growth_step
            out[f"{L}{axis + 1 + i}"] = dcf(case, start, years).price
    return {("Valuation", ref): v for ref, v in out.items()}


# ---------------------------------------------------------------------------
# Sensitivity tables
# ---------------------------------------------------------------------------


def sensitivity_cells(
    a: Inputs, start: Start, txn_step: float, opex_step: float, ni_step: float
) -> SheetCells:
    """Every number on the Sensitivity Analysis sheet, by running the whole model per cell."""
    steps = {"txn_growth_y1": txn_step, "opex_pct_y1": opex_step, "ni_growth_y1": ni_step}
    out: dict[str, Optional[float]] = {"B3": txn_step, "C3": opex_step, "D3": ni_step}
    for table, attr, down, across in (
        ("FCF", "fcf", "txn_growth_y1", "opex_pct_y1"),
        ("Net Income", "ni", "txn_growth_y1", "opex_pct_y1"),
        ("Total Revenue", "rev", "ni_growth_y1", "txn_growth_y1"),
    ):
        axis = SENS_ROW[table]
        for i in range(5):
            row = {**a, down: a[down] + (i - 2) * steps[down]}
            out[f"A{axis + 1 + i}"] = row[down]
            out[f"{COLUMNS[i]}{axis}"] = a[across] + (i - 2) * steps[across]
            if table != "Total Revenue":  # the revenue helper column
                out[f"G{axis + 1 + i}"] = forecast(row, start)[0].rev
            for j, L in enumerate(COLUMNS):
                case = {**row, across: a[across] + (j - 2) * steps[across]}
                out[f"{L}{axis + 1 + i}"] = getattr(forecast(case, start)[0], attr)
    return {("Sensitivity Analysis", ref): v for ref, v in out.items()}
