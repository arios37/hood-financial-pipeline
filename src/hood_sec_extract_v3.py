"""
Pulls Robinhood's (HOOD) filings from SEC EDGAR and writes raw statement CSVs.

  1. Finds the company's most recent 10-Q filings.
  2. Reads the SEC's CompanyFacts data, which holds every XBRL number in every 10-Q and
     10-K. Balances are taken as filed. Year-to-date cash flow items are differenced into
     quarters. Q4 is the 10-K full year less Q1 to Q3.
  3. Reads the three revenue segments from the revenue note of each 10-Q, because XBRL
     does not tag them separately. Q4 has no 10-Q, so its segments stay blank here.

OUTPUTS (data/), in US dollars, one column per period end, newest first. N is the
--quarters value, and the transform reads the 10Q files.
  {TICKER}_companyfacts_IS_{N}Q.csv     income statement
  {TICKER}_companyfacts_BS_{N}Q.csv     balance sheet
  {TICKER}_companyfacts_CF_{N}Q.csv     cash flow
  {TICKER}_companyfacts_tag_report.csv  which XBRL tag each line came from

Securities loaned (customer collateral) and corporate debt are separate rows.

RUN
  python -m src.hood_sec_extract_v3 --ticker HOOD --quarters 10
"""

from __future__ import annotations

import argparse
import logging
import os
import re
import sys
import time
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import List, Optional, Tuple

import pandas as pd
import requests

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Paths and HTTP settings
# ---------------------------------------------------------------------------

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from config import DATA_DIR, REPO_ROOT, TICKER

DATA_DIR.mkdir(parents=True, exist_ok=True)


# The SEC asks every script to say who is calling. Set this to your name and email:
#   export SEC_USER_AGENT="Your Name your@email.com"
USER_AGENT = os.environ.get(
    "SEC_USER_AGENT",
    "HOOD-Financial-Pipeline github.com/arios37/hood-financial-pipeline",
)
HEADERS_JSON = {
    "User-Agent": USER_AGENT,
    "Accept-Encoding": "gzip, deflate",
    "Accept": "application/json,text/html,*/*",
}
HEADERS_BYTES = {
    "User-Agent": USER_AGENT,
    "Accept-Encoding": "gzip, deflate",
    "Accept": "*/*",
}
TIMEOUT_S = 45
PAUSE_S = 0.35

# What a download can raise. The get_ helpers raise RuntimeError once they run out of tries.
FETCH_ERRORS = (
    requests.exceptions.RequestException,
    RuntimeError,
    OSError,
    ValueError,
    KeyError,
    zipfile.BadZipFile,
)


# ---------------------------------------------------------------------------
# HTTP requests, with retries
# ---------------------------------------------------------------------------


def _retry_sleep(attempt: int) -> None:
    """Exponential backoff: sleep proportional to attempt number, capped at 30s."""
    time.sleep(min(1.25 * (2**attempt), 30.0))


def get_json(url: str) -> dict:
    """GET a URL and parse the body as JSON, with retries."""
    last_err = None
    for attempt in range(1, 7):
        try:
            r = requests.get(url, headers=HEADERS_JSON, timeout=TIMEOUT_S)
            if r.status_code in (429, 503):
                _retry_sleep(attempt)
                continue
            r.raise_for_status()
            time.sleep(PAUSE_S)
            return r.json()
        except requests.exceptions.RequestException as e:
            last_err = e
            time.sleep(1.0 * attempt)
    raise RuntimeError(f"Failed GET JSON {url}. Last error: {last_err}")


def get_text(url: str) -> str:
    """GET a URL and return the body as text, with retries."""
    last_err = None
    for attempt in range(1, 7):
        try:
            r = requests.get(url, headers=HEADERS_BYTES, timeout=TIMEOUT_S)
            if r.status_code in (429, 503):
                _retry_sleep(attempt)
                continue
            r.raise_for_status()
            time.sleep(PAUSE_S)
            return r.text
        except requests.exceptions.RequestException as e:
            last_err = e
            time.sleep(1.0 * attempt)
    raise RuntimeError(f"Failed GET text {url}. Last error: {last_err}")


def get_bytes(url: str) -> bytes:
    """GET a URL and return the raw body, with retries."""
    last_err = None
    for attempt in range(1, 7):
        try:
            r = requests.get(url, headers=HEADERS_BYTES, timeout=TIMEOUT_S)
            if r.status_code in (429, 503):
                _retry_sleep(attempt)
                continue
            r.raise_for_status()
            time.sleep(PAUSE_S)
            return r.content
        except requests.exceptions.RequestException as e:
            last_err = e
            time.sleep(1.0 * attempt)
    raise RuntimeError(f"Failed GET bytes {url}. Last error: {last_err}")


def download_file(url: str, out_path: str) -> None:
    """Save a URL to out_path, creating the folder if needed."""
    data = get_bytes(url)
    dirname = os.path.dirname(out_path)
    if dirname:
        os.makedirs(dirname, exist_ok=True)
    with open(out_path, "wb") as f:
        f.write(data)


# ---------------------------------------------------------------------------
# Finding the filings
# ---------------------------------------------------------------------------


def get_cik_from_ticker(ticker: str) -> str:
    """Return the 10-digit SEC company number (CIK) for a ticker.

    Looks in the two ticker files the SEC publishes, then in the manual map.
    Raises ValueError if the ticker is in neither.
    """
    t = ticker.upper().strip()

    # Manual fallback for tickers not yet in SEC APIs or known edge cases.
    # Update this map to add custom tickers.
    manual = {
        "HOOD": "0001783879",
    }

    mapping_urls = [
        "https://www.sec.gov/files/company_tickers_exchange.json",
        "https://www.sec.gov/files/company_tickers.json",
    ]

    for url in mapping_urls:
        try:
            data = get_json(url)
            # First format: data["data"] is a list of [cik, ticker, ...] rows
            if isinstance(data, dict) and "data" in data and isinstance(data["data"], list):
                for row in data["data"]:
                    if len(row) >= 2 and str(row[1]).upper() == t:
                        return str(row[0]).zfill(10)
            # Second format: data is a dict of {index: {ticker, cik_str, ...}}
            if isinstance(data, dict) and all(isinstance(v, dict) for v in data.values()):
                for _, rec in data.items():
                    if str(rec.get("ticker", "")).upper() == t:
                        return str(rec["cik_str"]).zfill(10)
        except (ValueError, KeyError):
            continue

    if t in manual:
        return manual[t]

    raise ValueError(f"Could not resolve CIK for ticker '{t}'. Add it to manual map.")


def get_last_10q_accessions(cik10: str, n: int) -> List[Tuple[str, str]]:
    """Return the n most recent 10-Q filings as (accession number, report date), newest first.

    Raises RuntimeError if the company has none.
    """
    sub = get_json(f"https://data.sec.gov/submissions/CIK{cik10}.json")
    recent = sub.get("filings", {}).get("recent", {})
    forms = recent.get("form", [])
    accns = recent.get("accessionNumber", [])
    report_dates = recent.get("reportDate", [])

    out = []
    for form, accn, rdate in zip(forms, accns, report_dates):
        if form == "10-Q":
            out.append((accn, rdate))
        if len(out) >= n:
            break
    if not out:
        raise RuntimeError("No 10-Q filings found in recent submissions list.")
    return out


def accession_base(cik10: str, accn: str) -> str:
    """Folder URL of one filing in the EDGAR archive, without a trailing slash."""
    cik_int = str(int(cik10))
    accn_nodash = accn.replace("-", "")
    return f"https://www.sec.gov/Archives/edgar/data/{cik_int}/{accn_nodash}"


def list_accession_files(cik10: str, accn: str) -> List[str]:
    """Names of the files in a filing's folder."""
    idx = get_json(f"{accession_base(cik10, accn)}/index.json")
    items = idx.get("directory", {}).get("item", [])
    return [it.get("name", "") for it in items if it.get("name")]


def find_best_xlsx(cik10: str, accn: str) -> Optional[str]:
    """URL of a filing's Financial_Report.xlsx, or the closest thing to it.

    Without one, takes the .xlsx with "financial" or "report" in its name, then the
    shortest name. Returns None if the filing has no .xlsx.
    """
    base = accession_base(cik10, accn)
    files = list_accession_files(cik10, accn)
    lower = {f.lower(): f for f in files}

    # Preferred: exact financial_report.xlsx
    if "financial_report.xlsx" in lower:
        return f"{base}/{lower['financial_report.xlsx']}"

    candidates = [f for f in files if f.lower().endswith(".xlsx")]
    if candidates:
        ranked = sorted(
            candidates,
            key=lambda x: (
                0 if ("financial" in x.lower() or "report" in x.lower()) else 1,
                len(x),
            ),
        )
        return f"{base}/{ranked[0]}"
    return None


# ---------------------------------------------------------------------------
# CompanyFacts and revenue segments
# ---------------------------------------------------------------------------


def get_companyfacts(cik10: str) -> dict:
    """Every XBRL fact the company has filed, as one JSON document."""
    return get_json(f"https://data.sec.gov/api/xbrl/companyfacts/CIK{cik10}.json")


def extract_fact_all(
    companyfacts: dict,
    tag: str,
    taxonomy: str = "us-gaap",
    unit: str = "USD",
    forms: Optional[List[str]] = None,
    ytd_only: bool = False,
) -> pd.DataFrame:
    """One value per period end for a tag, from 10-Q and 10-K filings.

    The fp field is not used as a filter: it describes the filing, not the fact. A
    December balance sheet only appears in a 10-K (fp=FY) until the next 10-Q repeats
    it as a comparative, so filtering on fp=Q* drops the latest year end.

    ytd_only keeps only facts that start on January 1 of the year they end in. Use it
    before ytd_to_quarterly, so that a 3-month fact sharing an end date with the
    year-to-date fact cannot replace it.

    Returns columns [end, tag], oldest first. The latest filing wins for each date.
    """
    if forms is None:
        forms = ["10-Q", "10-K"]

    empty = pd.DataFrame({"end": pd.to_datetime([]), tag: []})
    units = companyfacts.get("facts", {}).get(taxonomy, {}).get(tag, {}).get("units", {})
    if unit not in units:
        return empty

    df = pd.DataFrame(units[unit]).copy()
    if "form" in df.columns:
        df = df[df["form"].isin(forms)].copy()

    df["end"] = pd.to_datetime(df["end"], errors="coerce")
    if "filed" in df.columns:
        df["filed"] = pd.to_datetime(df["filed"], errors="coerce")
    df = df.dropna(subset=["end"])

    if ytd_only:
        if "start" not in df.columns:
            return empty
        start = pd.to_datetime(df["start"], errors="coerce")
        df = df[(start.dt.month == 1) & (start.dt.day == 1) & (start.dt.year == df["end"].dt.year)]

    sort_cols = ["end"] + (["filed"] if "filed" in df.columns else [])
    df = df.sort_values(sort_cols).drop_duplicates(subset=["end"], keep="last")

    df = df.rename(columns={"val": tag})
    return df[["end", tag]].sort_values("end")


def coalesce_tags_by_end(
    companyfacts: dict,
    tags: List[str],
    taxonomy: str = "us-gaap",
    unit: str = "USD",
    ytd_only: bool = False,
) -> pd.DataFrame:
    """One series from several candidate tags: the first tag with a value wins at each date.

    Returns columns [end, value].
    """
    merged = None
    for tag in tags:
        s = extract_fact_all(companyfacts, tag, taxonomy=taxonomy, unit=unit, ytd_only=ytd_only)
        merged = s if merged is None else merged.merge(s, on="end", how="outer")

    if merged is None or merged.empty:
        return pd.DataFrame(columns=["end", "value"])

    merged = merged.sort_values("end")
    tag_cols = [t for t in tags if t in merged.columns]
    merged["value"] = (
        merged[tag_cols].apply(pd.to_numeric, errors="coerce").bfill(axis=1).iloc[:, 0]
    )
    return merged[["end", "value"]]


def ytd_to_quarterly(df: pd.DataFrame, col: str) -> pd.DataFrame:
    """Turn a year-to-date series into quarters by differencing.

    Cash flow items are reported year to date: the Q2 filing holds 6 months, Q3 holds 9
    and the 10-K holds 12. Each quarter is this value less the one three months earlier.
    Q1 is taken as is. Assumes a calendar fiscal year.

    If the prior quarter is missing the result is blank. Differencing across a gap would
    put two or three quarters of cash flow into one.
    """
    out = df.copy()
    out["end"] = pd.to_datetime(out["end"], errors="coerce")
    out[col] = pd.to_numeric(out[col], errors="coerce")
    out = out.dropna(subset=["end"]).sort_values("end").reset_index(drop=True)

    ytd = {(e.year, e.month): v for e, v in zip(out["end"], out[col])}
    quarterly = []
    for (year, month), value in ytd.items():
        if month == 3:
            quarterly.append(value)
        elif month in (6, 9, 12):
            quarterly.append(value - ytd.get((year, month - 3), float("nan")))
        else:
            quarterly.append(float("nan"))
    out[col] = quarterly
    return out


def _find_revenue_disagg_sheet(xl) -> Optional[str]:
    """Name of the revenue note's detail sheet in a 10-Q workbook, or None.

    The name has changed: "REVENUES - Revenue Disaggregate" in 2022 and 2023,
    "REVENUES - Schedule of Revenue" from 2024.
    """
    for name in xl.sheet_names:
        n = name.upper()
        if "REVENUES" in n and ("DISAGGREG" in n or "SCHEDULE OF REV" in n):
            return name
    return None


def parse_revenue_disagg_sheet(df: pd.DataFrame) -> dict:
    """Read the three revenue segments, in dollars, from the revenue note's sheet.

    Column 1 is the current 3-month period. Net interest has its own named total. The
    other two totals are only trusted within 3 rows of their section header, because
    sub-items carry similar labels. If other revenue is not found it is total revenue
    less the other two. Segments that are not found are left out.
    """
    COL = 1  # current-period 3-month column (0-indexed; column 1 = 2nd column)

    results: dict = {}
    last_section_header: Optional[str] = None
    last_section_row: int = -99

    for i, row in df.iterrows():
        row_vals = [str(v).strip() for v in row]
        label = row_vals[0] if row_vals else ""
        if label in ("nan", ""):
            continue

        # Parse numeric value from current-period column
        val: Optional[float] = None
        if COL < len(row_vals):
            try:
                val = float(row_vals[COL])
            except (ValueError, TypeError):
                pass

        # Section headers (no numeric value expected)
        if label in ("Transaction-based revenues", "Other revenues", "Net interest revenues"):
            last_section_header = label
            last_section_row = i
            continue

        # Named totals (direct match)
        if "Total net interest revenues" in label and val is not None:
            results["Net Interest Revenue"] = val * 1_000_000
            continue

        if "Total net revenues" in label and val is not None:
            results["_Total Revenue Check"] = val * 1_000_000
            continue

        # Generic "Total ..." rows: interpret by the section header that preceded them
        # (must be within 3 rows to distinguish section totals from sub-item totals)
        is_total_row = (
            "Total transaction-based revenues" in label or "Total other revenues" in label
        )
        if is_total_row and val is not None and last_section_header is not None:
            distance = i - last_section_row
            if distance <= 3:
                if last_section_header == "Transaction-based revenues":
                    results["Transaction-based Revenue"] = val * 1_000_000
                elif last_section_header == "Other revenues":
                    results["Other Revenue"] = val * 1_000_000
                last_section_header = None  # consumed; don't match sub-items

    # Fallback: derive "Other Revenue" as residual if not directly found
    if (
        "Other Revenue" not in results
        and "Transaction-based Revenue" in results
        and "Net Interest Revenue" in results
        and "_Total Revenue Check" in results
    ):
        residual = (
            results["_Total Revenue Check"]
            - results["Transaction-based Revenue"]
            - results["Net Interest Revenue"]
        )
        if residual >= 0:
            results["Other Revenue"] = residual
        else:
            logger.warning(
                "  [REV SEGMENTS] Other Revenue residual is negative ($%.0f) — "
                "segment totals exceed reported revenue. Discarding residual.",
                residual,
            )

    results.pop("_Total Revenue Check", None)
    return results


def _find_revenue_disagg_htm_url(cik10: str, accn: str) -> Optional[str]:
    """URL of the revenue note's R*.htm page, for filings without a workbook, or None."""
    try:
        import xml.etree.ElementTree as ET

        base = accession_base(cik10, accn)
        xml_text = get_text(f"{base}/FilingSummary.xml")
        root = ET.fromstring(xml_text)
        for report in root.iter():
            if not report.tag.endswith("Report"):
                continue
            name_el = report.find("LongName")
            file_el = report.find("HtmlFileName")
            if name_el is None or file_el is None:
                continue
            name = (name_el.text or "").lower()
            if "revenue" in name and "disaggregat" in name and "details" in name:
                return f"{base}/{file_el.text}"
    except (AttributeError, ValueError) as e:
        logger.debug(
            "  [REV SEGMENTS] Could not parse FilingSummary.xml for %s/%s: %s: %s",
            cik10,
            accn,
            type(e).__name__,
            e,
        )
    return None


def _parse_revenue_disagg_htm(html: str) -> dict:
    """Read the three revenue segments, in dollars, from an R*.htm page.

    Strips the tags and takes the first number after each total's label. Other revenue
    is total revenue less the other two. This depends on the SEC's page layout, so the
    workbook is tried first.
    """
    text = re.sub(r"<[^>]+>", " ", html)
    text = re.sub(r"&#160;", " ", text)
    text = re.sub(r"\s+", " ", text)

    results: dict = {}

    def _first_num(pattern: str) -> Optional[float]:
        """Return the first integer following the given regex pattern, in $M.

        Handles parenthesis-notation negatives: e.g. $(123) → -123_000_000.
        """
        m = re.search(pattern + r"\s*\$?\s*(\()?([\d,]+)\)?", text, re.IGNORECASE)
        if not m:
            return None
        raw = m.group(2).replace(",", "")
        val = float(raw) * 1_000_000  # $ in millions → raw dollars
        return -val if m.group(1) else val

    ni = _first_num(r"Total net interest revenues")
    total = _first_num(r"Total net revenues")
    txn = _first_num(r"Total transaction-based revenues(?:\s+and\s+other\s+revenues)?")

    if ni is not None:
        results["Net Interest Revenue"] = ni
    if txn is not None:
        results["Transaction-based Revenue"] = txn
    if total is not None and ni is not None and txn is not None:
        residual = total - ni - txn
        if residual >= 0:
            results["Other Revenue"] = residual
        else:
            logger.warning(
                "  [REV SEGMENTS] HTML Other Revenue residual is negative ($%.0f) — "
                "segment totals exceed total revenue. Discarding residual.",
                residual,
            )

    return results


def extract_revenue_segments(
    accn: str,
    out_dir: str = "sec_downloads",
    cik10: Optional[str] = None,
) -> dict:
    """The three revenue segments of one 10-Q, in dollars. None where not found.

    Reads the filing's workbook, which is downloaded into out_dir the first time. Falls
    back to the R*.htm page when there is no workbook or it has no revenue sheet.
    """
    empty = {
        "Transaction-based Revenue": None,
        "Net Interest Revenue": None,
        "Other Revenue": None,
    }

    xlsx_path = os.path.join(out_dir, f"{accn}.xlsx")
    try:
        if cik10 and not os.path.exists(xlsx_path):
            url = find_best_xlsx(cik10, accn)
            if url:
                download_file(url, xlsx_path)
        if os.path.exists(xlsx_path):
            with pd.ExcelFile(xlsx_path, engine="openpyxl") as xl:
                sheet_name = _find_revenue_disagg_sheet(xl)
                if sheet_name:
                    segs = parse_revenue_disagg_sheet(xl.parse(sheet_name, header=None))
                    return {k: segs.get(k) for k in empty}
    except FETCH_ERRORS as e:
        logger.warning("  [REV SEGMENTS] No usable workbook for %s (%s). Trying HTML.", accn, e)

    if cik10 is None:
        return empty
    try:
        htm_url = _find_revenue_disagg_htm_url(cik10, accn)
        segs = _parse_revenue_disagg_htm(get_text(htm_url)) if htm_url else {}
    except FETCH_ERRORS as e:
        logger.warning("  [REV SEGMENTS] No revenue page for %s (%s).", accn, e)
        segs = {}
    return {k: segs.get(k) for k in empty}


def wide_from_series(
    df: pd.DataFrame, line_item: str, date_col: str, value_col: str, quarters: int
) -> pd.DataFrame:
    """One-row table in the raw CSV layout: Line Item, then one column per date, newest first."""
    s = df[[date_col, value_col]].dropna(subset=[date_col]).copy()
    s[date_col] = pd.to_datetime(s[date_col], errors="coerce")
    s = s.dropna(subset=[date_col]).sort_values(date_col, ascending=False).head(quarters)
    wide = s.set_index(date_col).T
    wide.columns = [d.date().isoformat() for d in wide.columns]
    wide.insert(0, "Line Item", [line_item])
    return wide.reset_index(drop=True)


def derive_q4_from_annual(
    companyfacts: dict,
    tag: str,
    taxonomy: str = "us-gaap",
    unit: str = "USD",
) -> pd.DataFrame:
    """Quarterly income statement series, with Q4 = full year less Q1 + Q2 + Q3.

    Periods are classified by their length, not by the fp label. A Q3 10-Q holds both
    the 3-month and the 9-month figure, with the same end date and the same fp=Q3, so fp
    cannot tell them apart.

    Q4 is derived only when the March, June and September quarters of that year are all
    present. Otherwise it is left out.
    """
    empty = pd.DataFrame({"end": pd.to_datetime([]), tag: []})
    records = (
        companyfacts.get("facts", {}).get(taxonomy, {}).get(tag, {}).get("units", {}).get(unit, [])
    )
    raw = pd.DataFrame(records)
    if raw.empty or "start" not in raw.columns:
        return empty

    if "form" in raw.columns:
        raw = raw[raw["form"].isin(["10-Q", "10-K"])].copy()
    raw["end"] = pd.to_datetime(raw["end"], errors="coerce")
    raw["start"] = pd.to_datetime(raw["start"], errors="coerce")
    if "filed" in raw.columns:
        raw["filed"] = pd.to_datetime(raw["filed"], errors="coerce")
        raw = raw.sort_values(["end", "filed"])
    raw = raw.dropna(subset=["start", "end"])
    raw["val"] = pd.to_numeric(raw["val"], errors="coerce")
    days = (raw["end"] - raw["start"]).dt.days + 1

    # Latest filing wins, so restated comparatives replace the original figure.
    quarters = raw[days.between(80, 100)].drop_duplicates(subset=["end"], keep="last")
    annual = raw[days.between(350, 380)].drop_duplicates(subset=["end"], keep="last")

    by_quarter = {(e.year, e.month): (e, v) for e, v in zip(quarters["end"], quarters["val"])}
    for end, full_year in zip(annual["end"], annual["val"]):
        if (end.year, 12) in by_quarter:
            continue
        interim = [by_quarter.get((end.year, m)) for m in (3, 6, 9)]
        known = [q[1] for q in interim if q is not None]
        if len(known) == 3:
            by_quarter[(end.year, 12)] = (end, full_year - sum(known))

    rows = [by_quarter[k] for k in sorted(by_quarter)]
    return pd.DataFrame(rows, columns=["end", tag]) if rows else empty


@dataclass
class LineSpec:
    """A balance sheet line and the XBRL tags it can come from, in priority order."""

    line_name: str
    preferred_tags: List[str]
    regex_fallback: Optional[str] = None
    taxonomy: str = "us-gaap"
    unit: str = "USD"


def _tag_exists(companyfacts: dict, tag: str, taxonomy: str) -> bool:
    """Check if a tag exists in CompanyFacts."""
    return tag in companyfacts.get("facts", {}).get(taxonomy, {})


def _regex_find_tag(companyfacts: dict, pattern: str, taxonomy: str) -> Optional[str]:
    """First tag, alphabetically, that matches a pattern."""
    rx = re.compile(pattern, re.IGNORECASE)
    facts = companyfacts.get("facts", {}).get(taxonomy, {})
    for t in sorted(facts.keys()):
        if rx.search(t):
            return t
    return None


def resolve_tag(companyfacts: dict, spec: LineSpec) -> Tuple[Optional[str], str]:
    """Find the tag for a LineSpec. Returns (tag or None, how it was found)."""
    for t in spec.preferred_tags:
        if _tag_exists(companyfacts, t, spec.taxonomy):
            return t, "preferred"
    if spec.regex_fallback:
        found = _regex_find_tag(companyfacts, spec.regex_fallback, spec.taxonomy)
        if found:
            return found, f"regex:{spec.regex_fallback}"
    return None, "missing"


def build_companyfacts_statement(
    companyfacts: dict,
    specs: List[LineSpec],
    quarters: int = 10,
) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """Build the balance sheet in the raw CSV layout, and a report of the tags used.

    Takes balances from 10-Q and 10-K filings alike, so year ends are included.
    """
    report_rows = []
    merged = None

    for spec in specs:
        tag, reason = resolve_tag(companyfacts, spec)
        report_rows.append(
            {
                "Statement Line": spec.line_name,
                "Resolved Tag": tag or "",
                "Reason": reason,
                "Taxonomy": spec.taxonomy,
                "Unit": spec.unit,
            }
        )

        if not tag:
            s = pd.DataFrame({"quarter_end": pd.to_datetime([]), spec.line_name: []})
        else:
            s = extract_fact_all(companyfacts, tag, taxonomy=spec.taxonomy, unit=spec.unit).rename(
                columns={"end": "quarter_end", tag: spec.line_name}
            )

        merged = s if merged is None else merged.merge(s, on="quarter_end", how="outer")

    if merged is None or merged.empty:
        wide = pd.DataFrame()
    else:
        merged = merged.sort_values("quarter_end", ascending=False).head(quarters)
        wide = merged.set_index("quarter_end").T
        wide.columns = [d.date().isoformat() for d in wide.columns]
        wide.insert(0, "Line Item", wide.index)
        wide = wide.reset_index(drop=True)

    return wide, pd.DataFrame(report_rows)


# ---------------------------------------------------------------------------
# The three statements
# ---------------------------------------------------------------------------


def run_companyfacts_pipeline(
    ticker: str, cik10: str, quarters: int
) -> Tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Build the three raw statements and the tag report from the SEC's XBRL data.

    Cash flow items are year to date in the filings and are differenced into quarters.
    Q4 flows are the 10-K full year less Q1 to Q3. Revenue segments are not tagged
    separately, so they come from the revenue note of each 10-Q.

    Returns (income statement, balance sheet, cash flow, tag report).
    """
    logger.info("\n[COMPANYFACTS] Downloading companyfacts")
    facts = get_companyfacts(cik10)

    out_dir = str(REPO_ROOT / "sec_downloads")

    # Only these quarter ends, and the Decembers between them, are kept below.
    filings_10q = get_last_10q_accessions(cik10, quarters)
    report_dates_10q = {rdate for _, rdate in filings_10q if rdate}

    logger.debug("report_dates_10q: %s", sorted(report_dates_10q))
    drop_year_end_if_no_report_dates = len(report_dates_10q) == 0

    # --------------- SBC and D&A (year to date -> quarterly) ---------------
    # SBC and D&A come from the cash flow statement, which is year to date. Take the
    # YTD facts from 10-Q and 10-K and difference them into quarters.
    def _ytd_quarters(tag: str, label: str) -> pd.DataFrame:
        long = extract_fact_all(facts, tag, ytd_only=True)
        return ytd_to_quarterly(long, tag).rename(columns={tag: label})

    sbc_q = _ytd_quarters("ShareBasedCompensation", "Stock-Based Compensation")
    da_tag = next(
        (
            t
            for t in (
                "DepreciationDepletionAndAmortization",
                "DepreciationAndAmortization",
                "DepreciationAmortizationAndAccretionNet",
            )
            if _tag_exists(facts, t, "us-gaap")
        ),
        None,
    )
    da_q = _ytd_quarters(da_tag, "Depreciation & Amortization") if da_tag else None
    if da_q is None:
        logger.warning("[COMPANYFACTS] No D&A tag found. The D&A row will be missing.")

    # --------------- IS: Extract each item with Q4 support ---------------
    # Revenue, OpEx, tax and net income carry 3-month facts in each 10-Q.
    # Q4 is the 10-K full year less Q1 + Q2 + Q3.
    def _resolve_is_tag(candidates: List[str]) -> Optional[str]:
        return next((t for t in candidates if _tag_exists(facts, t, "us-gaap")), None)

    def _derive_or_empty(tag: Optional[str], label: str) -> pd.DataFrame:
        if not tag:
            return pd.DataFrame({"end": pd.to_datetime([]), label: []})
        return derive_q4_from_annual(facts, tag, taxonomy="us-gaap", unit="USD").rename(
            columns={tag: label}
        )

    rev_tag = _resolve_is_tag(["Revenues", "RevenueFromContractWithCustomerExcludingAssessedTax"])
    opex_tag = _resolve_is_tag(["OperatingExpenses"])
    ni_tag = _resolve_is_tag(["NetIncomeLoss"])
    tax_tag = _resolve_is_tag(["IncomeTaxExpenseBenefit"])

    rev_long = _derive_or_empty(rev_tag, "Total Revenue")
    opex_long = _derive_or_empty(opex_tag, "Operating Expenses")
    ni_long = _derive_or_empty(ni_tag, "Net Income")
    tax_long = _derive_or_empty(tax_tag, "Tax Provision")
    # Share counts are 3-month averages. Q4 cannot be derived by subtraction, and the
    # 10-K does not report it, so Q4 stays blank on a live run.
    _shares_tag = "WeightedAverageNumberOfDilutedSharesOutstanding"
    shares_long = derive_q4_from_annual(facts, _shares_tag, unit="shares").rename(
        columns={_shares_tag: "Diluted Shares"}
    )
    shares_long = shares_long[pd.to_datetime(shares_long["end"]).dt.month != 12]

    _is_parts = [
        df for df in [rev_long, opex_long, sbc_q, tax_long, ni_long, shares_long] if not df.empty
    ]
    _is_merged = _is_parts[0].copy() if _is_parts else pd.DataFrame(columns=["end"])
    for _part in _is_parts[1:]:
        _is_merged = _is_merged.merge(_part, on="end", how="outer")
    _is_merged = _is_merged.sort_values("end", ascending=False)

    if report_dates_10q:
        _years = {pd.Timestamp(d).year for d in report_dates_10q}
        _q4_dates = {f"{yr}-12-31" for yr in _years}
        _keep = report_dates_10q | _q4_dates
        _is_merged = _is_merged[_is_merged["end"].dt.strftime("%Y-%m-%d").isin(_keep)].copy()

    _is_merged = _is_merged.head(quarters + 4)  # +4 to accommodate added Q4 rows

    if not _is_merged.empty:
        _is_wide = _is_merged.set_index("end").T
        _is_wide.columns = [d.date().isoformat() for d in _is_wide.columns]
        _is_wide.insert(0, "Line Item", _is_wide.index)
        is_tbl = _is_wide.reset_index(drop=True)
    else:
        is_tbl = pd.DataFrame()

    is_rep = pd.DataFrame(
        [
            {
                "Statement Line": "Total Revenue",
                "Resolved Tag": rev_tag or "",
                "Reason": "preferred+Q4_derived",
                "Taxonomy": "us-gaap",
                "Unit": "USD",
            },
            {
                "Statement Line": "Operating Expenses",
                "Resolved Tag": opex_tag or "",
                "Reason": "preferred+Q4_derived",
                "Taxonomy": "us-gaap",
                "Unit": "USD",
            },
            {
                "Statement Line": "Stock-Based Compensation",
                "Resolved Tag": "ShareBasedCompensation",
                "Reason": "ytd_to_quarterly+Q4_derived",
                "Taxonomy": "us-gaap",
                "Unit": "USD",
            },
            {
                "Statement Line": "Tax Provision",
                "Resolved Tag": tax_tag or "",
                "Reason": "preferred+Q4_derived",
                "Taxonomy": "us-gaap",
                "Unit": "USD",
            },
            {
                "Statement Line": "Net Income",
                "Resolved Tag": ni_tag or "",
                "Reason": "preferred+Q4_derived",
                "Taxonomy": "us-gaap",
                "Unit": "USD",
            },
            {
                "Statement Line": "Diluted Shares",
                "Resolved Tag": _shares_tag,
                "Reason": "preferred, no Q4",
                "Taxonomy": "us-gaap",
                "Unit": "shares",
            },
        ]
    )

    # --------------- Revenue Segments from XLSX Note ---------------
    # XBRL rolls all revenue into a single Revenues tag; the segment breakdown
    # (Transaction-based, Net Interest, Other) only exists in the note schedule.
    # Read it from each 10-Q workbook and add the rows to is_tbl.
    logger.info("[COMPANYFACTS] Extracting revenue segments from XLSX note schedules…")
    seg_by_date: dict[str, dict] = {}  # "2025-03-31" → {seg: raw_dollar_value}
    for accn, report_date in filings_10q:
        segs = extract_revenue_segments(accn, cik10=cik10, out_dir=out_dir)
        if any(v is not None for v in segs.values()):
            seg_by_date[report_date] = segs
            logger.debug(
                "  %s: Txn=%s, NI=%s, Other=%s",
                report_date,
                segs.get("Transaction-based Revenue"),
                segs.get("Net Interest Revenue"),
                segs.get("Other Revenue"),
            )
        else:
            logger.debug("  %s: no segment data found in XLSX", report_date)

    if seg_by_date and not is_tbl.empty:
        is_date_cols = [c for c in is_tbl.columns if c != "Line Item"]
        for seg_label in ("Transaction-based Revenue", "Net Interest Revenue", "Other Revenue"):
            row_vals: dict[str, object] = {"Line Item": seg_label}
            for dc in is_date_cols:
                row_vals[dc] = seg_by_date.get(dc, {}).get(seg_label)
            seg_row = pd.DataFrame([row_vals])
            is_tbl = pd.concat([seg_row, is_tbl], ignore_index=True)

    # --------------- Balance Sheet ---------------
    bs_specs = [
        LineSpec(
            "Cash & Equivalents",
            ["CashAndCashEquivalentsAtCarryingValue"],
            regex_fallback=r"CashAndCashEquivalents",
        ),
        LineSpec(
            "Restricted Cash",
            ["RestrictedCashCurrent", "RestrictedCash", "RestrictedCashNoncurrent"],
            regex_fallback=r"RestrictedCash",
        ),
        LineSpec(
            "Receivables",
            [
                "ReceivablesFromBrokersDealersAndClearingOrganizations",
                "ReceivablesCurrent",
                "ReceivablesNetCurrent",
            ],
            regex_fallback=r"Receiv",
        ),
        LineSpec(
            "Payables",
            ["AccountsPayableAndAccruedLiabilitiesCurrent", "AccountsPayableCurrent"],
            regex_fallback=r"Payable|Accrued",
        ),
        # Customer collateral owed back when loaned stock is returned. Not corporate debt.
        LineSpec("Securities Loaned", ["SecuritiesLoaned"]),
        LineSpec("Total Equity", ["StockholdersEquity"], regex_fallback=r"StockholdersEquity"),
    ]

    bs_tbl, bs_rep = build_companyfacts_statement(facts, bs_specs, quarters=quarters)

    # --------------- Cash Flow (Quarterly) ---------------
    # Net income uses derive_q4_from_annual so Q4 (from 10-K) is included.
    # CFO + Capex are commonly YTD in 10-Q, so convert to quarterly increments.

    ni_series = derive_q4_from_annual(
        facts, "NetIncomeLoss", taxonomy="us-gaap", unit="USD"
    ).rename(columns={"NetIncomeLoss": "Net Income"})

    # SBC already computed above as sbc_q (YTD-corrected, Q4 derived from 10-K).
    sbc_series = sbc_q  # columns: [end, Stock-Based Compensation]

    # CFO (YTD -> Q)
    cfo_long = coalesce_tags_by_end(
        facts,
        tags=["NetCashProvidedByUsedInOperatingActivities"],
        ytd_only=True,
    ).rename(columns={"value": "CFO_YTD"})
    cfo_long = cfo_long.sort_values("end").reset_index(drop=True)
    cfo_q = ytd_to_quarterly(cfo_long, "CFO_YTD").rename(
        columns={"CFO_YTD": "Cash From Operations (CFO)"}
    )

    # Capex (coalesce candidates) (YTD -> Q)
    capex_tags = [
        "PaymentsToAcquireProductiveAssets",
        "PaymentsToAcquireOtherProductiveAssets",
        "PaymentsToAcquirePropertyPlantAndEquipment",
    ]
    capex_long = coalesce_tags_by_end(
        facts,
        tags=capex_tags,
        ytd_only=True,
    ).rename(columns={"value": "Capex_YTD"})
    capex_long = capex_long.sort_values("end").reset_index(drop=True)
    capex_q = ytd_to_quarterly(capex_long, "Capex_YTD").rename(
        columns={"Capex_YTD": "Capex (Productive Assets)"}
    )

    capex_q["Capex (Productive Assets)"] = pd.to_numeric(
        capex_q["Capex (Productive Assets)"], errors="coerce"
    )
    # Normalize to positive cash outflow (Capex is an outflow; XBRL sign conventions vary)
    capex_q["Capex (Productive Assets)"] = capex_q["Capex (Productive Assets)"].abs()

    # Merge and compute FCF
    cf_long = (
        ni_series.merge(sbc_series, on="end", how="outer")
        .merge(cfo_q, on="end", how="outer")
        .merge(capex_q, on="end", how="outer")
        .sort_values("end")
    )
    # Merge D&A if extracted
    if da_q is not None:
        cf_long = cf_long.merge(da_q, on="end", how="outer").sort_values("end")

    # Keep 10-Q report dates AND Dec 31 year-end dates (Q4 derived from 10-K annual data).
    if report_dates_10q:
        _cf_years = {pd.Timestamp(d).year for d in report_dates_10q}
        _cf_q4dates = {f"{yr}-12-31" for yr in _cf_years}
        _cf_keep = report_dates_10q | _cf_q4dates
        cf_long = cf_long[cf_long["end"].dt.strftime("%Y-%m-%d").isin(_cf_keep)].copy()
        cf_long = cf_long.sort_values("end")
    elif drop_year_end_if_no_report_dates:
        # If submissions reportDate is missing, drop 12/31 year-end points (usually 10-K)
        cf_long = cf_long[cf_long["end"].dt.month.isin([3, 6, 9])].copy()
        cf_long = cf_long.sort_values("end")

    # Compute Free Cash Flow (CFO - Capex) after filtering to the desired quarter ends
    cf_long["Free Cash Flow"] = pd.to_numeric(
        cf_long["Cash From Operations (CFO)"], errors="coerce"
    ) - pd.to_numeric(cf_long["Capex (Productive Assets)"], errors="coerce")

    # Build wide CF table rows
    cf_rows = []
    cf_rows.append(wide_from_series(cf_long, "Net Income", "end", "Net Income", quarters))
    cf_rows.append(
        wide_from_series(
            cf_long, "Stock-Based Compensation", "end", "Stock-Based Compensation", quarters
        )
    )
    if "Depreciation & Amortization" in cf_long.columns:
        cf_rows.append(
            wide_from_series(
                cf_long,
                "Depreciation & Amortization",
                "end",
                "Depreciation & Amortization",
                quarters,
            )
        )
    cf_rows.append(
        wide_from_series(
            cf_long, "Cash From Operations (CFO)", "end", "Cash From Operations (CFO)", quarters
        )
    )
    cf_rows.append(
        wide_from_series(
            cf_long, "Capex (Productive Assets)", "end", "Capex (Productive Assets)", quarters
        )
    )
    cf_rows.append(wide_from_series(cf_long, "Free Cash Flow", "end", "Free Cash Flow", quarters))
    cf_tbl = pd.concat(cf_rows, ignore_index=True)

    # Cash flow tag report (manual because CFO/Capex are derived)
    cf_rep = pd.DataFrame(
        [
            {
                "Statement Line": "Net Income",
                "Resolved Tag": "NetIncomeLoss",
                "Reason": "preferred",
                "Taxonomy": "us-gaap",
                "Unit": "USD",
            },
            {
                "Statement Line": "Stock-Based Compensation",
                "Resolved Tag": "ShareBasedCompensation",
                "Reason": "preferred",
                "Taxonomy": "us-gaap",
                "Unit": "USD",
            },
            {
                "Statement Line": "Depreciation & Amortization",
                "Resolved Tag": da_tag or "",
                "Reason": "preferred|ytd_to_quarterly",
                "Taxonomy": "us-gaap",
                "Unit": "USD",
            },
            {
                "Statement Line": "Cash From Operations (CFO)",
                "Resolved Tag": "NetCashProvidedByUsedInOperatingActivities",
                "Reason": "preferred|ytd_to_quarterly",
                "Taxonomy": "us-gaap",
                "Unit": "USD",
            },
            {
                "Statement Line": "Capex (Productive Assets)",
                "Resolved Tag": " / ".join(capex_tags),
                "Reason": "preferred_coalesce|ytd_to_quarterly",
                "Taxonomy": "us-gaap",
                "Unit": "USD",
            },
            {
                "Statement Line": "Free Cash Flow",
                "Resolved Tag": "CFO - Capex",
                "Reason": "derived",
                "Taxonomy": "us-gaap",
                "Unit": "USD",
            },
        ]
    )

    # --------------- Corporate Debt (Balance Sheet) ---------------
    # First tag with a value wins. These tags overlap (LongTermDebt includes its own
    # noncurrent part), so adding them up would count the same borrowing twice.
    _debt_tags = [
        "LongTermDebt",
        "LongTermDebtNoncurrent",
        "LineOfCredit",
        "ConvertibleNotesPayable",
        "ConvertibleDebtNoncurrent",
    ]
    debt = coalesce_tags_by_end(facts, _debt_tags)
    if debt["value"].notna().any():
        wide_debt = wide_from_series(debt, "Corporate Debt", "end", "value", quarters)
        keep = [c for c in wide_debt.columns if c == "Line Item" or c in bs_tbl.columns]
        bs_tbl = pd.concat([bs_tbl, wide_debt[keep]], ignore_index=True)
    else:
        logger.warning(
            "[COMPANYFACTS] No corporate debt tag found. Fill in the Corporate Debt "
            "row from the borrowings note before you build the model."
        )

    tag_report = pd.concat(
        [
            is_rep.assign(Statement="IS"),
            bs_rep.assign(Statement="BS"),
            cf_rep.assign(Statement="CF"),
        ],
        ignore_index=True,
    )
    return is_tbl, bs_tbl, cf_tbl, tag_report


# ---------------------------------------------------------------------------
# Command line
# ---------------------------------------------------------------------------


def main(argv: Optional[List[str]] = None) -> None:
    """Pull the filings and write the raw CSVs to data/."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--ticker", type=str, default=TICKER)
    parser.add_argument("--quarters", type=int, default=10)
    args = parser.parse_args(argv)

    ticker = args.ticker.upper().strip()
    quarters = int(args.quarters)

    cik10 = get_cik_from_ticker(ticker)
    logger.info("Ticker=%s CIK=%s Quarters=%s", ticker, cik10, quarters)

    inc, bal, cash, tags = run_companyfacts_pipeline(ticker, cik10, quarters)
    for table, name in (
        (inc, f"IS_{quarters}Q"),
        (bal, f"BS_{quarters}Q"),
        (cash, f"CF_{quarters}Q"),
        (tags, "tag_report"),
    ):
        path = DATA_DIR / f"{ticker}_companyfacts_{name}.csv"
        table.to_csv(path, index=False)
        logger.info("Saved %s", path)


if __name__ == "__main__":
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO").upper(),
        format="%(message)s",
    )
    main()
