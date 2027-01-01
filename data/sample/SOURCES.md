# Where the snapshot comes from

These three CSVs are in the same raw format the extractor writes: US dollars, one column
per period end, newest first. They are as of Robinhood's Q4 2025 results (February 10,
2026) and FY2025 10-K. `python main.py --sample` builds the model from them.

Two kinds of source:

- **SEC XBRL**: pulled by this pipeline from the SEC CompanyFacts API in February 2026.
  Q4 flows are the 10-K full year less Q1 to Q3.
- **Robinhood releases and 10-Qs** on investors.robinhood.com, listed at the bottom. I used
  these to fill rows and quarters the February pull missed, and read them in December 2026.
  No number from the February pull was changed.

A blank cell means I did not find a reported number.

## Income statement (`HOOD_companyfacts_IS_10Q.csv`)

| Row | Source |
|---|---|
| Transaction-based Revenue, Net Interest Revenue, Other Revenue | SEC filings for Q1 to Q3 of each year. From releases: Q3 2022 [A], Q4 2022 and Q1 2023 [B], Q4 2023 [C], Q4 2024 and Q4 2025 [D] |
| Total Revenue | SEC XBRL |
| Operating Expenses | SEC XBRL. This is total operating expenses, including brokerage and transaction costs and SBC |
| Stock-Based Compensation | SEC XBRL. Q1 2023 includes $485M for the cancelled 2021 Founders Award |
| Tax Provision | Releases. 2022: [A] [B]. 2023: [B] [C] [E]. 2024: [D] [E] [F]. 2025: [D] [F] [G]. Positive is an expense |
| Net Income | SEC XBRL |
| Diluted Shares | Same releases as Tax Provision. Three-month weighted average. Q4 2025 is 917,718,432 |

## Balance sheet (`HOOD_companyfacts_BS_10Q.csv`)

| Row | Source |
|---|---|
| Cash & Equivalents | SEC XBRL. Q4 2025 from [D] |
| Restricted Cash | SEC XBRL. Q4 2023 from [C], Q4 2024 and Q4 2025 from [D]. This is the part in other current assets |
| Receivables | SEC XBRL. Q4 2025 from [D]. Receivables from brokers, dealers and clearing organizations only. User margin balances are not in this row |
| Payables | SEC XBRL. Q4 2025 from [D]. Accounts payable and accrued expenses. User balances are not in this row |
| Securities Loaned | SEC XBRL. Q2 2023 is blank. Cash collateral owed back to borrowers of customer stock |
| Corporate Debt | Borrowing principal and interest of the Credit Card Funding Trust, from the borrowings note of each 10-Q: Q4 2023 and Q1 2024 [H], Q2 2024 [I], Q3 2024 [J], Q4 2024 and Q1 2025 [K], Q2 2025 [L], Q3 2025 [M], Q4 2025 [N]. The same notes say nothing was drawn on the revolving credit facilities on any of these dates. Q2 and Q3 2023 are blank |
| Total Equity | SEC XBRL. Q4 2025 from [D] |

## Cash flow (`HOOD_companyfacts_CF_10Q.csv`)

| Row | Source |
|---|---|
| Net Income | SEC XBRL. Q4 of each year from the income statement file |
| Stock-Based Compensation | SEC XBRL |
| Depreciation & Amortization | Adjusted EBITDA tables in the releases. 2023: [C]. 2024: [D] [E] [F]. 2025: [D] [F] [G] |
| Cash From Operations (CFO) | SEC XBRL. Includes customer cash and securities lending |
| Capex (Productive Assets) | SEC XBRL. Purchases of property, software and equipment. Capitalized internal software is not in it ($39M in FY2025 [D]) |
| Free Cash Flow | CFO less capex |

## Checks

Every quarter: the three segments add up to total revenue, and revenue - operating expenses
+ other income - tax = net income. The quarters of 2023, 2024 and 2025 add up to the
full-year figures in `config/reported_annual.yaml`. The tests and the validator check this.

## Numbers that are not in the CSVs

| Number | Source |
|---|---|
| Share price on December 31, 2025: $113.10 | Close on two secondary sites that agree: [S] and [T]. I did not check it against Nasdaq's own record |
| Interest on corporate cash, FY2025: $167M | Net interest revenue table, appendix page 38 of [R]: $49M, $46M, $39M and $33M for Q1 to Q4 |
| Interest on credit facilities, FY2025: $32M | Adjusted EBITDA table in [D]. The quarters in [R] add up to the same number |
| Adjusted EBITDA, FY2025: $2,522M, with a $9M unrealized gain taken out | Adjusted EBITDA table in [D] |
| 2026 guide for Adjusted Operating Expenses and SBC: $2.6B to $2.725B | Outlook in [D]. Provision for credit losses in FY2025, $114M, is from the same release |
| First nine months of 2026 | Statements of operations in [O], [P] and [Q], kept in `config/reported_2026.yaml` |

## Documents

- [A] Q3 2022 release: https://investors.robinhood.com/static-files/97338820-6c42-40c4-ae43-188ee19fd4b1
- [B] Q1 2023 release: https://investors.robinhood.com/node/6366/pdf
- [C] Q4 2023 release: https://investors.robinhood.com/news-releases/news-release-details/robinhood-reports-fourth-quarter-and-full-year-2023-results
- [D] Q4 2025 release: https://investors.robinhood.com/news-releases/news-release-details/robinhood-reports-fourth-quarter-and-full-year-2025-results
- [E] Q2 2024 release: https://investors.robinhood.com/news-releases/news-release-details/robinhood-reports-second-quarter-2024-results
- [F] Q3 2025 release: https://investors.robinhood.com/node/14691/pdf
- [G] Q1 2025 release: https://investors.robinhood.com/static-files/751d013e-a623-4ca8-a8ce-32a570ac9539
- [H] Q1 2024 10-Q: https://investors.robinhood.com/static-files/c9a21b84-4a40-4ec2-bc18-39ea5c66acfe
- [I] Q2 2024 10-Q: https://investors.robinhood.com/static-files/1faa121e-df7d-4c81-8099-d2ae5a4d995d
- [J] Q3 2024 10-Q: https://investors.robinhood.com/static-files/811b0ed9-df0c-4cbb-a84f-427af2cd1aa5
- [K] Q1 2025 10-Q: https://investors.robinhood.com/static-files/ffe9ab4e-0bc3-487c-89e2-cae721bfc76b
- [L] Q2 2025 10-Q: https://investors.robinhood.com/static-files/57fce51b-b467-4f65-98f1-300d36c52d3d
- [M] Q3 2025 10-Q: https://investors.robinhood.com/static-files/4352be12-0361-41cc-82a3-4e58b963bfc5
- [N] Q1 2026 10-Q: https://investors.robinhood.com/static-files/981b25a2-29b9-48f5-8839-9273b2e353d9
- [O] Q1 2026 release: https://investors.robinhood.com/news-releases/news-release-details/robinhood-reports-first-quarter-2026-results
- [P] Q2 2026 release: https://investors.robinhood.com/news-releases/news-release-details/robinhood-reports-second-quarter-2026-results
- [Q] Q3 2026 release: https://investors.robinhood.com/news-releases/news-release-details/robinhood-reports-third-quarter-2026-results
- [R] Q3 2026 earnings presentation: https://investors.robinhood.com/static-files/fd90f575-5b4c-4cde-a16d-d114c920fb6a
- [S] Quiver Quantitative, HOOD historical prices: https://www.quiverquant.com/stock/HOOD/historical-prices/
- [T] Average Annual Return, HOOD in 2025: https://www.averageannualreturn.com/hood/2025.html
