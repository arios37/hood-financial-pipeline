# HOOD Financial Pipeline

[![CI](https://github.com/arios37/hood-financial-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/arios37/hood-financial-pipeline/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-blue.svg)](https://www.python.org/downloads/)

This builds a three-statement Excel model of Robinhood (HOOD) from its SEC filings. It pulls
the filings, cleans them into quarterly statements, writes a seven-sheet workbook where every
forecast cell is a live formula, then recalculates the workbook and checks the numbers.

You can open the finished workbook without running anything:
[sample/HOOD_Financial_Model.xlsx](sample/HOOD_Financial_Model.xlsx).

## Run it

Start with the sample. It uses a snapshot committed in this repo, needs no network, and takes
a few seconds.

```bash
git clone https://github.com/arios37/hood-financial-pipeline.git
cd hood-financial-pipeline
python -m venv venv
source venv/bin/activate
pip install -r requirements.txt

python main.py --sample                   # base case
python main.py --sample --scenario bull   # or bear
```

The workbook lands in `output/`. Install [LibreOffice](https://www.libreoffice.org/) too if you
can. The pipeline uses it to save calculated values and to check them. Without it you still get
the workbook, but the validator skips the number checks and says so.

To pull the filings yourself, tell the SEC who you are and run it live:

```bash
export SEC_USER_AGENT="Your Name your@email.com"
make build
```

## What it finds

Base case, $ in millions. FY2025 is reported. The rest is my forecast.

| | FY2025A | FY2026E | FY2027E | FY2028E | FY2029E |
|---|---:|---:|---:|---:|---:|
| Revenue | 4,473 | 5,555 | 6,642 | 7,705 | 8,782 |
| Operating income | 2,094 | 2,833 | 3,554 | 4,315 | 5,006 |
| Net income | 1,883 | 2,249 | 2,819 | 3,420 | 3,965 |
| Free cash flow | 1,623 | 2,701 | 3,320 | 3,961 | 4,581 |

Do not read FY2025 free cash flow against the forecast. Reported operating cash flow includes
customer cash and securities lending, which swing by billions in a quarter. The forecast counts
corporate cash only.

Value per share at December 31, 2025, when the stock closed at $113.10:

| | Bear | Base | Bull | Base vs. close |
|---|---:|---:|---:|---:|
| DCF, SBC added back (headline) | $26.78 | $54.19 | $96.45 | (52%) |
| DCF, SBC as a cost | $23.74 | $48.21 | $86.14 | (57%) |
| Exit at 20x EBITDA, discounted | $53.31 | $95.36 | $135.68 | (16%) |
| Exit at 5x revenue, discounted | $29.51 | $46.84 | $62.24 | (59%) |
| WACC | 14.0% | 12.0% | 10.0% | |
| Terminal growth | 2.0% | 3.0% | 3.5% | |
| Exit multiples, EBITDA and revenue | 20x, 5x | 20x, 5x | 20x, 5x | |

The base case is below the close on every method, so the market was paying for more growth, or
accepting a lower return, than I assume. That does not show the stock was mispriced. The source
for the price is in [data/sample/SOURCES.md](data/sample/SOURCES.md).

The headline DCF is the generous one. It adds stock-based compensation (SBC) back to cash flow,
as if paying people in stock were free. The second line charges for it.

The EBITDA exit is high because 20x is about twice what my own DCF ends on. The DCF's terminal
value works out to 9.6x FY2029 EBITDA. For 20x to be right, free cash flow would have to grow 7.5%
a year forever, and I assume 3%. The revenue exit is low for the opposite reason. The DCF ends on
6.2x revenue, and 5x implies 1.0% growth.

Only part of the gap between the cases is the business. If I put the base WACC and growth in all
three, bull drops to $71.10 and bear rises to $33.46. So operations explain $16.91 of the $42.26
between base and bull. The discount rate and terminal growth explain the other $25.35. Between base
and bear it is $20.73 and $6.69. The split depends on the order. Change the rates first and they
explain $18.67 of bull and $11.85 of bear.

## How it is tracking

Robinhood has reported three quarters of 2026. I have not changed the model for them. This is how
the base case looks against them:

| | First 9 months of 2026 | Base case, full year | Needed in Q4 |
|---|---:|---:|---:|
| Transaction revenue growth | 22.4% | 30.0% | 48.2% |
| Net interest revenue growth | 5.4% | 15.0% | 40.7% |
| Other revenue growth | 57.4% | 20.0% | (71.7%) |
| Total revenue growth | 19.1% | 24.2% | 36.8% |
| Costs excluding SBC, % of revenue | 48.7% | 42.0% | 27.4% |
| Tax rate | 20.1% | 21.0% | 22.5% |

The base case is ahead of the actuals on transaction revenue, net interest revenue, total revenue
and costs. To catch up, Q4 revenue would have to be $1,756 million. Q3 was $1,424 million. Costs
excluding SBC would have to fall to 27.4% of revenue. Q3 was 46.3%.

Other revenue is the exception. It has already reached 93% of my full-year number. Revenue growth so
far sits between my bear case (8.2%) and my base case. Costs are a little worse than my bear case
(48%). The reported numbers and links to the three releases are in
[config/reported_2026.yaml](config/reported_2026.yaml).

## What drives it

- **Terminal value.** It is 75% of enterprise value in the base case. Most of the answer sits
  after 2029.
- **WACC and terminal growth.** The base case uses 12% and 3%. Across 10% to 14% and 2% to 4%,
  the headline runs from $42.34 to $77.82. Both are judgment. So are the exit multiples. There is
  no CAPM build or peer set behind them in this repo.
- **Operating costs.** I take costs excluding SBC from 46.4% of revenue in FY2025 to 42% in
  FY2026 and 37% by FY2029. That is a bet on scale. The bear case has 48% falling to 43%. In
  dollars, FY2026 costs with SBC are $2,722 million. Robinhood's guide in February 2026 was $2.6 to
  $2.725 billion, but that leaves out credit losses ($114 million in FY2025) and one-time items.
- **Tax.** I use the 21% statutory rate. Robinhood's FY2025 rate was 10.7%.

Inputs are the yellow cells on the Assumptions sheet, with the FY2025 actual beside them. The
bull and bear cases are in [config/scenarios.yaml](config/scenarios.yaml).

## The workbook

**Assumptions.** Every input, the FY2025 actual next to it, and seven live integrity checks.

![Assumptions](assets/assumptions_sheet.png)

**Income Statement.** 14 quarters of actuals and four forecast years, by revenue segment. The
screenshots of the three statements hide the quarters before 2025.

![Income Statement](assets/income_statement.png)

**Balance Sheet.** Every forecast line has its own driver, and the balance check is not a plug.

![Balance Sheet](assets/balance_sheet.png)

**Cash Flow.** The roll-forward has to land on the cash in the balance sheet.

![Cash Flow](assets/cash_flow.png)

**Valuation.** DCF two ways, exit multiples, the market price beside each, and a WACC by terminal
growth grid. It also shows the multiples my DCF implies and the growth each exit multiple implies.

![Valuation](assets/valuation_analysis.png)

**Sensitivity Analysis.** FY2026 free cash flow, net income and revenue. The boxed cell is the
model's own case.

![Sensitivity Analysis](assets/sensitivity_analysis.png)

**Model Guide.** Headline results, what each sheet does, and the limits.

![Model Guide](assets/model_guide.png)

## Modeling choices

- **Costs are total operating expenses.** Robinhood's reported figure already holds brokerage and
  transaction costs and SBC. I split SBC out and add nothing on top.
- **Securities loaned is not debt.** The $11.6 billion on the balance sheet is cash collateral
  for customer stock. It stays out of net debt.
- **Corporate debt is $602 million.** That is the Credit Card Funding Trust. Nothing was drawn on
  the revolving credit facilities at year end.
- **Net other assets holds the rest.** Segregated cash, customer balances and fixed assets, net.
  It is a residual in the actuals. In the forecast it moves with capex less D&A.
- **Equity grows by net income and SBC.** There are no buybacks or dividends.
- **Exit multiples are discounted.** The FY2029 value comes back four years at the WACC, plus the
  cash earned on the way.
- **Terminal D&A equals capex.** Nothing depreciates more than it invests forever.
- **Adjusted EBITDA is operating income plus SBC and D&A.** That gives $2,485 million for FY2025.
  Robinhood reports $2,522 million. Theirs adds back $32 million of interest on credit facilities and
  includes $14 million of other income, less a $9 million unrealized gain.

## How I check it

```bash
make test                                          # the test suite, offline
python -m src.validate_model --scenario bull       # any scenario
python -m src.validate_model --file some.xlsx      # any copy of the workbook
```

- [src/rebuild.py](src/rebuild.py) works out the whole model again in plain Python. The validator
  recalculates the workbook in LibreOffice and compares every number with it: the forecast, both
  DCFs, the exit values and every table cell. It uses the workbook's own yellow cells, so you can
  change an input and still pass.
- It compares every actual with the cleaned data, and adds up the quarters to the reported years.
- The tests run the same comparison from the raw snapshot. They also break the workbook in 26 ways,
  and the validator has to catch each one.
- One test reads the tables in this README and compares them with the model.

On a fresh clone, `--file sample/HOOD_Financial_Model.xlsx` works before you build anything. It skips
the checks that need the cleaned data and says so.

## Limitations

- **The snapshot stops at December 31, 2025.** The 2026 quarters are in the table above and not in
  the model.
- **Corporate cash is partly counted twice.** Net interest revenue includes the interest on
  Robinhood's own cash, $167 million in FY2025, so it is in free cash flow. The same cash is then
  added through net debt. That is worth $1.27 a share if the interest stays flat, and $2.18 if it
  grows with net interest revenue. The $32 million of interest on credit facilities works the other
  way, by $0.24 to $0.42, because that debt is also subtracted.
- **All of the cash counts as spare.** A broker has to hold some of its $4,261 million as regulatory
  capital. I don't take any off.
- **I did not re-run the live SEC pull for the latest changes.** The extraction code is tested on
  made-up filings. The snapshot is an earlier pull plus numbers from Robinhood's releases, and
  [data/sample/SOURCES.md](data/sample/SOURCES.md) says which is which.
- **A live run can need help.** The filings I parse do not split Q4 revenue by segment, so Q4 is an
  estimate there, shaded orange in the workbook. If no corporate debt tag is found, the build stops
  and asks for the number.
- **The assumptions are judgment.** The growth rates are mine, not guidance or consensus.
- **The share count never moves.** It stays at the Q4 2025 diluted average of 917.7 million.
- **Taxes ignore net operating losses.** I found no sourced balance, so there is no credit.
- **Net interest revenue is a growth rate.** It is not tied to rates or customer balances.

This is a modeling project, not investment advice.

## Layout

```
main.py                       command line
src/hood_sec_extract_v3.py    SEC EDGAR to raw CSVs
src/hood_data_transform.py    raw CSVs to quarterly statements
src/build_excel_model.py      statements to workbook
src/rebuild.py                the same model in plain Python, for the checks
src/recalc.py                 LibreOffice recalculation
src/validate_model.py         checks
config/                       layout, scenarios, reported totals
data/sample/                  the snapshot and its sources
sample/                       one built workbook
scripts/render_assets.py      the screenshots above
tests/                        offline test suite
```

## License

[MIT](LICENSE)
