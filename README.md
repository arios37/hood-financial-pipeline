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

Value per share at December 31, 2025:

| | Bear | Base | Bull |
|---|---:|---:|---:|
| DCF, SBC added back (headline) | $26.78 | $54.19 | $96.45 |
| DCF, SBC as a cost | $23.74 | $48.21 | $86.14 |
| Exit at 20x EBITDA, discounted | $53.31 | $95.36 | $135.68 |
| Exit at 5x revenue, discounted | $29.51 | $46.84 | $62.24 |

The headline DCF is the generous one. It adds stock-based compensation (SBC) back to cash flow,
as if paying people in stock were free. The second line charges for it. The EBITDA exit is high
for the same reason, and because 20x is a rich multiple.

## What drives it

- **Terminal value.** It is 75% of enterprise value in the base case. Most of the answer sits
  after 2029.
- **WACC and terminal growth.** The base case uses 12% and 3%. Across 10% to 14% and 2% to 4%,
  the headline runs from $42.34 to $77.82.
- **Operating costs.** I take costs excluding SBC from 46.4% of revenue in FY2025 to 42% in
  FY2026 and 37% by FY2029. That is a bet on scale. The bear case has 48% falling to 43%.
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

**Valuation.** DCF two ways, exit multiples, and a WACC by terminal growth grid.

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

## How I check it

```bash
make test                                          # the test suite, offline
python -m src.validate_model --scenario bull       # any scenario
python -m src.validate_model --file some.xlsx      # any copy of the workbook
```

- The validator recalculates the workbook in LibreOffice. It looks for error cells, a balanced
  balance sheet, cash and equity ties, and quarters that add up to the reported years.
- The tests rebuild the forecast, both DCFs, the exit values and every table cell in plain
  Python, and compare them with the workbook.
- The tests also break the workbook in twelve ways. The validator has to catch each one.
- One test reads the tables in this README and compares them with the model.

## Limitations

- **The snapshot stops at December 31, 2025.** Robinhood has reported 2026 quarters since then.
  They are not in the model.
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
src/recalc.py                 LibreOffice recalculation
src/validate_model.py         checks
config/                       layout, scenarios, reported annual totals
data/sample/                  the snapshot and its sources
sample/                       one built workbook
scripts/render_assets.py      the screenshots above
tests/                        offline test suite
```

## License

[MIT](LICENSE)
