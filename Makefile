PYTHON   := python3
TICKER   := HOOD
QUARTERS := 10
SCENARIO := base

.PHONY: help sample build extract transform model validate test clean clean-all

help:
	@echo "Usage:"
	@echo "  make sample     Build and validate from data/sample/ (no network)"
	@echo "  make build      Live run: extract, transform, model, validate"
	@echo "  make extract    Pull SEC filings and write raw CSVs to data/"
	@echo "  make transform  Clean raw CSVs and write model-ready CSVs to data/"
	@echo "  make model      Build the workbook from the model-ready CSVs"
	@echo "  make validate   Check the workbook (exit 1 on failure)"
	@echo "  make test       Run the test suite"
	@echo "  make clean      Remove generated data and output files"
	@echo ""
	@echo "Add SCENARIO=bull or SCENARIO=bear to sample, build, model or validate."

sample:
	$(PYTHON) main.py --sample --scenario $(SCENARIO)

build: extract transform model validate

extract:
	$(PYTHON) -m src.hood_sec_extract_v3 --ticker $(TICKER) --quarters $(QUARTERS)

transform:
	$(PYTHON) -m src.hood_data_transform

model:
	$(PYTHON) -m src.build_excel_model --scenario $(SCENARIO)

validate:
	$(PYTHON) -m src.validate_model --scenario $(SCENARIO)

test:
	$(PYTHON) -m pytest tests/ -v

clean:
	rm -f data/HOOD_*.csv
	rm -f data/model_*.csv
	rm -f data/manifest.json
	rm -f output/HOOD_Financial_Model*.xlsx
	@echo "Cleaned generated files."

clean-all: clean
	rm -rf sec_downloads/
	@echo "Cleaned generated files and SEC download cache."
