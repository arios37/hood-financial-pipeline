"""
Core pipeline orchestration.

  1. Extract    pull SEC EDGAR filings and write raw CSVs to data/
  2. Transform  clean the raw CSVs into model-ready quarterly statements
  3. Build      write the seven-sheet Excel model
  4. Validate   check the workbook's structure and its recalculated numbers

main.py is the command line around this. Tests call run_pipeline() directly.
"""

from __future__ import annotations

import logging

from config import DATA_DIR, SAMPLE_DIR
from src.build_excel_model import build
from src.hood_data_transform import main as transform
from src.hood_sec_extract_v3 import main as extract
from src.validate_model import validate

logger = logging.getLogger(__name__)


def run_pipeline(
    skip_extract: bool = False, sample: bool = False, scenario: str = "base"
) -> None:
    """Run the pipeline and stop at the first stage that fails.

    Args:
        skip_extract: Use the raw CSVs already in data/ instead of calling SEC EDGAR.
        sample: Use the committed snapshot in data/sample/. Needs no network.
        scenario: bull, base or bear.

    Raises:
        RuntimeError: If the workbook fails validation.
    """
    if not (skip_extract or sample):
        logger.info("── Extract SEC data ──")
        extract([])
    logger.info("── Transform data ──")
    transform(SAMPLE_DIR if sample else DATA_DIR)
    logger.info("── Build Excel model ──")
    path = build(scenario)
    logger.info("── Validate model ──")
    if not validate(path):
        raise RuntimeError(f"{path.name} failed validation. See the checks above.")
    logger.info("Workbook: %s", path)
