"""
HOOD Financial Pipeline: entry point

Usage:
    python main.py --sample                   # offline, from the committed snapshot
    python main.py --sample --scenario bull   # same data, bull case
    python main.py                            # live: pull filings from SEC EDGAR first
    python main.py --skip-extract             # reuse the raw CSVs already in data/
"""

import argparse
import logging
import sys

from src.pipeline import run_pipeline


def main() -> None:
    """Parse the command line and run the pipeline."""
    parser = argparse.ArgumentParser(description="HOOD Financial Pipeline")
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--sample", action="store_true",
                        help="build from the committed snapshot in data/sample/ (no network)")
    source.add_argument("--skip-extract", action="store_true",
                        help="use the raw CSVs already in data/")
    parser.add_argument("--scenario", choices=["bull", "base", "bear"], default="base")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s  %(levelname)-8s  %(message)s",
        datefmt="%H:%M:%S",
    )
    logger = logging.getLogger(__name__)
    try:
        run_pipeline(skip_extract=args.skip_extract, sample=args.sample, scenario=args.scenario)
    except Exception as e:
        logger.error("Pipeline failed: %s", e)
        sys.exit(1)


if __name__ == "__main__":
    main()
