"""
Shared fixtures.

The data and output folders are redirected to a temp folder before any project module
is imported, so a test run never touches data/ or output/. Everything is built from the
committed snapshot in data/sample/. No test needs the network.
"""

from __future__ import annotations

import os
import tempfile

_TMP = tempfile.TemporaryDirectory(prefix="hood-tests-")
os.environ["HOOD_DATA_DIR"] = f"{_TMP.name}/data"
os.environ["HOOD_OUTPUT_DIR"] = f"{_TMP.name}/output"

import pytest  # noqa: E402
from openpyxl import load_workbook  # noqa: E402

from config import SAMPLE_DIR  # noqa: E402
from src.build_excel_model import SCENARIOS, build  # noqa: E402
from src.hood_data_transform import main as transform  # noqa: E402
from src.recalc import recalc_required, recalculate, soffice_path  # noqa: E402


@pytest.fixture(scope="session")
def built():
    """Scenario name -> workbook path, all three built from the snapshot."""
    transform(SAMPLE_DIR)
    return {name: build(name) for name in SCENARIOS}


@pytest.fixture(scope="session")
def soffice():
    """Skip without LibreOffice, except where REQUIRE_RECALC=1 (CI) makes that a failure."""
    if soffice_path() is None:
        if recalc_required():
            pytest.fail("REQUIRE_RECALC=1 but LibreOffice is not installed")
        pytest.skip("LibreOffice is not installed")


@pytest.fixture(scope="session")
def calculated(built, soffice, tmp_path_factory):
    """Scenario name -> recalculated workbook, read as values."""
    out = tmp_path_factory.mktemp("calculated")
    return {
        name: load_workbook(recalculate(path, out / path.name), data_only=True)
        for name, path in built.items()
    }
