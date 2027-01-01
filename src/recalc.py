"""
Recalculate a workbook with headless LibreOffice.

openpyxl writes formulas but never evaluates them, so a freshly built workbook has
no numbers in it. LibreOffice opens it, calculates every cell and saves it again.
The builder uses this to ship a workbook with values, and the validator uses it to
check the numbers and not only the formulas.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import tempfile
from pathlib import Path

from openpyxl import load_workbook


class RecalcError(RuntimeError):
    """LibreOffice is missing or could not recalculate the workbook."""


def soffice_path() -> str | None:
    """Path to LibreOffice, or None when it is not installed."""
    mac = "/Applications/LibreOffice.app/Contents/MacOS/soffice"
    return (
        shutil.which("soffice")
        or shutil.which("libreoffice")
        or (mac if os.path.exists(mac) else None)
    )


def recalc_required() -> bool:
    """True when REQUIRE_RECALC=1. CI sets it, so a missing LibreOffice is a failure there."""
    return os.environ.get("REQUIRE_RECALC") == "1"


def recalculate(src: Path, dst: Path) -> Path:
    """Write a recalculated copy of src to dst. src and dst may be the same file.

    The copy handed to LibreOffice is saved by openpyxl first, which drops any stored
    values. That forces a real calculation, so a stale number cannot survive.
    """
    exe = soffice_path()
    if exe is None:
        raise RecalcError("LibreOffice (soffice) not found")
    with tempfile.TemporaryDirectory() as tmp:
        bare = Path(tmp) / "in" / src.name
        bare.parent.mkdir()
        wb = load_workbook(src)
        wb.save(bare)
        wb.close()
        out_dir = Path(tmp) / "out"
        try:
            run = subprocess.run(
                [
                    exe,
                    f"-env:UserInstallation=file://{tmp}/profile",
                    "--headless",
                    "--convert-to",
                    "xlsx:Calc MS Excel 2007 XML",
                    "--outdir",
                    str(out_dir),
                    str(bare),
                ],
                capture_output=True,
                text=True,
                timeout=180,
                check=False,
            )
        except subprocess.TimeoutExpired as exc:
            raise RecalcError("LibreOffice timed out") from exc
        out = out_dir / src.name
        if not out.exists():
            raise RecalcError(f"LibreOffice produced no file: {run.stderr.strip()[:300]}")
        shutil.copyfile(out, dst)
    return dst
