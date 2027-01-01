"""
Render the README screenshots in assets/ from a workbook.

    python scripts/render_assets.py sample/HOOD_Financial_Model.xlsx

Needs LibreOffice and pdftoppm (poppler). Each sheet becomes one PNG. On the statement
sheets the quarters before the last actual year are hidden, so the text stays readable
at README width. The workbook itself is not changed.
"""

from __future__ import annotations

import re
import subprocess
import sys
import tempfile
from pathlib import Path

from openpyxl import load_workbook
from openpyxl.worksheet.dimensions import ColumnDimension
from openpyxl.worksheet.properties import PageSetupProperties

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from config import LAST_ACTUAL_YEAR, REPO_ROOT
from src.recalc import soffice_path

ASSETS = {
    "Assumptions": "assumptions_sheet",
    "Income Statement": "income_statement",
    "Balance Sheet": "balance_sheet",
    "Cash Flow": "cash_flow",
    "Valuation": "valuation_analysis",
    "Sensitivity Analysis": "sensitivity_analysis",
    "Model Guide": "model_guide",
}
DPI = 140  # keeps every file under the 500 KB pre-commit limit
HIDE_OLD_QUARTERS = {"Income Statement", "Balance Sheet", "Cash Flow"}


def prepare(source: Path, target: Path) -> list[str]:
    """Save a copy that prints one sheet per page. Returns the sheet names in order."""
    wb = load_workbook(source)
    for ws in wb.worksheets:
        ws.sheet_properties.pageSetUpPr = PageSetupProperties(fitToPage=True)
        ws.page_setup.orientation = "landscape" if ws.title in HIDE_OLD_QUARTERS else "portrait"
        ws.page_setup.paperSize = ws.PAPERSIZE_A3
        ws.page_setup.fitToWidth = ws.page_setup.fitToHeight = 1
        for side in ("left", "right", "top", "bottom", "header", "footer"):
            setattr(ws.page_margins, side, 0.2)
        ws.oddHeader.center.text = ws.oddFooter.center.text = ""
        if ws.title in HIDE_OLD_QUARTERS:
            # A note spans the label and the first eight quarters. Most of those get hidden, so
            # stretch it over the whole sheet, which leaves the same width showing.
            for area in list(ws.merged_cells.ranges):
                if ws.cell(area.min_row, 1).alignment.wrap_text:
                    ws.unmerge_cells(area.coord)
                    ws.merge_cells(
                        start_row=area.min_row,
                        start_column=1,
                        end_row=area.max_row,
                        end_column=ws.max_column,
                    )
            # LibreOffice stores equal widths as one B:S range. Split it, or hiding B hides all.
            width = ws.column_dimensions["B"].width
            for cell in ws[3][1:]:
                label = str(cell.value or "")
                ws.column_dimensions[cell.column_letter] = ColumnDimension(
                    ws,
                    index=cell.column_letter,
                    width=width,
                    customWidth=True,
                    hidden=label.startswith("Q") and int(label[3:]) < LAST_ACTUAL_YEAR,
                )
    wb.save(target)
    return wb.sheetnames


def main(source: Path) -> None:
    """Workbook -> PDF -> one cropped PNG per sheet in assets/."""
    with tempfile.TemporaryDirectory() as tmp:
        copy = Path(tmp) / "model.xlsx"
        sheets = prepare(source, copy)
        subprocess.run(
            [
                str(soffice_path()),
                f"-env:UserInstallation=file://{tmp}/profile",
                "--headless",
                "--convert-to",
                "pdf",
                "--outdir",
                tmp,
                str(copy),
            ],
            check=True,
            capture_output=True,
            timeout=180,
        )
        boxes = subprocess.run(
            ["pdftotext", "-bbox", f"{tmp}/model.pdf", "-"],
            check=True,
            capture_output=True,
            text=True,
            timeout=180,
        ).stdout
        pages = boxes.split("<page ")[1:]
        if len(pages) != len(sheets):
            raise RuntimeError(f"expected {len(sheets)} pages, got {len(pages)}")
        for number, (sheet, page) in enumerate(zip(sheets, pages), start=1):
            right = max(float(x) for x in re.findall(r'xMax="([\d.]+)"', page)) + 14
            bottom = max(float(y) for y in re.findall(r'yMax="([\d.]+)"', page)) + 14
            scale = DPI / 72
            subprocess.run(
                [
                    "pdftoppm",
                    "-r",
                    str(DPI),
                    "-f",
                    str(number),
                    "-l",
                    str(number),
                    "-x",
                    "0",
                    "-y",
                    "0",
                    "-W",
                    str(round(right * scale)),
                    "-H",
                    str(round(bottom * scale)),
                    "-png",
                    "-singlefile",
                    f"{tmp}/model.pdf",
                    str(REPO_ROOT / "assets" / ASSETS[sheet]),
                ],
                check=True,
                timeout=180,
            )


if __name__ == "__main__":
    main(Path(sys.argv[1]))
