from __future__ import annotations

from dataclasses import dataclass, asdict
from pathlib import Path
from typing import Dict, Any

import fitz  # PyMuPDF


@dataclass
class ScanClassification:
    page_count: int
    text_chars: int
    image_pages: int
    image_ratio: float
    is_scan: bool
    reason: str

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


def classify_pdf(pdf_path: str | Path) -> Dict[str, Any]:
    path = Path(pdf_path)
    doc = fitz.open(str(path))
    page_count = len(doc)
    text_chars = 0
    image_pages = 0

    for page in doc:
        txt = (page.get_text("text") or "").strip()
        text_chars += len(txt)
        if page.get_images(full=True):
            image_pages += 1

    image_ratio = (image_pages / page_count) if page_count else 0.0
    is_scan = text_chars < max(80, page_count * 20) and image_ratio >= 0.5

    reason = "scan_pdf" if is_scan else "non_scan_pdf"
    return ScanClassification(
        page_count=page_count,
        text_chars=text_chars,
        image_pages=image_pages,
        image_ratio=image_ratio,
        is_scan=is_scan,
        reason=reason,
    ).to_dict()
