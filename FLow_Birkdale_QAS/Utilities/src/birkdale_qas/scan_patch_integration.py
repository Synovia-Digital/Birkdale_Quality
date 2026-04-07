from __future__ import annotations

from pathlib import Path
from typing import Any, Dict

from .providers.scan_ocr_provider import extract_document


def process_pdf_with_scan_patch(pdf_path: str | Path) -> Dict[str, Any]:
    """
    Thin integration shim.

    Your orchestrator can call this instead of the old sidecar provider:
        result = process_pdf_with_scan_patch(pdf_path)
    """
    return extract_document(pdf_path)
