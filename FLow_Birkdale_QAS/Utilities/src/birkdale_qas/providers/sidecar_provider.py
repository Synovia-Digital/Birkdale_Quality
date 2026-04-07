from __future__ import annotations

from pathlib import Path
from typing import Any, Dict

from ..io_utils import read_json
from ..provider_contract import ExtractionProvider


class SidecarProvider(ExtractionProvider):
    def __init__(self, sidecar_pattern: str = "{stem}.aer.json") -> None:
        self.sidecar_pattern = sidecar_pattern

    def _sidecar_path(self, pdf_path: Path) -> Path:
        return pdf_path.with_name(self.sidecar_pattern.format(stem=pdf_path.stem))

    def extract(self, pdf_path: Path, work_item_id: str) -> Dict[str, Any]:
        sidecar_path = self._sidecar_path(pdf_path)

        if sidecar_path.exists():
            payload = read_json(sidecar_path)
            payload.setdefault("document_id", work_item_id)
            payload.setdefault("file_name", pdf_path.name)
            payload.setdefault("provider_status", "sidecar_loaded")
            payload.setdefault("source_sidecar_path", str(sidecar_path))
            return payload

        return {
            "document_id": work_item_id,
            "file_name": pdf_path.name,
            "provider_status": "no_sidecar_found",
            "source_sidecar_path": str(sidecar_path),
            "doc_confidence": 0.0,
            "page_count": None,
            "header": {},
            "parties": {},
            "footer": {},
            "lines": [],
            "provenance": [],
            "quality": {},
        }
