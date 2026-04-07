from __future__ import annotations

from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any, Dict


class ExtractionProvider(ABC):
    @abstractmethod
    def extract(self, pdf_path: Path, work_item_id: str) -> Dict[str, Any]:
        raise NotImplementedError
