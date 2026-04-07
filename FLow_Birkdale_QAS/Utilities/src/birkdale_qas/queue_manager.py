from __future__ import annotations

from pathlib import Path
from typing import Dict

from .io_utils import ensure_dir


class QueueManager:
    def __init__(self, output_root: str, queue_names: Dict[str, str]) -> None:
        self.output_root = Path(output_root)
        self.queue_names = queue_names

    def ensure(self) -> None:
        for folder in self.queue_names.values():
            ensure_dir(self.output_root / folder)

    def path(self, key: str) -> Path:
        return ensure_dir(self.output_root / self.queue_names[key])

    def working_item_dir(self, work_item_id: str) -> Path:
        return ensure_dir(self.path("working") / work_item_id)
