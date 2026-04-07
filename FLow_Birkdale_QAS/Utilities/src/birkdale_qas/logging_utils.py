from __future__ import annotations

import logging
from pathlib import Path

from .io_utils import ensure_dir


def setup_logging(log_path: str | Path, level: str = "INFO") -> None:
    target = Path(log_path)
    ensure_dir(target.parent)

    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        handlers=[
            logging.FileHandler(target, encoding="utf-8"),
            logging.StreamHandler(),
        ],
    )
