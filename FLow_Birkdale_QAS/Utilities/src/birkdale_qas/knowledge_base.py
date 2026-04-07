from __future__ import annotations

import json
from pathlib import Path
from typing import Dict, Any


def load_birkdale_knowledge() -> Dict[str, Any]:
    path = Path(__file__).with_name("birkdale_knowledge.json")
    with path.open("r", encoding="utf-8-sig") as fh:
        return json.load(fh)
