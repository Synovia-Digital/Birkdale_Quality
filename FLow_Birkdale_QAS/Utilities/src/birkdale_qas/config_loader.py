from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict


def load_config(config_path: str | Path) -> Dict[str, Any]:
    path = Path(config_path).resolve()
    with path.open("r", encoding="utf-8-sig") as fh:
        config = json.load(fh)

    config["_config_path"] = str(path)
    config["_utilities_root"] = str(path.parent)

    def _resolve(relative_or_abs: str) -> str:
        p = Path(relative_or_abs)
        return str(p if p.is_absolute() else (path.parent / p).resolve())

    ref = config.get("reference_data", {})
    for key in ("party_master_path", "uom_normalization_path", "historical_summary_path"):
        if ref.get(key):
            ref[key] = _resolve(ref[key])
    config["reference_data"] = ref

    rules_file = config.get("rules_file")
    if rules_file:
        config["rules_file"] = _resolve(rules_file)

    return config
