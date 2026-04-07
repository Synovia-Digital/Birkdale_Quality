from __future__ import annotations

from collections import defaultdict
from typing import Any, Dict, List


def _safe_sum(values: List[float | None]) -> float:
    return round(sum(v for v in values if isinstance(v, (int, float))), 3)


def build_summaries(document: Dict[str, Any]) -> Dict[str, Any]:
    lines = document.get("lines", []) or []
    products = [line for line in lines if line.get("line_type") == "product"]
    charges = [line for line in lines if line.get("line_type") == "charge"]

    qty_by_uom: dict[str, float] = defaultdict(float)
    by_country: dict[str, Dict[str, Any]] = {}

    for line in lines:
        uom = line.get("uom_raw") or "UNKNOWN"
        qty = line.get("qty") or 0.0
        qty_by_uom[str(uom)] += float(qty)

        country = line.get("country_code") or "UNKNOWN"
        bucket = by_country.setdefault(
            country,
            {"country_code": country, "line_count": 0, "gross_weight_kg": 0.0, "net_weight_kg": 0.0, "line_value_gbp": 0.0},
        )
        bucket["line_count"] += 1
        bucket["gross_weight_kg"] += float(line.get("gross_weight_kg") or 0.0)
        bucket["net_weight_kg"] += float(line.get("net_weight_kg") or 0.0)
        bucket["line_value_gbp"] += float(line.get("line_value_gbp") or 0.0)

    total_gross = _safe_sum([line.get("gross_weight_kg") for line in lines])
    total_net = _safe_sum([line.get("net_weight_kg") for line in lines])
    total_value = _safe_sum([line.get("line_value_gbp") for line in lines])

    summary = {
        "line_count_total": len(lines),
        "line_count_products": len(products),
        "line_count_charges": len(charges),
        "gross_weight_sum_kg": total_gross,
        "net_weight_sum_kg": total_net,
        "line_value_sum_gbp": total_value,
        "qty_by_uom": [
            {"uom_raw": uom, "qty_total": round(total, 3)}
            for uom, total in sorted(qty_by_uom.items())
        ],
        "by_country_code": [
            {
                "country_code": item["country_code"],
                "line_count": item["line_count"],
                "gross_weight_kg": round(item["gross_weight_kg"], 3),
                "net_weight_kg": round(item["net_weight_kg"], 3),
                "line_value_gbp": round(item["line_value_gbp"], 2),
            }
            for item in sorted(by_country.values(), key=lambda x: x["country_code"])
        ],
        "gross_minus_net_kg": round(total_gross - total_net, 3),
        "value_per_kg_gbp": round(total_value / total_gross, 3) if total_gross else None,
        "exception_flags": [],
    }

    if len(summary["qty_by_uom"]) > 1:
        summary["exception_flags"].append("mixed_uom_detected")

    if charges:
        summary["exception_flags"].append("charge_lines_present")

    return summary
