from __future__ import annotations

from typing import Any, Dict, List


def determine_route(document: Dict[str, Any], validations: List[Dict[str, Any]], config: Dict[str, Any]) -> str:
    doc_conf = float(document.get("metadata", {}).get("doc_confidence") or 0.0)
    provider_status = document.get("metadata", {}).get("provider_status") or ""

    has_hard_fail = any(v["severity"] == "hard_fail" and v["status"] == "fail" for v in validations)
    has_warning_fail = any(v["severity"] == "warning" and v["status"] == "fail" for v in validations)

    if provider_status == "no_sidecar_found" and config["routing"].get("review_if_no_sidecar", True):
        return "review"

    if doc_conf < float(config["routing"]["review_min_confidence"]):
        return "rejected"

    if has_hard_fail:
        return "review"

    if has_warning_fail and config["routing"].get("review_on_warning_fail", True):
        return "review"

    if doc_conf < float(config["routing"]["validated_min_confidence"]):
        return "review"

    return "validated"
