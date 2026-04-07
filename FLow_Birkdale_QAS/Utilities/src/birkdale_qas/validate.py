from __future__ import annotations

import csv
from pathlib import Path
from typing import Any, Dict, List, Optional

from .io_utils import read_json


def _result(rule_id: str, severity: str, status: str, message: str, **extra: Any) -> Dict[str, Any]:
    payload = {
        "rule_id": rule_id,
        "severity": severity,
        "status": status,
        "message": message,
    }
    payload.update(extra)
    return payload


def _load_rule_meta(config: Dict[str, Any]) -> Dict[str, Dict[str, Any]]:
    path = config.get("rules_file")
    if not path:
        return {}
    try:
        rules = read_json(path)
    except FileNotFoundError:
        return {}
    return {rule["rule_id"]: rule for rule in rules.get("rules", [])}


def _severity(rule_meta: Dict[str, Dict[str, Any]], rule_id: str, fallback: str) -> str:
    return str(rule_meta.get(rule_id, {}).get("severity", fallback))


def _weight_tolerance(expected: float | None, config: Dict[str, Any]) -> float:
    expected = abs(expected or 0.0)
    fixed = float(config["validation"]["weight_tolerance_kg"])
    pct = float(config["validation"]["weight_tolerance_pct"])
    return max(fixed, expected * pct)


def _value_tolerance(config: Dict[str, Any]) -> float:
    return float(config["validation"]["value_tolerance"])


def _compare(actual: float | None, expected: float | None, tolerance: float) -> Dict[str, Any]:
    if actual is None or expected is None:
        return {"pass": False, "delta": None}
    delta = round(float(actual) - float(expected), 3)
    return {"pass": abs(delta) <= tolerance, "delta": delta}


def _text_present(value: Any) -> bool:
    return value is not None and str(value).strip() != ""


def _load_history_row(document: Dict[str, Any], config: Dict[str, Any]) -> Optional[Dict[str, str]]:
    history_path = config.get("reference_data", {}).get("historical_summary_path")
    if not history_path or not Path(history_path).exists():
        return None

    keys = {
        "consignor_key": (document["parties"]["consignor"].get("name") or "").strip().lower(),
        "consignee_key": (document["parties"]["consignee"].get("name") or "").strip().lower(),
        "deliver_to_key": (document["parties"]["deliver_to"].get("name") or "").strip().lower(),
    }

    with Path(history_path).open("r", encoding="utf-8-sig", newline="") as fh:
        for row in csv.DictReader(fh):
            if all((row.get(k) or "").strip().lower() == v for k, v in keys.items() if v):
                return row
    return None


def validate_document(document: Dict[str, Any], summary: Dict[str, Any], config: Dict[str, Any]) -> List[Dict[str, Any]]:
    rule_meta = _load_rule_meta(config)
    results: List[Dict[str, Any]] = []

    header = document.get("header", {})
    parties = document.get("parties", {})
    lines = document.get("lines", [])

    # Required field checks
    required_field_specs = [
        ("HDR_001", "header.packing_list_no", header.get("packing_list_no")),
        ("HDR_002", "header.total_gross_weight_kg", header.get("total_gross_weight_kg")),
        ("HDR_003", "header.total_net_weight_kg", header.get("total_net_weight_kg")),
        ("HDR_004", "header.total_value_gbp", header.get("total_value_gbp")),
        ("PRT_001", "parties.consignee.name", parties.get("consignee", {}).get("name")),
        ("PRT_002", "parties.deliver_to.name", parties.get("deliver_to", {}).get("name")),
        ("PRT_003", "parties.consignor.name", parties.get("consignor", {}).get("name")),
        ("LIN_001", "lines", len(lines)),
    ]
    for rule_id, field_name, value in required_field_specs:
        passed = bool(value)
        results.append(
            _result(
                rule_id,
                _severity(rule_meta, rule_id, "hard_fail"),
                "pass" if passed else "fail",
                f"Required field check for {field_name}",
                field=field_name,
                actual=value,
            )
        )

    # Page count expectation
    if config.get("document", {}).get("single_page_only"):
        page_count = document.get("metadata", {}).get("page_count")
        passed = page_count in (None, 1)
        results.append(
            _result(
                "DOC_001",
                _severity(rule_meta, "DOC_001", "warning"),
                "pass" if passed else "fail",
                "Document should be single-page for this template",
                actual=page_count,
                expected=1,
            )
        )

    # Reconciliation checks
    gross_cmp = _compare(summary.get("gross_weight_sum_kg"), header.get("total_gross_weight_kg"), _weight_tolerance(header.get("total_gross_weight_kg"), config))
    results.append(
        _result(
            "SUM_001",
            _severity(rule_meta, "SUM_001", "hard_fail"),
            "pass" if gross_cmp["pass"] else "fail",
            "Header gross weight must reconcile to line gross weight sum",
            actual=summary.get("gross_weight_sum_kg"),
            expected=header.get("total_gross_weight_kg"),
            delta=gross_cmp["delta"],
            tolerance=_weight_tolerance(header.get("total_gross_weight_kg"), config),
        )
    )

    net_cmp = _compare(summary.get("net_weight_sum_kg"), header.get("total_net_weight_kg"), _weight_tolerance(header.get("total_net_weight_kg"), config))
    results.append(
        _result(
            "SUM_002",
            _severity(rule_meta, "SUM_002", "hard_fail"),
            "pass" if net_cmp["pass"] else "fail",
            "Header net weight must reconcile to line net weight sum",
            actual=summary.get("net_weight_sum_kg"),
            expected=header.get("total_net_weight_kg"),
            delta=net_cmp["delta"],
            tolerance=_weight_tolerance(header.get("total_net_weight_kg"), config),
        )
    )

    value_cmp = _compare(summary.get("line_value_sum_gbp"), header.get("total_value_gbp"), _value_tolerance(config))
    results.append(
        _result(
            "SUM_003",
            _severity(rule_meta, "SUM_003", "hard_fail"),
            "pass" if value_cmp["pass"] else "fail",
            "Header value must reconcile to line value sum",
            actual=summary.get("line_value_sum_gbp"),
            expected=header.get("total_value_gbp"),
            delta=value_cmp["delta"],
            tolerance=_value_tolerance(config),
        )
    )

    # Gross >= net at document level
    doc_gross = header.get("total_gross_weight_kg")
    doc_net = header.get("total_net_weight_kg")
    passed_doc_weight_order = (
        doc_gross is not None and doc_net is not None and float(doc_gross) >= float(doc_net)
    )
    results.append(
        _result(
            "SUM_004",
            _severity(rule_meta, "SUM_004", "hard_fail"),
            "pass" if passed_doc_weight_order else "fail",
            "Document gross weight must be greater than or equal to net weight",
            actual={"gross": doc_gross, "net": doc_net},
        )
    )

    # Gross >= net at line level
    bad_lines = [
        int(line["line_no"])
        for line in lines
        if line.get("gross_weight_kg") is not None
        and line.get("net_weight_kg") is not None
        and float(line["gross_weight_kg"]) < float(line["net_weight_kg"])
    ]
    results.append(
        _result(
            "SUM_005",
            _severity(rule_meta, "SUM_005", "warning"),
            "pass" if not bad_lines else "fail",
            "Each line should have gross weight greater than or equal to net weight",
            actual={"line_numbers": bad_lines},
        )
    )

    # Country summary present
    has_country = any(_text_present(line.get("country_code")) for line in lines)
    results.append(
        _result(
            "SUM_006",
            _severity(rule_meta, "SUM_006", "warning"),
            "pass" if has_country else "fail",
            "At least one country code should be present in lines",
        )
    )

    # Charge line handling
    weighted_charge_lines = [
        int(line["line_no"])
        for line in lines
        if line.get("line_type") == "charge" and (
            float(line.get("gross_weight_kg") or 0.0) > 0.0
            or float(line.get("net_weight_kg") or 0.0) > 0.0
        )
    ]
    results.append(
        _result(
            "LIN_002",
            _severity(rule_meta, "LIN_002", "warning"),
            "pass" if not weighted_charge_lines else "fail",
            "Charge lines should normally not carry weight",
            actual={"line_numbers": weighted_charge_lines},
        )
    )

    # Mixed UOM info
    uom_count = len(summary.get("qty_by_uom", []))
    results.append(
        _result(
            "QTY_001",
            _severity(rule_meta, "QTY_001", "info"),
            "pass",
            "Qty is summarized by UOM; mixed UOM values are not blindly combined",
            actual={"uom_bucket_count": uom_count},
        )
    )

    # Historical summary checks
    history = _load_history_row(document, config)
    if history:
        mad_multiplier = float(config["validation"]["historical_mad_multiplier"])

        def _check_hist(rule_id: str, metric_name: str, actual_value: float | None) -> None:
            median = history.get(f"median_{metric_name}")
            mad = history.get(f"mad_{metric_name}")
            if actual_value is None or not median or not mad:
                return
            median_f = float(median)
            mad_f = float(mad)
            lower = median_f - (mad_multiplier * mad_f)
            upper = median_f + (mad_multiplier * mad_f)
            passed = lower <= float(actual_value) <= upper
            results.append(
                _result(
                    rule_id,
                    _severity(rule_meta, rule_id, "warning"),
                    "pass" if passed else "fail",
                    f"Historical check for {metric_name}",
                    actual=actual_value,
                    expected_range={"min": round(lower, 3), "max": round(upper, 3)},
                    baseline={"median": median_f, "mad": mad_f},
                )
            )

        _check_hist("ANA_001", "value_per_kg_gbp", summary.get("value_per_kg_gbp"))
        _check_hist("ANA_002", "gross_weight_kg", summary.get("gross_weight_sum_kg"))
        _check_hist("ANA_003", "line_count", summary.get("line_count_total"))
        _check_hist("ANA_004", "package_count", header.get("package_count"))
    else:
        results.append(
            _result(
                "ANA_000",
                _severity(rule_meta, "ANA_000", "info"),
                "pass",
                "No historical baseline row matched this party combination",
            )
        )

    return results
