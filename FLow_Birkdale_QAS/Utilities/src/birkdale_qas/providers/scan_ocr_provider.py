from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any, Dict, List, Optional

from ..knowledge_base import load_birkdale_knowledge
from ..ocr_utils import render_page, crop_zone, ocr_text, normalize_whitespace, extract_number
from ..scan_classifier import classify_pdf


def _find_invoice(text: str, pattern: str) -> Optional[str]:
    m = re.search(pattern, text or "")
    return m.group(0) if m else None


def _parse_packages(text: str) -> tuple[Optional[int], Optional[str]]:
    m = re.search(r"(\d+)\s+([A-Za-z]+)", text or "")
    if not m:
        return None, None
    return int(m.group(1)), m.group(2)


def _extract_header_fields(zone_text: str, totals_text: str, knowledge: Dict[str, Any]) -> Dict[str, Any]:
    defaults = knowledge["known_header_defaults"]
    invoice = _find_invoice(zone_text, knowledge["invoice_pattern"])
    date_match = re.search(r"(\d{2}/\d{2}/\d{4})", zone_text or "")
    gross = None
    net = None
    total_value = None
    packages_count = None
    packages_uom = None

    for line in (totals_text or "").splitlines():
        l = normalize_whitespace(line).lower()
        if "gross weight" in l:
            gross = extract_number(line)
        elif "net weight" in l:
            net = extract_number(line)
        elif "value" in l:
            total_value = extract_number(line)
        elif "package" in l:
            packages_count, packages_uom = _parse_packages(line)

    return {
        "packing_list_no": invoice,
        "date": date_match.group(1) if date_match else None,
        "trade_terms": defaults.get("trade_terms"),
        "credit_terms": defaults.get("credit_terms"),
        "carrier": defaults.get("carrier"),
        "reason_for_export": defaults.get("reason_for_export"),
        "terms_of_trade": defaults.get("terms_of_trade"),
        "total_gross_weight_kg": gross,
        "total_net_weight_kg": net,
        "total_value_gbp": total_value,
        "package_count": packages_count,
        "package_uom": packages_uom,
    }


def _derive_party(role: str, ocr_block: str, knowledge: Dict[str, Any]) -> Dict[str, Any]:
    base = knowledge["known_parties"][role].copy()
    base["confidence"] = 0.85 if ocr_block else 0.55
    base["derived"] = True
    base["source"] = "knowledge_base+scan_template"
    return base


def _score_country(code: Optional[str], allowed: List[str]) -> Optional[str]:
    if not code:
        return None
    code = re.sub(r"[^A-Z]", "", str(code).upper())
    return code if code in allowed else None


def _parse_line_row(raw_line: str, allowed_countries: List[str]) -> Optional[Dict[str, Any]]:
    tokens = normalize_whitespace(raw_line).split(" ")
    if len(tokens) < 8:
        return None
    if not re.match(r"^\d{6,12}$", tokens[0]):
        return None

    country = _score_country(tokens[-1], allowed_countries)
    nums = []
    for tok in tokens[-6:-1]:
        try:
            nums.append(float(tok.replace(",", "")))
        except Exception:
            nums.append(None)

    desc = " ".join(tokens[2:-6]).strip() if len(tokens) > 8 else None
    return {
        "full_code": tokens[0],
        "st_code": tokens[1] if len(tokens) > 1 else None,
        "description": desc,
        "location": "CV",
        "qty": None,
        "uom": None,
        "gross_weight_kg": nums[0] if len(nums) > 0 else None,
        "net_weight_kg": nums[1] if len(nums) > 1 else None,
        "line_value_gbp": nums[2] if len(nums) > 2 else None,
        "country_code": country,
        "raw_row": raw_line,
    }


def _parse_lines(table_text: str, knowledge: Dict[str, Any]) -> List[Dict[str, Any]]:
    allowed_countries = knowledge["common_country_codes"]
    lines: List[Dict[str, Any]] = []
    for raw in (table_text or "").splitlines():
        row = _parse_line_row(raw, allowed_countries)
        if row:
            row["line_no"] = len(lines) + 1
            row["confidence"] = 0.45
            row["line_type"] = "product"
            lines.append(row)
    return lines


def _validate(doc: Dict[str, Any], knowledge: Dict[str, Any]) -> List[Dict[str, Any]]:
    tol = knowledge["validation_tolerances"]
    vals: List[Dict[str, Any]] = []

    lines = doc.get("lines", [])
    line_value_sum = sum(x.get("line_value_gbp") or 0 for x in lines)
    gross_sum = sum(x.get("gross_weight_kg") or 0 for x in lines)
    net_sum = sum(x.get("net_weight_kg") or 0 for x in lines)

    header = doc["header"]
    hv = header.get("total_value_gbp")
    hg = header.get("total_gross_weight_kg")
    hn = header.get("total_net_weight_kg")

    vals.append({
        "rule_id": "S01",
        "severity": "hard_fail",
        "status": "pass" if header.get("packing_list_no") else "fail",
        "check": "packing list number present",
        "detail": header.get("packing_list_no")
    })

    vals.append({
        "rule_id": "S02",
        "severity": "warning",
        "status": "pass" if lines else "fail",
        "check": "at least one line extracted",
        "detail": f"{len(lines)} line(s)"
    })

    if hv is not None:
        vals.append({
            "rule_id": "S03",
            "severity": "warning",
            "status": "pass" if abs(line_value_sum - hv) <= max(tol["value_abs_gbp"], hv * tol["value_rel_pct"]) else "fail",
            "check": "line values roughly match header total",
            "detail": f"Lines: £{line_value_sum:,.2f} vs Header: £{hv:,.2f}"
        })
    if hg is not None:
        vals.append({
            "rule_id": "S04",
            "severity": "warning",
            "status": "pass" if abs(gross_sum - hg) <= tol["gross_weight_abs_kg"] else "fail",
            "check": "gross weights roughly match header total",
            "detail": f"Lines: {gross_sum:,.2f}kg vs Header: {hg:,.2f}kg"
        })
    if hn is not None:
        vals.append({
            "rule_id": "S05",
            "severity": "warning",
            "status": "pass" if abs(net_sum - hn) <= tol["net_weight_abs_kg"] else "fail",
            "check": "nett weights roughly match header total",
            "detail": f"Lines: {net_sum:,.2f}kg vs Header: {hn:,.2f}kg"
        })
    return vals


def extract_document(pdf_path: str | Path) -> Dict[str, Any]:
    knowledge = load_birkdale_knowledge()
    scan_meta = classify_pdf(pdf_path)
    if not scan_meta["is_scan"]:
        return {
            "status": "ignored",
            "route": "ignored_non_scan",
            "document": {
                "template_name": knowledge["template_name"],
                "header": {},
                "parties": {},
                "footer": {},
                "lines": [],
                "metadata": {
                    **scan_meta,
                    "provider_status": "ignored_non_scan",
                    "doc_confidence": 0.0,
                    "source_pdf_path": str(pdf_path),
                },
                "validations": [],
            },
        }

    img = render_page(pdf_path, page_number=0, dpi=350)
    zones = knowledge["zones"]

    zone_text = {name: ocr_text(crop_zone(img, tuple(box)), psm=6 if name != "line_table" else 11)
                 for name, box in zones.items()}

    header = _extract_header_fields(zone_text.get("header_left", ""), zone_text.get("header_totals", ""), knowledge)
    parties = {
        "consignee": _derive_party("consignee", zone_text.get("consignee_left", ""), knowledge),
        "deliver_to": _derive_party("consignee", zone_text.get("deliver_to", ""), knowledge),
        "consignor": _derive_party("consignor", zone_text.get("footer_text", ""), knowledge),
    }
    footer = {
        "exporter_reference_no": knowledge["known_parties"]["consignor"]["eori_no"],
        "exporter_name": knowledge["known_parties"]["consignor"]["name"],
        "place_and_date": header.get("date"),
        "registered_office_name": knowledge["known_parties"]["consignor"]["name"],
    }

    lines = _parse_lines(zone_text.get("line_table", ""), knowledge)
    doc_confidence = 0.35
    if header.get("packing_list_no"):
        doc_confidence += 0.20
    if header.get("total_value_gbp") is not None:
        doc_confidence += 0.15
    if lines:
        doc_confidence += min(0.25, len(lines) / 200.0)
    if zone_text.get("consignee_left"):
        doc_confidence += 0.05

    normalized = {
        "template_name": knowledge["template_name"],
        "header": header,
        "parties": parties,
        "footer": footer,
        "lines": lines,
        "metadata": {
            **scan_meta,
            "provider_status": "scan_ocr_template_provider",
            "doc_confidence": round(min(doc_confidence, 0.95), 3),
            "source_pdf_path": str(pdf_path),
            "source_sidecar_path": None,
        },
        "provenance": [{"zone": k, "sample_text": normalize_whitespace(v)[:250]} for k, v in zone_text.items()],
    }
    validations = _validate(normalized, knowledge)
    normalized["validations"] = validations

    hard_fails = any(v["severity"] == "hard_fail" and v["status"] == "fail" for v in validations)
    route = "validated" if (not hard_fails and normalized["metadata"]["doc_confidence"] >= 0.60) else "review"

    return {"status": "ok", "route": route, "document": normalized}
