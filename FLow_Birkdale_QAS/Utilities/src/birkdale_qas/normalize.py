from __future__ import annotations

import re
from pathlib import Path
from typing import Any, Dict, List, Optional

from .io_utils import utc_now_iso


_DECIMAL_RE = re.compile(r"[^0-9.\-]")


def _clean_text(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _clean_lines(value: Any) -> List[str]:
    if value is None:
        return []
    if isinstance(value, list):
        return [str(v).strip() for v in value if str(v).strip()]
    text = str(value).replace("\r", "\n")
    return [part.strip() for part in text.split("\n") if part.strip()]


def _to_float(value: Any) -> Optional[float]:
    if value in (None, ""):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    text = _DECIMAL_RE.sub("", str(value))
    if text in ("", "-", ".", "-.", ".-"):
        return None
    try:
        return float(text)
    except ValueError:
        return None


def _uom_parse(uom_raw: str | None) -> Dict[str, Any]:
    if not uom_raw:
        return {"pack_type": None, "pack_size": None, "base_units_estimated": None}

    uom = uom_raw.strip()
    lowered = uom.lower()

    if lowered == "each":
        return {"pack_type": "EACH", "pack_size": 1, "base_units_estimated": None}
    if lowered == "pairs":
        return {"pack_type": "PAIR", "pack_size": 2, "base_units_estimated": None}
    if lowered == "pack":
        return {"pack_type": "PACK", "pack_size": None, "base_units_estimated": None}

    match = re.search(r"box\s+of\s+(\d+)", lowered)
    if match:
        size = int(match.group(1))
        return {"pack_type": "BOX", "pack_size": size, "base_units_estimated": size}

    return {"pack_type": uom.upper(), "pack_size": None, "base_units_estimated": None}


def _classify_line_type(description: str | None, full_code: str | None) -> str:
    desc = (description or "").lower()
    if "charge" in desc or "delivery contribution" in desc:
        return "charge"
    if not description and not full_code:
        return "text_only"
    return "product"


def _normalize_party(payload: Dict[str, Any] | None) -> Dict[str, Any]:
    payload = payload or {}
    return {
        "name": _clean_text(payload.get("name")),
        "address_lines": _clean_lines(payload.get("address_lines") or payload.get("address")),
        "eori_no": _clean_text(payload.get("eori_no") or payload.get("eori")),
        "confidence": _to_float(payload.get("confidence")),
        "derived": bool(payload.get("derived")) if payload.get("derived") is not None else None,
        "source": _clean_text(payload.get("source")),
    }


def _resolve_consignor(raw: Dict[str, Any], parties: Dict[str, Any]) -> Dict[str, Any]:
    consignor = _normalize_party(parties.get("consignor"))

    if consignor.get("name"):
        consignor["derived"] = False if consignor.get("derived") is None else consignor["derived"]
        consignor["source"] = consignor.get("source") or "explicit"
        return consignor

    footer = raw.get("footer", {}) or {}
    footer_exporter = _clean_text(footer.get("exporter_name"))
    footer_registered = _clean_text(footer.get("registered_office_name"))

    if footer_exporter:
        consignor.update(
            {
                "name": footer_exporter,
                "derived": True,
                "source": "footer_exporter_name",
            }
        )
        return consignor

    if footer_registered:
        consignor.update(
            {
                "name": footer_registered,
                "derived": True,
                "source": "footer_registered_office_name",
            }
        )
        return consignor

    return consignor


def normalize_extraction(raw: Dict[str, Any], config: Dict[str, Any]) -> Dict[str, Any]:
    header_raw = raw.get("header", {}) or {}
    parties_raw = raw.get("parties", {}) or {}
    footer_raw = raw.get("footer", {}) or {}

    parties = {
        "consignee": _normalize_party(parties_raw.get("consignee")),
        "deliver_to": _normalize_party(parties_raw.get("deliver_to")),
    }
    parties["consignor"] = _resolve_consignor(raw, parties_raw)

    lines: List[Dict[str, Any]] = []
    for idx, line in enumerate(raw.get("lines", []) or [], start=1):
        description = _clean_text(line.get("description") or line.get("description_raw"))
        full_code = _clean_text(line.get("full_code"))
        uom_raw = _clean_text(line.get("uom_raw") or line.get("uom"))
        uom_meta = _uom_parse(uom_raw)

        lines.append(
            {
                "line_no": line.get("line_no") or idx,
                "full_code": full_code,
                "st_code": _clean_text(line.get("st_code")),
                "description_raw": description,
                "description_norm": description,
                "location": _clean_text(line.get("location")),
                "qty": _to_float(line.get("qty")),
                "uom_raw": uom_raw,
                "pack_type": uom_meta["pack_type"],
                "pack_size": uom_meta["pack_size"],
                "base_units_estimated": (
                    (_to_float(line.get("qty")) or 0.0) * uom_meta["base_units_estimated"]
                    if _to_float(line.get("qty")) is not None and uom_meta["base_units_estimated"] is not None
                    else None
                ),
                "gross_weight_kg": _to_float(line.get("gross_weight_kg") or line.get("gross_weight")),
                "net_weight_kg": _to_float(line.get("net_weight_kg") or line.get("net_weight")),
                "line_value_gbp": _to_float(line.get("line_value_gbp") or line.get("line_value")),
                "country_code": _clean_text(line.get("country_code")),
                "line_type": _classify_line_type(description, full_code),
                "confidence": _to_float(line.get("confidence")),
            }
        )

    normalized = {
        "document_id": raw.get("document_id"),
        "file_name": raw.get("file_name"),
        "template_name": raw.get("template_name") or config["document"]["template_name"],
        "header": {
            "packing_list_no": _clean_text(header_raw.get("packing_list_no")),
            "trade_terms": _clean_text(header_raw.get("trade_terms")),
            "credit_terms": _clean_text(header_raw.get("credit_terms")),
            "carrier": _clean_text(header_raw.get("carrier")),
            "reason_for_export": _clean_text(header_raw.get("reason_for_export")),
            "terms_of_trade": _clean_text(header_raw.get("terms_of_trade")),
            "total_gross_weight_kg": _to_float(header_raw.get("total_gross_weight_kg") or header_raw.get("total_gross_weight")),
            "total_net_weight_kg": _to_float(header_raw.get("total_net_weight_kg") or header_raw.get("total_net_weight")),
            "total_value_gbp": _to_float(header_raw.get("total_value_gbp") or header_raw.get("total_value")),
            "package_count": _to_float(header_raw.get("package_count") or header_raw.get("no_of_packages")),
            "package_uom": _clean_text(header_raw.get("package_uom") or header_raw.get("unit_of_packages")),
        },
        "parties": parties,
        "footer": {
            "period_from": _clean_text(footer_raw.get("period_from")),
            "period_to": _clean_text(footer_raw.get("period_to")),
            "exporter_reference_no": _clean_text(footer_raw.get("exporter_reference_no")),
            "exporter_name": _clean_text(footer_raw.get("exporter_name")),
            "place_and_date": _clean_text(footer_raw.get("place_and_date")),
            "signature_name": _clean_text(footer_raw.get("signature_name")),
            "registered_office_name": _clean_text(footer_raw.get("registered_office_name")),
        },
        "lines": lines,
        "metadata": {
            "page_count": raw.get("page_count"),
            "doc_confidence": _to_float(raw.get("doc_confidence")) or 0.0,
            "provider_status": _clean_text(raw.get("provider_status")),
            "source_sidecar_path": _clean_text(raw.get("source_sidecar_path")),
            "source_pdf_path": _clean_text(raw.get("source_pdf_path")),
            "quality": raw.get("quality", {}) or {},
            "normalized_at_utc": utc_now_iso(),
        },
        "provenance": raw.get("provenance", []) or [],
    }

    return normalized
