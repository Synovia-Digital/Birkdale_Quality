from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, List

from .io_utils import copy_file, utc_now_iso, write_json, write_jsonl
from .queue_manager import QueueManager


def write_outputs(
    queue_manager: QueueManager,
    source_pdf: Path,
    raw_extraction: Dict[str, Any],
    document: Dict[str, Any],
    summary: Dict[str, Any],
    validations: List[Dict[str, Any]],
    route: str,
) -> Dict[str, str]:
    work_item_id = str(document["document_id"])
    working_dir = queue_manager.working_item_dir(work_item_id)

    source_copy = copy_file(source_pdf, working_dir / source_pdf.name)

    sidecar_src = document.get("metadata", {}).get("source_sidecar_path")
    if sidecar_src and Path(sidecar_src).exists():
        copy_file(sidecar_src, working_dir / Path(sidecar_src).name)

    received_manifest = {
        "document_id": work_item_id,
        "received_at_utc": utc_now_iso(),
        "source_pdf_name": source_pdf.name,
        "source_pdf_path": str(source_pdf),
        "working_dir": str(working_dir),
    }
    received_path = write_json(queue_manager.path("received") / f"{work_item_id}.received.json", received_manifest)

    extracted_path = write_json(queue_manager.path("extracted") / f"{work_item_id}.normalized.json", document)
    summary_path = write_json(queue_manager.path("summaries") / f"{work_item_id}.summary.json", summary)

    bundle = {
        "document_id": work_item_id,
        "route": route,
        "written_at_utc": utc_now_iso(),
        "document": document,
        "summary": summary,
        "validations": validations,
    }
    routed_path = write_json(queue_manager.path(route) / f"{work_item_id}.bundle.json", bundle)

    archive_dir = queue_manager.path("archive") / work_item_id
    archive_pdf = copy_file(source_pdf, archive_dir / source_pdf.name)

    metrics_path = write_jsonl(
        queue_manager.path("metrics") / "birkdale_qas_daily.jsonl",
        {
            "document_id": work_item_id,
            "route": route,
            "line_count_total": summary.get("line_count_total"),
            "line_count_products": summary.get("line_count_products"),
            "line_count_charges": summary.get("line_count_charges"),
            "doc_confidence": document.get("metadata", {}).get("doc_confidence"),
            "has_hard_fail": any(v["severity"] == "hard_fail" and v["status"] == "fail" for v in validations),
        },
    )

    return {
        "source_copy": str(source_copy),
        "received_manifest": str(received_path),
        "normalized_json": str(extracted_path),
        "summary_json": str(summary_path),
        "routed_bundle": str(routed_path),
        "archive_pdf": str(archive_pdf),
        "metrics_file": str(metrics_path),
    }
