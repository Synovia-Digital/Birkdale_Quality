from __future__ import annotations

import logging
from pathlib import Path
from typing import Any, Dict, List

from .io_utils import sha256_of_file, write_json
from .normalize import normalize_extraction
from .providers import SidecarProvider
from .queue_manager import QueueManager
from .router import determine_route
from .summarize import build_summaries
from .validate import validate_document
from .writer import write_outputs


logger = logging.getLogger(__name__)


class Pipeline:
    def __init__(self, config: Dict[str, Any]) -> None:
        self.config = config
        self.inbound_root = Path(config["paths"]["inbound_root"])
        self.output_root = Path(config["paths"]["output_root"])
        self.queue_manager = QueueManager(self.output_root, config["paths"]["queue_names"])

        sidecar_pattern = config["document"].get("sidecar_pattern", "{stem}.aer.json")
        self.provider = SidecarProvider(sidecar_pattern=sidecar_pattern)

    def discover_pdfs(self) -> List[Path]:
        allowed = {ext.lower() for ext in self.config["document"]["allowed_extensions"]}
        if not self.inbound_root.exists():
            logger.warning("Inbound root does not exist: %s", self.inbound_root)
            return []
        return sorted(
            path for path in self.inbound_root.iterdir()
            if path.is_file() and path.suffix.lower() in allowed
        )

    def build_work_item_id(self, pdf_path: Path) -> str:
        digest = sha256_of_file(pdf_path)[:12]
        safe_stem = "".join(ch if ch.isalnum() or ch in ("-", "_") else "_" for ch in pdf_path.stem)
        return f"{safe_stem}__{digest}"

    def run(self) -> Dict[str, Any]:
        self.queue_manager.ensure()
        processed = []

        pdfs = self.discover_pdfs()
        logger.info("Discovered %s PDF file(s) in %s", len(pdfs), self.inbound_root)

        for pdf_path in pdfs:
            work_item_id = self.build_work_item_id(pdf_path)
            logger.info("Processing %s as %s", pdf_path.name, work_item_id)

            raw = self.provider.extract(pdf_path, work_item_id)
            raw["source_pdf_path"] = str(pdf_path)

            document = normalize_extraction(raw, self.config)
            summary = build_summaries(document)
            validations = validate_document(document, summary, self.config)
            route = determine_route(document, validations, self.config)

            written = write_outputs(
                queue_manager=self.queue_manager,
                source_pdf=pdf_path,
                raw_extraction=raw,
                document=document,
                summary=summary,
                validations=validations,
                route=route,
            )

            processing_manifest = {
                "document_id": work_item_id,
                "source_pdf": str(pdf_path),
                "route": route,
                "written_files": written,
            }
            write_json(self.queue_manager.working_item_dir(work_item_id) / "processing_manifest.json", processing_manifest)
            processed.append(processing_manifest)
            logger.info("Completed %s -> %s", work_item_id, route)

        return {
            "processed_count": len(processed),
            "processed": processed,
        }
