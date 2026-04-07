from __future__ import annotations

import re
from pathlib import Path
from typing import Dict, Tuple, Optional

import fitz  # PyMuPDF
from PIL import Image, ImageOps, ImageFilter

try:
    import pytesseract
except Exception:  # pragma: no cover
    pytesseract = None


def render_page(pdf_path: str | Path, page_number: int = 0, dpi: int = 350) -> Image.Image:
    doc = fitz.open(str(pdf_path))
    page = doc.load_page(page_number)
    zoom = dpi / 72.0
    pix = page.get_pixmap(matrix=fitz.Matrix(zoom, zoom), alpha=False)
    img = Image.frombytes("RGB", [pix.width, pix.height], pix.samples)
    return img


def preprocess_for_ocr(img: Image.Image) -> Image.Image:
    gray = ImageOps.grayscale(img)
    gray = ImageOps.autocontrast(gray)
    gray = gray.filter(ImageFilter.MedianFilter(size=3))
    return gray


def crop_zone(img: Image.Image, box_pct: Tuple[float, float, float, float]) -> Image.Image:
    w, h = img.size
    x1, y1, x2, y2 = box_pct
    box = (int(x1 * w), int(y1 * h), int(x2 * w), int(y2 * h))
    return img.crop(box)


def ocr_text(img: Image.Image, psm: int = 6) -> str:
    if pytesseract is None:
        raise RuntimeError("pytesseract is not installed. Install Tesseract OCR and pytesseract.")
    cfg = f"--oem 1 --psm {psm}"
    return pytesseract.image_to_string(preprocess_for_ocr(img), config=cfg)


def normalize_whitespace(text: str) -> str:
    return re.sub(r"\s+", " ", (text or "")).strip()


def extract_number(text: str) -> Optional[float]:
    if not text:
        return None
    m = re.search(r"(?<!\d)(\d{1,3}(?:,\d{3})*(?:\.\d+)?|\d+\.\d+)(?!\d)", text.replace(" ", ""))
    if not m:
        return None
    try:
        return float(m.group(1).replace(",", ""))
    except Exception:
        return None
