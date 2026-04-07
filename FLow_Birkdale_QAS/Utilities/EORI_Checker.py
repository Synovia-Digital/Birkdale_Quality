"""
EORI_Lookup.py — Synovia Fusion
Prefix-Routed EORI Validation Utility

Routes:
  GB prefix  → HMRC UK REST API  (batches of 10, no auth required)
  XI / EU    → EU Commission SOAP service (raw XML, no WSDL dependency)
  Other      → flagged as unrecognised

Notes:
  - EU Commission WAF requires a browser-like User-Agent header
  - EU response uses abbreviated tags: <r> for result, <n> for name
  - Both quirks are handled below

Input:  Excel file with EORI column (Sheet 1)
Output: "Validation Results" tab added to same workbook
"""

import re
import requests
import xml.etree.ElementTree as ET
from datetime import datetime
import openpyxl
from openpyxl.styles import Font, PatternFill, Alignment, Border, Side

# ── Configuration ──────────────────────────────────────────────────────────────
INPUT_FILE  = r"D:\BKD_Data_Model\EORI.xlsx"
OUTPUT_FILE = r"D:\BKD_Data_Model\EORI.xlsx"

HMRC_PROD_URL    = "https://api.service.hmrc.gov.uk/customs/eori/lookup/check-multiple-eori"
HMRC_SANDBOX_URL = "https://test-api.service.hmrc.gov.uk/customs/eori/lookup/check-multiple-eori"
EU_SOAP_URL      = "https://ec.europa.eu/taxation_customs/dds2/eos/validation/services/validation"

USE_HMRC_SANDBOX = False   # Flip True for HMRC sandbox testing

# Browser-like User-Agent — required by EU Commission WAF (returns 502 without it)
HTTP_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36"

EU_PREFIXES = {
    "XI", "AT", "BE", "BG", "HR", "CY", "CZ", "DK", "EE", "FI", "FR",
    "DE", "GR", "HU", "IE", "IT", "LV", "LT", "LU", "MT", "NL", "PL",
    "PT", "RO", "SK", "SI", "ES", "SE"
}
GB_PATTERN = re.compile(r"^GB\d{12,15}$")
SOAP_NS = "http://eori.ws.eos.dds.s/"

# ── Styling ────────────────────────────────────────────────────────────────────
HEADER_FONT  = Font(name="Arial", bold=True, color="FFFFFF", size=11)
HEADER_FILL  = PatternFill("solid", fgColor="0D1B2A")
DATA_FONT    = Font(name="Arial", size=10)
VALID_FILL   = PatternFill("solid", fgColor="C6EFCE")
INVALID_FILL = PatternFill("solid", fgColor="FFC7CE")
ERROR_FILL   = PatternFill("solid", fgColor="FFEB9C")
THIN_BORDER  = Border(
    left=Side(style="thin"), right=Side(style="thin"),
    top=Side(style="thin"), bottom=Side(style="thin"))

RESULT_HEADERS = [
    "EORI", "Route", "Valid", "Status", "Trader Name",
    "Street", "City", "Postcode", "Country",
    "Processing Date", "Error / Notes"
]
COL_WIDTHS = [20, 16, 8, 20, 30, 35, 20, 12, 32, 20, 40]


# ── Helpers ────────────────────────────────────────────────────────────────────
def _row(eori, route, valid, status, name="", street="", city="",
         postcode="", country="", proc_date="", error=""):
    return dict(eori=eori, route=route, valid=valid, status=status,
                traderName=name, street=street, city=city,
                postcode=postcode, country=country,
                processingDate=proc_date, error=error)


def _err(eori, route, error):
    return _row(eori, route, None, "Error", error=error)


# ── Read Input ─────────────────────────────────────────────────────────────────
def read_eori_list(path):
    wb = openpyxl.load_workbook(path)
    ws = wb.active
    eoris = []
    for row in ws.iter_rows(min_row=2, max_col=1, values_only=True):
        val = str(row[0]).strip() if row[0] else ""
        if val:
            eoris.append(val)
    wb.close()
    return eoris


def classify(eori):
    prefix = eori[:2].upper()
    if prefix == "GB" and GB_PATTERN.match(eori):
        return "HMRC_UK"
    if prefix in EU_PREFIXES:
        return "EU_SOAP"
    return "UNKNOWN"


# ── HMRC UK REST (batches of 10) ──────────────────────────────────────────────
def lookup_hmrc(eoris):
    url = HMRC_SANDBOX_URL if USE_HMRC_SANDBOX else HMRC_PROD_URL
    results = []
    for i in range(0, len(eoris), 10):
        batch = eoris[i:i + 10]
        try:
            resp = requests.post(url, json={"eoris": batch},
                                 headers={"Accept": "application/json",
                                           "Content-Type": "application/json",
                                           "User-Agent": HTTP_UA},
                                 timeout=30)
            if resp.status_code == 200:
                for item in resp.json():
                    cd = item.get("companyDetails", {})
                    addr = cd.get("address", {})
                    results.append(_row(
                        eori=item["eori"], route="HMRC UK",
                        valid=item.get("valid", False),
                        status="Valid" if item.get("valid") else "Invalid",
                        name=cd.get("traderName", ""),
                        street=addr.get("streetAndNumber", ""),
                        city=addr.get("cityName", ""),
                        postcode=addr.get("postcode", ""),
                        country="GB",
                        proc_date=item.get("processingDate", "")))
            else:
                for e in batch:
                    results.append(_err(e, "HMRC UK",
                                        f"HTTP {resp.status_code}: {resp.text[:200]}"))
        except Exception as ex:
            for e in batch:
                results.append(_err(e, "HMRC UK", str(ex)))
    return results


# ── EU Commission SOAP (raw XML) ──────────────────────────────────────────────
#
# Quirks discovered in production:
#   1. WAF blocks requests without a browser-like User-Agent → 502
#   2. Response uses abbreviated element names:
#        <r>  instead of <result>   (per WSDL complexType eoriResponse)
#        <n>  instead of <name>     (trader name)
#      We handle both variants for resilience.

def _build_envelope(eoris):
    eori_els = "".join(f'<eori xmlns="{SOAP_NS}">{e}</eori>' for e in eoris)
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<soapenv:Envelope xmlns:soapenv="http://schemas.xmlsoap.org/soap/envelope/"
                  xmlns:s="{SOAP_NS}">
  <soapenv:Body>
    <s:validateEORI>{eori_els}</s:validateEORI>
  </soapenv:Body>
</soapenv:Envelope>"""


def _child_text(parent, *tag_names):
    """Find first matching child by any of the given tag names."""
    for tag in tag_names:
        el = parent.find(tag)
        if el is not None and el.text:
            return el.text.strip()
        # Also check with namespace
        el = parent.find(f"{{{SOAP_NS}}}{tag}")
        if el is not None and el.text:
            return el.text.strip()
    return ""


def _parse_eu_response(xml_text, eoris):
    results = []
    try:
        root = ET.fromstring(xml_text)

        # Find <return> element (no namespace in practice)
        return_el = None
        for el in root.iter():
            if el.tag == "return" or el.tag.endswith("}return"):
                return_el = el
                break
        if return_el is None:
            return [_err(e, "EU Commission", "No <return> element in response") for e in eoris]

        request_date = _child_text(return_el, "requestDate")

        # Result elements: API returns <r>, WSDL says <result> — check both
        result_els = return_el.findall("r")
        if not result_els:
            result_els = return_el.findall("result")
        if not result_els:
            result_els = return_el.findall(f"{{{SOAP_NS}}}result")

        for r_el in result_els:
            eori_val    = _child_text(r_el, "eori")
            status_code = _child_text(r_el, "status")
            valid       = (status_code == "0")

            results.append(_row(
                eori=eori_val,
                route="EU Commission",
                valid=valid,
                status=_child_text(r_el, "statusDescr") or ("Valid" if valid else "Invalid"),
                name=_child_text(r_el, "n", "name"),           # <n> or <name>
                street=_child_text(r_el, "street"),
                city=_child_text(r_el, "city"),
                postcode=_child_text(r_el, "postalCode"),
                country=_child_text(r_el, "country"),
                proc_date=request_date,
                error=_child_text(r_el, "errorReason")))

        # Flag any submitted EORIs missing from response
        responded = {r["eori"] for r in results}
        for e in eoris:
            if e not in responded:
                results.append(_err(e, "EU Commission", "Not returned in response"))

    except ET.ParseError as pe:
        return [_err(e, "EU Commission", f"XML parse error: {pe}") for e in eoris]
    return results


def _parse_soap_fault(xml_text):
    """Extract faultstring from a SOAP Fault response."""
    try:
        root = ET.fromstring(xml_text)
        for el in root.iter():
            if el.tag.endswith("}faultstring") or el.tag == "faultstring":
                return el.text.strip() if el.text else "Unknown SOAP Fault"
    except ET.ParseError:
        pass
    return None


def _call_eu_batch(batch, attempt=1, max_retries=2):
    """Call EU SOAP for a single batch (max 10). Retries on transient 500s."""
    import time
    try:
        resp = requests.post(
            EU_SOAP_URL,
            data=_build_envelope(batch).encode("utf-8"),
            headers={
                "Content-Type": "text/xml; charset=utf-8",
                "SOAPAction": "",
                "User-Agent": HTTP_UA,
            },
            timeout=30)

        if resp.status_code == 200:
            return _parse_eu_response(resp.text, batch)

        # Parse SOAP Fault for a cleaner error message
        fault_msg = _parse_soap_fault(resp.text)
        if fault_msg:
            err_text = f"SOAP Fault: {fault_msg}"
        else:
            err_text = f"HTTP {resp.status_code}: {resp.text[:200].replace(chr(10), ' ').strip()}"

        # Retry on 500 (transient server errors)
        if resp.status_code == 500 and attempt <= max_retries:
            time.sleep(2 * attempt)
            return _call_eu_batch(batch, attempt + 1, max_retries)

        return [_err(e, "EU Commission", err_text) for e in batch]

    except Exception as ex:
        if attempt <= max_retries:
            time.sleep(2 * attempt)
            return _call_eu_batch(batch, attempt + 1, max_retries)
        return [_err(e, "EU Commission", str(ex)) for e in batch]


def lookup_eu(eoris):
    """Validate EU/XI EORIs in batches of 10 (EU Commission max per request)."""
    results = []
    for i in range(0, len(eoris), 10):
        batch = eoris[i:i + 10]
        results.extend(_call_eu_batch(batch))
    return results


# ── Write Results Tab ─────────────────────────────────────────────────────────
def write_results(path, all_results):
    wb = openpyxl.load_workbook(path)
    if "Validation Results" in wb.sheetnames:
        del wb["Validation Results"]
    ws = wb.create_sheet("Validation Results")

    for c, header in enumerate(RESULT_HEADERS, 1):
        cell = ws.cell(row=1, column=c, value=header)
        cell.font, cell.fill = HEADER_FONT, HEADER_FILL
        cell.alignment = Alignment(horizontal="center", vertical="center")
        cell.border = THIN_BORDER

    for rx, r in enumerate(all_results, 2):
        vals = [r["eori"], r["route"], r["valid"], r["status"], r["traderName"],
                r["street"], r["city"], r["postcode"], r["country"],
                r["processingDate"], r["error"]]
        for c, v in enumerate(vals, 1):
            cell = ws.cell(row=rx, column=c, value=v)
            cell.font, cell.border = DATA_FONT, THIN_BORDER
            cell.alignment = Alignment(vertical="center")

        vc = ws.cell(row=rx, column=3)
        if r["valid"] is True:
            vc.fill = VALID_FILL
        elif r["valid"] is False:
            vc.fill = INVALID_FILL
        else:
            vc.fill = ERROR_FILL

    for i, w in enumerate(COL_WIDTHS, 1):
        ws.column_dimensions[openpyxl.utils.get_column_letter(i)].width = w

    ws.auto_filter.ref = f"A1:K{len(all_results) + 1}"
    ws.sheet_properties.tabColor = "1E88E5"
    wb.save(path)
    return len(all_results)


# ── Main ───────────────────────────────────────────────────────────────────────
def main():
    print("=" * 60)
    print("  EORI Validation Utility — Synovia Fusion")
    print(f"  {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("=" * 60)

    eoris = read_eori_list(INPUT_FILE)
    print(f"\n  Loaded {len(eoris)} EORI(s)")

    seen = set()
    unique = [e for e in eoris if e not in seen and not seen.add(e)]
    print(f"  Unique: {len(unique)}  (dupes removed: {len(eoris) - len(unique)})")

    gb, eu, unk = [], [], []
    for e in unique:
        r = classify(e)
        (gb if r == "HMRC_UK" else eu if r == "EU_SOAP" else unk).append(e)

    print(f"\n  Routing:")
    print(f"    HMRC UK  (GB):     {len(gb)}")
    print(f"    EU SOAP  (XI/EU):  {len(eu)}")
    print(f"    Unknown:           {len(unk)}")

    all_results = []

    if gb:
        tag = "SANDBOX" if USE_HMRC_SANDBOX else "PROD"
        print(f"\n  → HMRC [{tag}] — {len(gb)} EORI(s)...")
        all_results.extend(lookup_hmrc(gb))

    if eu:
        print(f"  → EU Commission — {len(eu)} EORI(s)...")
        all_results.extend(lookup_eu(eu))

    for e in unk:
        all_results.append(_err(e, "UNKNOWN", f"Unrecognised prefix '{e[:2]}'"))

    v  = sum(1 for r in all_results if r["valid"] is True)
    iv = sum(1 for r in all_results if r["valid"] is False)
    er = sum(1 for r in all_results if r["valid"] is None)
    print(f"\n  Results: {v} valid, {iv} invalid, {er} error(s)")

    n = write_results(OUTPUT_FILE, all_results)
    print(f"  ✓ {n} row(s) → '{OUTPUT_FILE}' [Validation Results]")
    print()


if __name__ == "__main__":
    main()
