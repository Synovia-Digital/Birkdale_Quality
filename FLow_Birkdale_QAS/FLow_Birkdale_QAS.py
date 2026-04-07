"""
EORI_Lookup.py — Synovia Fusion
Prefix-Routed EORI Validation Utility

Routes:
  GB prefix  → HMRC UK REST API  (batches of 10)
  XI / EU    → EU Commission SOAP service (raw XML — no WSDL fetch required)
  Other      → flagged as unrecognised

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

USE_HMRC_SANDBOX = False   # Set True to test against HMRC sandbox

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
    top=Side(style="thin"), bottom=Side(style="thin")
)

RESULT_HEADERS = [
    "EORI", "Route", "Valid", "Status", "Trader Name",
    "Street", "City", "Postcode", "Country",
    "Processing Date", "Error / Notes"
]
COL_WIDTHS = [20, 16, 8, 20, 30, 30, 20, 12, 10, 26, 40]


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
                                           "Content-Type": "application/json"},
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
                    results.append(_err(e, "HMRC UK", f"HTTP {resp.status_code}: {resp.text[:200]}"))
        except Exception as ex:
            for e in batch:
                results.append(_err(e, "HMRC UK", str(ex)))
    return results


# ── EU Commission SOAP (raw XML — no WSDL dependency) ─────────────────────────
def _build_envelope(eoris):
    eori_els = "".join(f'<eori xmlns="{SOAP_NS}">{e}</eori>' for e in eoris)
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<soapenv:Envelope xmlns:soapenv="http://schemas.xmlsoap.org/soap/envelope/"
                  xmlns:s="{SOAP_NS}">
  <soapenv:Body>
    <s:validateEORI>{eori_els}</s:validateEORI>
  </soapenv:Body>
</soapenv:Envelope>"""


def _parse_response(xml_text, eoris):
    results = []
    try:
        root = ET.fromstring(xml_text)
        ns_env = "http://schemas.xmlsoap.org/soap/envelope/"
        body = root.find(f".//{{{ns_env}}}Body")
        if body is None:
            return [_err(e, "EU Commission", "No SOAP Body") for e in eoris]

        return_el = body.find(f".//{{{SOAP_NS}}}return")
        if return_el is None:
            return [_err(e, "EU Commission", "No return element") for e in eoris]

        rd = return_el.find(f"{{{SOAP_NS}}}requestDate")
        request_date = rd.text.strip() if rd is not None and rd.text else ""

        def _txt(parent, tag):
            el = parent.find(f"{{{SOAP_NS}}}{tag}")
            return el.text.strip() if el is not None and el.text else ""

        for r_el in return_el.findall(f"{{{SOAP_NS}}}result"):
            eori_val = _txt(r_el, "eori")
            status_code = _txt(r_el, "status")
            valid = (status_code == "0")
            results.append(_row(
                eori=eori_val, route="EU Commission", valid=valid,
                status=_txt(r_el, "statusDescr") or ("Valid" if valid else "Invalid"),
                name=_txt(r_el, "name"), street=_txt(r_el, "street"),
                city=_txt(r_el, "city"), postcode=_txt(r_el, "postalCode"),
                country=_txt(r_el, "country"), proc_date=request_date,
                error=_txt(r_el, "errorReason")))

        responded = {r["eori"] for r in results}
        for e in eoris:
            if e not in responded:
                results.append(_err(e, "EU Commission", "Not returned in response"))

    except ET.ParseError as pe:
        return [_err(e, "EU Commission", f"XML parse error: {pe}") for e in eoris]
    return results


def lookup_eu(eoris):
    try:
        resp = requests.post(
            EU_SOAP_URL,
            data=_build_envelope(eoris).encode("utf-8"),
            headers={"Content-Type": "text/xml; charset=utf-8", "SOAPAction": ""},
            timeout=30)
        if resp.status_code == 200:
            return _parse_response(resp.text, eoris)
        else:
            snippet = resp.text[:300].replace("\n", " ").strip()
            return [_err(e, "EU Commission", f"HTTP {resp.status_code}: {snippet}") for e in eoris]
    except Exception as ex:
        return [_err(e, "EU Commission", str(ex)) for e in eoris]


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

    v = sum(1 for r in all_results if r["valid"] is True)
    iv = sum(1 for r in all_results if r["valid"] is False)
    er = sum(1 for r in all_results if r["valid"] is None)
    print(f"\n  Results: {v} valid, {iv} invalid, {er} error(s)")

    n = write_results(OUTPUT_FILE, all_results)
    print(f"  ✓ {n} row(s) → '{OUTPUT_FILE}' [Validation Results]")
    print()


if __name__ == "__main__":
    main()
