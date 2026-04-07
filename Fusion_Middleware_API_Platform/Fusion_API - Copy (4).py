"""
tss_test_data_gen.py
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
Synovia Flow  ·  TSS Test Data Generator
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
Creates:
  · 5 ENS Headers  (tomorrow morning, 07:00 – 11:00 UTC)
  · 2 Consignments per Header  (10 total)
  · 3 Goods Items per Consignment from a 10-product catalogue
    (rotated: items 1-3 → Cons A, items 4-6 → Cons B)

Outputs  (D:\\WIP_out\\Test_data\\):
  ├── TSS_Test_Data.xlsx          Full linked workbook (6 sheets)
  ├── headers.json               Header payloads + TSS responses
  ├── consignments.json          Consignment payloads + TSS responses
  ├── goods.json                 Goods payloads + TSS responses
  └── session.json               Full session state (linkage, log)

Every field is captured:
  · Pre-send payload fields
  · TSS response fields (ref, status, MRN, goods_id, error)
  · Metadata (timestamp, HTTP status, attempt number)

All sheets are cross-linked by ENS→DEC→GoodsId chain.
"""

from __future__ import annotations
import sys, json, time, datetime, pathlib, traceback
import requests
from openpyxl import Workbook
from openpyxl.styles import (Font, PatternFill, Alignment, Border, Side,
                              GradientFill)
from openpyxl.utils import get_column_letter

# ─────────────────────────────────────────────────────────────────────────────
#  CONFIG
# ─────────────────────────────────────────────────────────────────────────────

BASE_URL  = "https://api.tsstestenv.co.uk/api/x_fhmrc_tss_api/v1/tss_api"
OUT_DIR   = pathlib.Path(r"D:\WIP_out\Test_data")
TOMORROW  = (datetime.date.today() + datetime.timedelta(days=1)).strftime("%d/%m/%Y")

AUTH_POLL_INTERVAL = 20   # seconds between poll attempts
AUTH_POLL_TIMEOUT  = 600  # seconds before giving up

# ─────────────────────────────────────────────────────────────────────────────
#  CREDENTIALS  —  BKD / tsstestenv
# ─────────────────────────────────────────────────────────────────────────────

USERNAME = "API.TSS0012045"
PASSWORD = "B1rkD4L3Connect1v!ty2026!!"

# ─────────────────────────────────────────────────────────────────────────────
#  EXCEL THEME
# ─────────────────────────────────────────────────────────────────────────────

NAVY    = "0B1623"
AMBER   = "F59E0B"
AMBER_L = "FFF8E7"
GREEN   = "065F46"
GREEN_L = "D1FAE5"
RED_L   = "FEE2E2"
BLUE_L  = "EFF6FF"
GREY    = "F3F4F6"
WHITE   = "FFFFFF"
TX_DARK = "1E293B"
TX_MID  = "64748B"

def mk_font(bold=False, color=TX_DARK, size=9, name="Calibri"):
    return Font(bold=bold, color=color, size=size, name=name)

def mk_fill(hex_color):
    return PatternFill("solid", fgColor=hex_color)

def mk_border(style="thin"):
    s = Side(style=style, color="E2E8F0")
    return Border(left=s, right=s, top=s, bottom=s)

def mk_center():
    return Alignment(horizontal="center", vertical="center", wrap_text=True)

def mk_left():
    return Alignment(horizontal="left", vertical="center", wrap_text=True)

def mk_mono(bold=False, color=TX_DARK):
    return Font(bold=bold, color=color, size=8.5, name="Consolas")

# ─────────────────────────────────────────────────────────────────────────────
#  STATIC DATA  —  5 HEADERS
# ─────────────────────────────────────────────────────────────────────────────

HEADER_DEFS = [
    {
        # ── TSS payload fields ──────────────────────────────────────────────
        "op_type":                    "create",
        "movement_type":              "3a",
        "identity_no_of_transport":   "BKD-GEN-H01",
        "nationality_of_transport":   "GB",
        "conveyance_ref":             "CMR-BKD-GEN-01",
        "carrier_eori":               "XI123456789001",
        "arrival_date_time":          f"{TOMORROW} 07:00:00",
        "arrival_port":               "GBBET",
        "place_of_loading":           "GBFXT",
        "place_of_unloading":         "GBBET",
        "seal_number":                "SL-BKD-GEN-01",
        "route":                      "2",
        # ── metadata ────────────────────────────────────────────────────────
        "_label": "H01",
        "_desc":  "Early morning arrival — automotive parts consignment",
    },
    {
        "op_type":                    "create",
        "movement_type":              "3a",
        "identity_no_of_transport":   "BKD-GEN-H02",
        "nationality_of_transport":   "GB",
        "conveyance_ref":             "CMR-BKD-GEN-02",
        "carrier_eori":               "XI123456789001",
        "arrival_date_time":          f"{TOMORROW} 08:00:00",
        "arrival_port":               "GBBET",
        "place_of_loading":           "GBFXT",
        "place_of_unloading":         "GBBET",
        "seal_number":                "SL-BKD-GEN-02",
        "route":                      "2",
        "_label": "H02",
        "_desc":  "08:00 arrival — mixed engineering supplies",
    },
    {
        "op_type":                    "create",
        "movement_type":              "3a",
        "identity_no_of_transport":   "BKD-GEN-H03",
        "nationality_of_transport":   "GB",
        "conveyance_ref":             "CMR-BKD-GEN-03",
        "carrier_eori":               "XI123456789001",
        "arrival_date_time":          f"{TOMORROW} 09:00:00",
        "arrival_port":               "GBBET",
        "place_of_loading":           "GBFXT",
        "place_of_unloading":         "GBBET",
        "seal_number":                "SL-BKD-GEN-03",
        "route":                      "2",
        "_label": "H03",
        "_desc":  "09:00 arrival — rubber hose and fittings",
    },
    {
        "op_type":                    "create",
        "movement_type":              "3a",
        "identity_no_of_transport":   "BKD-GEN-H04",
        "nationality_of_transport":   "GB",
        "conveyance_ref":             "CMR-BKD-GEN-04",
        "carrier_eori":               "XI123456789001",
        "arrival_date_time":          f"{TOMORROW} 10:00:00",
        "arrival_port":               "GBBET",
        "place_of_loading":           "GBFXT",
        "place_of_unloading":         "GBBET",
        "seal_number":                "SL-BKD-GEN-04",
        "route":                      "2",
        "_label": "H04",
        "_desc":  "10:00 arrival — mechanical components",
    },
    {
        "op_type":                    "create",
        "movement_type":              "3a",
        "identity_no_of_transport":   "BKD-GEN-H05",
        "nationality_of_transport":   "GB",
        "conveyance_ref":             "CMR-BKD-GEN-05",
        "carrier_eori":               "XI123456789001",
        "arrival_date_time":          f"{TOMORROW} 11:00:00",
        "arrival_port":               "GBBET",
        "place_of_loading":           "GBFXT",
        "place_of_unloading":         "GBBET",
        "seal_number":                "SL-BKD-GEN-05",
        "route":                      "2",
        "_label": "H05",
        "_desc":  "11:00 arrival — industrial engine parts",
    },
]

# ─────────────────────────────────────────────────────────────────────────────
#  STATIC DATA  —  10 CONSIGNMENT PROFILES  (2 per header)
#  Real data sourced from FV1_Consignments.csv (PLE production records)
# ─────────────────────────────────────────────────────────────────────────────

CONSIGNMENT_PROFILES = [
    # ── Pair for H01 ────────────────────────────────────────────────────────
    {
        "op_type":                   "create",
        "goods_domestic_status":     "NIDOM",
        "consignor_eori":            "XI201138720009",
        "consignor_name":            "M J Allen Automotive",
        "consignee_eori":            "XI311074510000",
        "consignee_name":            "Automotive Supplies NI",
        "importer_eori":             "XI201138720009",
        "importer_name":             "M J Allen Automotive",
        "buyer_same_as_importer":    "yes",
        "seller_same_as_exporter":   "yes",
        "goods_description":         "Automotive parts and components, steel and rubber, vehicle maintenance",
        "trader_reference":          "SI00715694",
        "transport_document_number": "SI00715694",
        "controlled_goods":          "no",
        "destination_country":       "XI",
        "total_packages":            15,
        "total_gross_weight_kg":     42.5,
        "align_ukims":               "no",
        "_suffix": "A", "_label": "C01-A",
        "_source": "FV1 PLE production record ENS000000002411750 / DEC000000015519755",
    },
    {
        "op_type":                   "create",
        "goods_domestic_status":     "NIDOM",
        "consignor_eori":            "XI201138720009",
        "consignor_name":            "M J Allen Automotive",
        "consignee_eori":            "XI286398696000",
        "consignee_name":            "Fyfes Vehicle & Engineering Supplies",
        "importer_eori":             "XI286398696000",
        "importer_name":             "Fyfes Vehicle & Engineering Supplies",
        "buyer_same_as_importer":    "yes",
        "seller_same_as_exporter":   "yes",
        "goods_description":         "Vehicle engine components and spare parts, steel, for commercial vehicles",
        "trader_reference":          "SI00715614",
        "transport_document_number": "SI00715614",
        "controlled_goods":          "no",
        "destination_country":       "XI",
        "total_packages":            22,
        "total_gross_weight_kg":     68.0,
        "align_ukims":               "no",
        "_suffix": "B", "_label": "C01-B",
        "_source": "FV1 PLE production record ENS000000002411750 / DEC000000015519830",
    },
    # ── Pair for H02 ────────────────────────────────────────────────────────
    {
        "op_type":                   "create",
        "goods_domestic_status":     "NIDOM",
        "consignor_eori":            "XI100516042000",
        "consignor_name":            "Finning UK Ltd",
        "consignee_eori":            "XI100516042000",
        "consignee_name":            "Finning (NI) Ltd",
        "importer_eori":             "XI100516042000",
        "importer_name":             "Finning (NI) Ltd",
        "buyer_same_as_importer":    "yes",
        "seller_same_as_exporter":   "yes",
        "goods_description":         "Caterpillar heavy plant parts and accessories, steel and rubber, construction machinery",
        "trader_reference":          "13346556",
        "transport_document_number": "13346556",
        "controlled_goods":          "no",
        "destination_country":       "XI",
        "total_packages":            30,
        "total_gross_weight_kg":     285.0,
        "align_ukims":               "no",
        "_suffix": "A", "_label": "C02-A",
        "_source": "FV1 PLE production record ENS000000002407134 / DEC000000015488979",
    },
    {
        "op_type":                   "create",
        "goods_domestic_status":     "NIDOM",
        "consignor_eori":            "XI100516042000",
        "consignor_name":            "Finning UK Ltd",
        "consignee_eori":            "XI100516042000",
        "consignee_name":            "Finning (NI) Ltd",
        "importer_eori":             "XI100516042000",
        "importer_name":             "Finning (NI) Ltd",
        "buyer_same_as_importer":    "yes",
        "seller_same_as_exporter":   "yes",
        "goods_description":         "Caterpillar engine parts and filters, steel and paper, for industrial plant",
        "trader_reference":          "13346556_2",
        "transport_document_number": "13346556_2",
        "controlled_goods":          "no",
        "destination_country":       "XI",
        "total_packages":            18,
        "total_gross_weight_kg":     124.0,
        "align_ukims":               "no",
        "_suffix": "B", "_label": "C02-B",
        "_source": "FV1 PLE production record ENS000000002407134 / DEC000000015488949",
    },
    # ── Pair for H03 ────────────────────────────────────────────────────────
    {
        "op_type":                   "create",
        "goods_domestic_status":     "NIDOM",
        "consignor_eori":            "XI201138720009",
        "consignor_name":            "M J Allen Automotive",
        "consignee_eori":            "XI311074510000",
        "consignee_name":            "Automotive Supplies NI",
        "importer_eori":             "XI311074510000",
        "importer_name":             "Automotive Supplies NI",
        "buyer_same_as_importer":    "yes",
        "seller_same_as_exporter":   "yes",
        "goods_description":         "Rubber hoses and flexible tubing for automotive and industrial use",
        "trader_reference":          "SI00715620",
        "transport_document_number": "SI00715620",
        "controlled_goods":          "no",
        "destination_country":       "XI",
        "total_packages":            10,
        "total_gross_weight_kg":     19.8,
        "align_ukims":               "no",
        "_suffix": "A", "_label": "C03-A",
        "_source": "FV1 PLE — rubber/hose product profile",
    },
    {
        "op_type":                   "create",
        "goods_domestic_status":     "NIDOM",
        "consignor_eori":            "XI201138720009",
        "consignor_name":            "M J Allen Automotive",
        "consignee_eori":            "XI286398696000",
        "consignee_name":            "Fyfes Vehicle & Engineering Supplies",
        "importer_eori":             "XI286398696000",
        "importer_name":             "Fyfes Vehicle & Engineering Supplies",
        "buyer_same_as_importer":    "yes",
        "seller_same_as_exporter":   "yes",
        "goods_description":         "Steel pipe fittings, elbows and connectors, threaded, for hydraulic systems",
        "trader_reference":          "SI00715621",
        "transport_document_number": "SI00715621",
        "controlled_goods":          "no",
        "destination_country":       "XI",
        "total_packages":            12,
        "total_gross_weight_kg":     8.5,
        "align_ukims":               "no",
        "_suffix": "B", "_label": "C03-B",
        "_source": "FV1 PLE — steel fittings product profile",
    },
    # ── Pair for H04 ────────────────────────────────────────────────────────
    {
        "op_type":                   "create",
        "goods_domestic_status":     "NIDOM",
        "consignor_eori":            "XI100516042000",
        "consignor_name":            "Finning UK Ltd",
        "consignee_eori":            "XI100516042000",
        "consignee_name":            "Finning (NI) Ltd",
        "importer_eori":             "XI100516042000",
        "importer_name":             "Finning (NI) Ltd",
        "buyer_same_as_importer":    "yes",
        "seller_same_as_exporter":   "yes",
        "goods_description":         "Valve assemblies and flow control components, brass and steel, industrial use",
        "trader_reference":          "13346557",
        "transport_document_number": "13346557",
        "controlled_goods":          "no",
        "destination_country":       "XI",
        "total_packages":            8,
        "total_gross_weight_kg":     12.4,
        "align_ukims":               "no",
        "_suffix": "A", "_label": "C04-A",
        "_source": "FV1 PLE — valve product profile",
    },
    {
        "op_type":                   "create",
        "goods_domestic_status":     "NIDOM",
        "consignor_eori":            "XI100516042000",
        "consignor_name":            "Finning UK Ltd",
        "consignee_eori":            "XI100516042000",
        "consignee_name":            "Finning (NI) Ltd",
        "importer_eori":             "XI100516042000",
        "importer_name":             "Finning (NI) Ltd",
        "buyer_same_as_importer":    "yes",
        "seller_same_as_exporter":   "yes",
        "goods_description":         "Radiator assemblies and cooling system components, aluminium and steel, heavy plant",
        "trader_reference":          "13346557_2",
        "transport_document_number": "13346557_2",
        "controlled_goods":          "no",
        "destination_country":       "XI",
        "total_packages":            5,
        "total_gross_weight_kg":     315.0,
        "align_ukims":               "no",
        "_suffix": "B", "_label": "C04-B",
        "_source": "FV1 PLE — radiator product profile",
    },
    # ── Pair for H05 ────────────────────────────────────────────────────────
    {
        "op_type":                   "create",
        "goods_domestic_status":     "NIDOM",
        "consignor_eori":            "XI201138720009",
        "consignor_name":            "M J Allen Automotive",
        "consignee_eori":            "XI311074510000",
        "consignee_name":            "Automotive Supplies NI",
        "importer_eori":             "XI311074510000",
        "importer_name":             "Automotive Supplies NI",
        "buyer_same_as_importer":    "yes",
        "seller_same_as_exporter":   "yes",
        "goods_description":         "Copper tube fittings and compression joints, for hydraulic and plumbing systems",
        "trader_reference":          "SI00715695",
        "transport_document_number": "SI00715695",
        "controlled_goods":          "no",
        "destination_country":       "XI",
        "total_packages":            20,
        "total_gross_weight_kg":     6.2,
        "align_ukims":               "no",
        "_suffix": "A", "_label": "C05-A",
        "_source": "FV1 PLE — copper fittings product profile",
    },
    {
        "op_type":                   "create",
        "goods_domestic_status":     "NIDOM",
        "consignor_eori":            "XI201138720009",
        "consignor_name":            "M J Allen Automotive",
        "consignee_eori":            "XI286398696000",
        "consignee_name":            "Fyfes Vehicle & Engineering Supplies",
        "importer_eori":             "XI286398696000",
        "importer_name":             "Fyfes Vehicle & Engineering Supplies",
        "buyer_same_as_importer":    "yes",
        "seller_same_as_exporter":   "yes",
        "goods_description":         "Printed technical manuals and maintenance documentation for industrial machinery",
        "trader_reference":          "SI00715696",
        "transport_document_number": "SI00715696",
        "controlled_goods":          "no",
        "destination_country":       "XI",
        "total_packages":            4,
        "total_gross_weight_kg":     3.1,
        "align_ukims":               "no",
        "_suffix": "B", "_label": "C05-B",
        "_source": "FV1 PLE — documentation product profile",
    },
]

# ─────────────────────────────────────────────────────────────────────────────
#  PRODUCT CATALOGUE  —  10 items from FV1 PLE data, TSS-compliant
#  All non-controlled, procedure 4000/000, net mass = 90% gross
#  Descriptions expanded for ICS2 quality rules
# ─────────────────────────────────────────────────────────────────────────────

PRODUCT_CATALOGUE = [
    {
        "catalogue_id":              "P001",
        "op_type":                   "create",
        "goods_description":         "Steel hexagonal nuts, threaded, Grade 8, for mechanical fastening",
        "commodity_code":            "7318169200",
        "procedure_code":            "4000",
        "additional_procedure_code": "000",
        "type_of_packages":          "BX",
        "number_of_packages":        2,
        "package_marks":             "8KS000661A",
        "gross_mass_kg":             0.25,
        "net_mass_kg":               0.23,
        "country_of_origin":         "TW",
        "item_invoice_amount":       "4.50",
        "controlled_goods":          "no",
        "_cn8_desc": "Threaded hex nuts, steel",
        "_source":   "FV1 PLE / GoodsId edccab4d — NUT-DE",
    },
    {
        "catalogue_id":              "P002",
        "op_type":                   "create",
        "goods_description":         "Reinforced rubber hoses, black, for hydraulic and coolant systems",
        "commodity_code":            "3917320000",
        "procedure_code":            "4000",
        "additional_procedure_code": "000",
        "type_of_packages":          "BX",
        "number_of_packages":        1,
        "package_marks":             "8KS000661A",
        "gross_mass_kg":             5.0,
        "net_mass_kg":               4.5,
        "country_of_origin":         "US",
        "item_invoice_amount":       "38.00",
        "controlled_goods":          "no",
        "_cn8_desc": "Flexible tubes/pipes of plastics/rubber",
        "_source":   "FV1 PLE / GoodsId 7dccab4d — HOSE BK",
    },
    {
        "catalogue_id":              "P003",
        "op_type":                   "create",
        "goods_description":         "Steel hexagonal head bolts, stainless, M10 × 50mm, for structural fixing",
        "commodity_code":            "8205598000",
        "procedure_code":            "4000",
        "additional_procedure_code": "000",
        "type_of_packages":          "BX",
        "number_of_packages":        1,
        "package_marks":             "8KS000662A",
        "gross_mass_kg":             0.4,
        "net_mass_kg":               0.36,
        "country_of_origin":         "CN",
        "item_invoice_amount":       "6.20",
        "controlled_goods":          "no",
        "_cn8_desc": "Hand tools of a kind used in the home",
        "_source":   "FV1 PLE / GoodsId 7dccab4d — BOLT-HEX",
    },
    {
        "catalogue_id":              "P004",
        "op_type":                   "create",
        "goods_description":         "Copper tube compression fittings, straight couplings, for hydraulic systems",
        "commodity_code":            "7412200000",
        "procedure_code":            "4000",
        "additional_procedure_code": "000",
        "type_of_packages":          "BX",
        "number_of_packages":        1,
        "package_marks":             "8KS000662A",
        "gross_mass_kg":             0.06,
        "net_mass_kg":               0.054,
        "country_of_origin":         "IN",
        "item_invoice_amount":       "2.80",
        "controlled_goods":          "no",
        "_cn8_desc": "Copper tube/pipe fittings",
        "_source":   "FV1 PLE / GoodsId 74122000 — FITTING",
    },
    {
        "catalogue_id":              "P005",
        "op_type":                   "create",
        "goods_description":         "Reinforced rubber hose, bulk wound, for coolant and air transfer systems",
        "commodity_code":            "4009310000",
        "procedure_code":            "4000",
        "additional_procedure_code": "000",
        "type_of_packages":          "BX",
        "number_of_packages":        1,
        "package_marks":             "8KS000661C",
        "gross_mass_kg":             0.9,
        "net_mass_kg":               0.81,
        "country_of_origin":         "CN",
        "item_invoice_amount":       "12.00",
        "controlled_goods":          "no",
        "_cn8_desc": "Tubes, pipes and hoses of vulcanised rubber",
        "_source":   "FV1 PLE / GoodsId 40093100 — CM HOSE BULK",
    },
    {
        "catalogue_id":              "P006",
        "op_type":                   "create",
        "goods_description":         "Steel pipe elbows, 90 degree, threaded BSP, for hydraulic pipework",
        "commodity_code":            "7307929000",
        "procedure_code":            "4000",
        "additional_procedure_code": "000",
        "type_of_packages":          "BX",
        "number_of_packages":        1,
        "package_marks":             "8KS000662A",
        "gross_mass_kg":             0.1,
        "net_mass_kg":               0.09,
        "country_of_origin":         "CN",
        "item_invoice_amount":       "3.50",
        "controlled_goods":          "no",
        "_cn8_desc": "Other tube/pipe fittings of iron or steel",
        "_source":   "FV1 PLE / GoodsId 73079290 — ELBOW",
    },
    {
        "catalogue_id":              "P007",
        "op_type":                   "create",
        "goods_description":         "Brass ball valves, threaded, 1/2 inch bore, for fluid flow control",
        "commodity_code":            "8481809900",
        "procedure_code":            "4000",
        "additional_procedure_code": "000",
        "type_of_packages":          "BX",
        "number_of_packages":        1,
        "package_marks":             "8KS000662A",
        "gross_mass_kg":             0.1,
        "net_mass_kg":               0.09,
        "country_of_origin":         "US",
        "item_invoice_amount":       "18.50",
        "controlled_goods":          "no",
        "_cn8_desc": "Taps, cocks, valves for pipes/tanks",
        "_source":   "FV1 PLE / GoodsId 84818099 — COCK",
    },
    {
        "catalogue_id":              "P008",
        "op_type":                   "create",
        "goods_description":         "C3.6 engine radiator cooling kit assembly, aluminium core, for Caterpillar plant",
        "commodity_code":            "8409990000",
        "procedure_code":            "4000",
        "additional_procedure_code": "000",
        "type_of_packages":          "BX",
        "number_of_packages":        1,
        "package_marks":             "8KS000642D",
        "gross_mass_kg":             101.0,
        "net_mass_kg":               90.9,
        "country_of_origin":         "GB",
        "item_invoice_amount":       "1850.00",
        "controlled_goods":          "no",
        "_cn8_desc": "Parts for spark-ignition/compression-ignition engines",
        "_source":   "FV1 PLE / GoodsId 84099900 — C3.6 RADIATOR KIT",
    },
    {
        "catalogue_id":              "P009",
        "op_type":                   "create",
        "goods_description":         "Steel threaded pipe connectors, male/female, BSP, for hydraulic circuits",
        "commodity_code":            "7307991000",
        "procedure_code":            "4000",
        "additional_procedure_code": "000",
        "type_of_packages":          "BX",
        "number_of_packages":        4,
        "package_marks":             "8KS000662A",
        "gross_mass_kg":             0.32,
        "net_mass_kg":               0.29,
        "country_of_origin":         "CN",
        "item_invoice_amount":       "5.60",
        "controlled_goods":          "no",
        "_cn8_desc": "Other tube/pipe fittings of iron or steel",
        "_source":   "FV1 PLE / GoodsId 73079910 — CONNECTOR",
    },
    {
        "catalogue_id":              "P010",
        "op_type":                   "create",
        "goods_description":         "Silicone rubber hump hoses, moulded, for turbocharger intercooler connections",
        "commodity_code":            "3917400000",
        "procedure_code":            "4000",
        "additional_procedure_code": "000",
        "type_of_packages":          "BX",
        "number_of_packages":        1,
        "package_marks":             "8KS000662A",
        "gross_mass_kg":             0.6,
        "net_mass_kg":               0.54,
        "country_of_origin":         "US",
        "item_invoice_amount":       "22.00",
        "controlled_goods":          "no",
        "_cn8_desc": "Fittings for tubes/pipes of plastics",
        "_source":   "FV1 PLE / GoodsId 39174000 — HOSE HUMP",
    },
]

# ─────────────────────────────────────────────────────────────────────────────
#  API HELPERS
# ─────────────────────────────────────────────────────────────────────────────

SESSION_LOG: list[dict] = []

def _now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")

def log(msg: str, level: str = "INFO"):
    ts = _now()
    line = f"[{ts}] [{level:5}] {msg}"
    print(line)
    SESSION_LOG.append({"ts": ts, "level": level, "msg": msg})

def api_call(method: str, endpoint: str, payload: dict | None = None) -> dict:
    url     = f"{BASE_URL}/{endpoint}"
    # TSS spec §9.1: "username:password must be encoded with Base64 and prefixed with 'Basic '"
    # Matches exactly what the demo console does: 'Basic ' + btoa(u + ':' + p)
    import base64
    _tok    = base64.b64encode(f"{USERNAME}:{PASSWORD}".encode("utf-8")).decode("ascii")
    hdrs    = {
        "Content-Type":  "application/json",
        "Accept":        "application/json",
        "Authorization": f"Basic {_tok}",
    }
    attempt = 1
    log(f"→ {method} /{endpoint}", "API")
    t0 = time.time()
    try:
        if method == "GET":
            qs = payload or {}
            r  = requests.get(url, params=qs, headers=hdrs, timeout=30)
        else:
            r  = requests.post(url, json=payload, headers=hdrs, timeout=30)
        ms   = int((time.time() - t0) * 1000)
        try:
            body = r.json()
        except Exception:
            body = {"_raw": r.text[:400]}
        log(f"← HTTP {r.status_code} ({ms}ms)", "API")
        return {
            "ok":      r.ok,
            "status":  r.status_code,
            "ms":      ms,
            "data":    body,
            "ts":      _now(),
            "attempt": attempt,
        }
    except requests.exceptions.ConnectionError as e:
        log(f"CORS/network error: {e}", "ERR")
        return {"ok": False, "status": 0, "ms": 0, "data": {}, "ts": _now(),
                "attempt": attempt, "error": str(e)}

def extract_ref(resp: dict) -> str | None:
    result = resp.get("data", {}).get("result", {})
    if isinstance(result, list):
        return result[0].get("reference") if result else None
    return result.get("reference")

def poll_authorised(dec_ref: str) -> dict:
    deadline = time.time() + AUTH_POLL_TIMEOUT
    log(f"Polling {dec_ref} for AUTHORISED…", "POLL")
    while time.time() < deadline:
        r = api_call("GET", "consignments", {"reference": dec_ref,
                                              "fields": "status,mrn,error_message"})
        if not r["ok"]:
            time.sleep(AUTH_POLL_INTERVAL)
            continue
        result = r["data"].get("result", {})
        if isinstance(result, list):
            result = result[0] if result else {}
        status = result.get("status", "unknown")
        mrn    = result.get("mrn", "")
        err    = result.get("error_message", "")
        log(f"  {dec_ref} → {status}", "POLL")
        if "authoris" in status.lower():
            return {"status": status, "mrn": mrn, "error": ""}
        if status.lower() in ("rejected", "failed"):
            return {"status": status, "mrn": "", "error": err}
        time.sleep(AUTH_POLL_INTERVAL)
    return {"status": "TIMEOUT", "mrn": "", "error": ""}

# ─────────────────────────────────────────────────────────────────────────────
#  SESSION STATE
# ─────────────────────────────────────────────────────────────────────────────

class Session:
    def __init__(self):
        self.started_at  = _now()
        self.headers: list[dict]  = []
        self.consignments: list[dict] = []
        self.goods: list[dict]    = []

    def to_dict(self) -> dict:
        return {
            "started_at":   self.started_at,
            "finished_at":  _now(),
            "log":          SESSION_LOG,
            "headers":      self.headers,
            "consignments": self.consignments,
            "goods":        self.goods,
        }

S = Session()

# ─────────────────────────────────────────────────────────────────────────────
#  EXCEL BUILDER
# ─────────────────────────────────────────────────────────────────────────────

def build_workbook() -> Workbook:
    wb = Workbook()
    wb.remove(wb.active)

    _build_summary(wb)
    _build_headers_sheet(wb)
    _build_consignments_sheet(wb)
    _build_goods_sheet(wb)
    _build_linkage_sheet(wb)
    _build_catalogue_sheet(wb)
    _build_log_sheet(wb)

    return wb


def _hdr_row(ws, cols: list[tuple], row: int = 1):
    """Write a styled header row. cols = [(letter, text, width), …]"""
    for col_letter, text, width in cols:
        c = ws[f"{col_letter}{row}"]
        c.value     = text
        c.font      = Font(bold=True, color=WHITE, size=9, name="Calibri")
        c.fill      = mk_fill(NAVY)
        c.alignment = mk_center()
        c.border    = mk_border()
        ws.column_dimensions[col_letter].width = width


def _section_hdr(ws, cell: str, text: str, span_cols: int = 1):
    c = ws[cell]
    c.value     = text
    c.font      = Font(bold=True, color=AMBER, size=9, name="Calibri")
    c.fill      = mk_fill("152232")
    c.alignment = mk_left()


def safe_val(v):
    """Coerce anything to an openpyxl-safe scalar. Dicts/lists -> string."""
    if v is None:
        return ""
    if isinstance(v, (str, int, float, bool)):
        return v
    if isinstance(v, dict):
        parts = [f"{k}: {v2}" for k, v2 in v.items() if v2 is not None]
        return " | ".join(parts) if parts else str(v)
    if isinstance(v, list):
        return ", ".join(str(x) for x in v)
    return str(v)


def _cell(ws, ref: str, val, mono=False, fill=None, bold=False, center=False):
    c = ws[ref]
    c.value     = safe_val(val)
    c.font      = mk_mono(bold=bold) if mono else mk_font(bold=bold)
    c.alignment = mk_center() if center else mk_left()
    c.border    = mk_border()
    if fill:
        c.fill  = mk_fill(fill)
    return c


def _pill(ws, ref: str, val, ok_vals=("authorised","created","success")):
    """Colour a status cell green/red/amber based on value."""
    txt = str(safe_val(val) or "").lower()
    if any(v in txt for v in ok_vals):
        fill = GREEN_L; color = GREEN
    elif "reject" in txt or "fail" in txt or "error" in txt or "401" in txt or "400" in txt:
        fill = RED_L;   color = "991B1B"
    elif "timeout" in txt or "poll" in txt or "pending" in txt:
        fill = AMBER_L; color = "92400E"
    else:
        fill = GREY;    color = TX_MID
    c = ws[ref]
    c.value     = safe_val(val)
    c.font      = Font(bold=True, color=color, size=8, name="Calibri")
    c.fill      = mk_fill(fill)
    c.alignment = mk_center()
    c.border    = mk_border()


# ── SUMMARY ─────────────────────────────────────────────────────────────────
def _build_summary(wb: Workbook):
    ws = wb.create_sheet("Summary")
    ws.sheet_view.showGridLines = False
    ws.column_dimensions["A"].width = 28
    ws.column_dimensions["B"].width = 48
    ws.row_dimensions[1].height = 36

    # Title band
    ws.merge_cells("A1:B1")
    c = ws["A1"]
    c.value     = "Synovia Flow  ·  TSS Test Data Generator"
    c.font      = Font(bold=True, color=WHITE, size=14, name="Calibri")
    c.fill      = mk_fill(NAVY)
    c.alignment = Alignment(horizontal="center", vertical="center")

    rows = [
        ("Generated",      S.started_at),
        ("Environment",    "tsstestenv"),
        ("Username",       USERNAME),
        ("Headers",        len(S.headers)),
        ("Consignments",   len(S.consignments)),
        ("Goods items",    len(S.goods)),
        ("Products used",  10),
        ("Output",         str(OUT_DIR)),
        ("",""),
        ("Sheets",""),
        ("Headers",        "One row per ENS header — full payload + TSS response"),
        ("Consignments",   "One row per consignment — full payload + TSS response"),
        ("Goods",          "One row per goods item — full payload + TSS response"),
        ("Linkage",        "ENS → DEC → Goods ID chain — cross-reference table"),
        ("Product Catalogue","10 goods items used as source — all fields documented"),
        ("Run Log",        "Full API call log with timestamps and HTTP status"),
    ]
    for i, (k, v) in enumerate(rows, start=2):
        ws[f"A{i}"] = k
        ws[f"B{i}"] = v
        ws[f"A{i}"].font = mk_font(bold=True)
        ws[f"B{i}"].font = mk_mono()
        if k == "Sheets":
            ws[f"A{i}"].fill = mk_fill(NAVY)
            ws[f"A{i}"].font = Font(bold=True, color=AMBER, size=9)
            ws[f"B{i}"].fill = mk_fill(NAVY)

    ws.freeze_panes = "A2"


# ── HEADERS SHEET ────────────────────────────────────────────────────────────
HEADER_COLS = [
    # (letter, header text, width)
    ("A",  "Label",                       8),
    ("B",  "op_type",                    10),
    ("C",  "movement_type",              13),
    ("D",  "identity_no_of_transport",   22),
    ("E",  "nationality_of_transport",   18),
    ("F",  "conveyance_ref",             22),
    ("G",  "carrier_eori",               20),
    ("H",  "arrival_date_time",          22),
    ("I",  "arrival_port",               13),
    ("J",  "place_of_loading",           17),
    ("K",  "place_of_unloading",         17),
    ("L",  "seal_number",                16),
    ("M",  "route",                       7),
    # TSS response
    ("N",  "TSS ENS Reference",          24),
    ("O",  "TSS Status",                 16),
    ("P",  "HTTP Status",                11),
    ("Q",  "Response ms",                12),
    ("R",  "Called at (UTC)",            22),
    ("S",  "Error detail",               40),
    ("T",  "Description",                36),
]

HEADER_PAYLOAD_KEYS = [
    "op_type","movement_type","identity_no_of_transport","nationality_of_transport",
    "conveyance_ref","carrier_eori","arrival_date_time","arrival_port",
    "place_of_loading","place_of_unloading","seal_number","route",
]

def _build_headers_sheet(wb: Workbook):
    ws = wb.create_sheet("Headers")
    ws.sheet_view.showGridLines = False
    _hdr_row(ws, HEADER_COLS)
    ws.freeze_panes = "A2"

    for i, h in enumerate(S.headers, start=2):
        pl  = h["payload"]
        rsp = h.get("response", {})
        data = rsp.get("data", {})
        result = data.get("result", {})
        if isinstance(result, list):
            result = result[0] if result else {}
        # When TSS returns 4xx, data IS the error dict (no "result" key)
        err_str = safe_val(
            data.get("error") or data.get("message") or
            result.get("error_detail") or result.get("process_message") or ""
        )
        if err_str == safe_val(result.get("process_message","")):
            err_str = ""   # don't duplicate SUCCESS into error column

        vals = [
            h.get("label",""),
            pl.get("op_type",""),
            pl.get("movement_type",""),
            pl.get("identity_no_of_transport",""),
            pl.get("nationality_of_transport",""),
            pl.get("conveyance_ref",""),
            pl.get("carrier_eori",""),
            pl.get("arrival_date_time",""),
            pl.get("arrival_port",""),
            pl.get("place_of_loading",""),
            pl.get("place_of_unloading",""),
            pl.get("seal_number",""),
            pl.get("route",""),
            h.get("ens_ref",""),
            safe_val(result.get("process_message","") or result.get("status","")),
            rsp.get("status",""),
            rsp.get("ms",""),
            rsp.get("ts",""),
            err_str,
            h.get("desc",""),
        ]
        row_fill = GREEN_L if h.get("ens_ref") else RED_L
        for j, (col_letter, _, _) in enumerate(HEADER_COLS):
            ref = f"{col_letter}{i}"
            if col_letter in ("N",):           # ENS ref — mono
                c = ws[ref]; c.value = safe_val(vals[j])
                c.font = mk_mono(bold=True, color="1E3A5F")
                c.fill = mk_fill(BLUE_L if h.get("ens_ref") else RED_L)
                c.alignment = mk_left(); c.border = mk_border()
            elif col_letter == "O":
                _pill(ws, ref, vals[j])
            elif col_letter == "P":
                _pill(ws, ref, vals[j], ok_vals=("200","201"))
            else:
                fill = row_fill if col_letter in ("A",) else None
                _cell(ws, ref, vals[j],
                      mono=(col_letter in ("D","F","G","H","N","P","Q","R")),
                      fill=fill)


# ── CONSIGNMENTS SHEET ───────────────────────────────────────────────────────
CONS_COLS = [
    ("A",  "Label",                       9),
    ("B",  "ENS Ref (parent)",           24),
    ("C",  "op_type",                    10),
    ("D",  "goods_domestic_status",      20),
    ("E",  "consignor_eori",             20),
    ("F",  "consignor_name",             26),
    ("G",  "consignee_eori",             20),
    ("H",  "consignee_name",             26),
    ("I",  "importer_eori",              20),
    ("J",  "importer_name",              26),
    ("K",  "buyer_same_as_importer",     20),
    ("L",  "seller_same_as_exporter",    20),
    ("M",  "goods_description",          38),
    ("N",  "trader_reference",           18),
    ("O",  "transport_document_number",  22),
    ("P",  "controlled_goods",           16),
    ("Q",  "destination_country",        16),
    ("R",  "total_packages",             14),
    ("S",  "total_gross_weight_kg",      20),
    ("T",  "align_ukims",                12),
    # TSS response
    ("U",  "TSS DEC Reference",          24),
    ("V",  "TSS Status",                 16),
    ("W",  "ENS Auth Status",            18),
    ("X",  "MRN",                        24),
    ("Y",  "HTTP Status",                11),
    ("Z",  "Response ms",                12),
    ("AA", "Called at (UTC)",            22),
    ("AB", "Error detail",               42),
    ("AC", "Data source",                38),
]

def _build_consignments_sheet(wb: Workbook):
    ws = wb.create_sheet("Consignments")
    ws.sheet_view.showGridLines = False
    _hdr_row(ws, CONS_COLS)
    ws.freeze_panes = "A2"

    for i, c in enumerate(S.consignments, start=2):
        pl  = c["payload"]
        rsp = c.get("response", {})
        data = rsp.get("data", {})
        result = data.get("result", {})
        if isinstance(result, list):
            result = result[0] if result else {}
        auth = c.get("auth_result", {})

        vals = {
            "A":  c.get("label",""),
            "B":  c.get("ens_ref",""),
            "C":  pl.get("op_type",""),
            "D":  pl.get("goods_domestic_status",""),
            "E":  pl.get("consignor_eori",""),
            "F":  pl.get("consignor_name",""),
            "G":  pl.get("consignee_eori",""),
            "H":  pl.get("consignee_name",""),
            "I":  pl.get("importer_eori",""),
            "J":  pl.get("importer_name",""),
            "K":  pl.get("buyer_same_as_importer",""),
            "L":  pl.get("seller_same_as_exporter",""),
            "M":  pl.get("goods_description",""),
            "N":  pl.get("trader_reference",""),
            "O":  pl.get("transport_document_number",""),
            "P":  pl.get("controlled_goods",""),
            "Q":  pl.get("destination_country",""),
            "R":  pl.get("total_packages",""),
            "S":  pl.get("total_gross_weight_kg",""),
            "T":  pl.get("align_ukims",""),
            "U":  c.get("dec_ref",""),
            "V":  result.get("process_message","") or result.get("status",""),
            "W":  auth.get("status",""),
            "X":  auth.get("mrn",""),
            "Y":  rsp.get("status",""),
            "Z":  rsp.get("ms",""),
            "AA": rsp.get("ts",""),
            "AB": safe_val(data.get("error") or data.get("message") or auth.get("error","")),
            "AC": c.get("source",""),
        }

        mono_cols = {"B","E","G","I","N","O","U","X","Y","Z","AA"}
        for col_letter, _, _ in CONS_COLS:
            ref = f"{col_letter}{i}"
            v   = vals.get(col_letter, "")
            if col_letter == "U":
                cell = ws[ref]; cell.value = safe_val(v)
                cell.font      = mk_mono(bold=True, color="065F46")
                cell.fill      = mk_fill(GREEN_L if v else RED_L)
                cell.alignment = mk_left(); cell.border = mk_border()
            elif col_letter == "V":
                _pill(ws, ref, v)
            elif col_letter == "W":
                _pill(ws, ref, v, ok_vals=("authoris",))
            elif col_letter == "Y":
                _pill(ws, ref, v, ok_vals=("200","201"))
            else:
                _cell(ws, ref, v, mono=(col_letter in mono_cols))


# ── GOODS SHEET ──────────────────────────────────────────────────────────────
GOODS_COLS = [
    ("A",  "Goods label",                10),
    ("B",  "DEC Ref (parent ENS)",       24),
    ("C",  "Header",                      7),
    ("D",  "Cons.",                       7),
    ("E",  "Product ID",                  9),
    ("F",  "op_type",                    10),
    ("G",  "goods_description",          42),
    ("H",  "commodity_code",             16),
    ("I",  "procedure_code",             14),
    ("J",  "additional_procedure_code",  22),
    ("K",  "type_of_packages",           16),
    ("L",  "number_of_packages",         18),
    ("M",  "package_marks",              18),
    ("N",  "gross_mass_kg",              14),
    ("O",  "net_mass_kg",                14),
    ("P",  "country_of_origin",          16),
    ("Q",  "item_invoice_amount",        18),
    ("R",  "controlled_goods",           16),
    # TSS response
    ("S",  "TSS ENS Goods ID (hex)",     26),
    ("T",  "TSS Status",                 16),
    ("U",  "HTTP Status",                11),
    ("V",  "Response ms",                12),
    ("W",  "Called at (UTC)",            22),
    ("X",  "Error detail",               40),
    ("Y",  "Product data source",        40),
]

def _build_goods_sheet(wb: Workbook):
    ws = wb.create_sheet("Goods")
    ws.sheet_view.showGridLines = False
    _hdr_row(ws, GOODS_COLS)
    ws.freeze_panes = "A2"

    # Alternating row tints per header group
    tints = [None, "F8FAFC"]

    for i, g in enumerate(S.goods, start=2):
        pl  = g["payload"]
        rsp = g.get("response", {})
        data = rsp.get("data", {})
        result = data.get("result", {})
        if isinstance(result, list):
            result = result[0] if result else {}

        h_idx = g.get("header_idx", 0)
        fill  = tints[h_idx % 2]

        mono_cols = {"B","H","S","U","V","W"}

        vals = {
            "A":  g.get("label",""),
            "B":  g.get("dec_ref",""),
            "C":  g.get("header_label",""),
            "D":  g.get("cons_label",""),
            "E":  g.get("cat_id",""),
            "F":  pl.get("op_type",""),
            "G":  pl.get("goods_description",""),
            "H":  pl.get("commodity_code",""),
            "I":  pl.get("procedure_code",""),
            "J":  pl.get("additional_procedure_code",""),
            "K":  pl.get("type_of_packages",""),
            "L":  pl.get("number_of_packages",""),
            "M":  pl.get("package_marks",""),
            "N":  pl.get("gross_mass_kg",""),
            "O":  pl.get("net_mass_kg",""),
            "P":  pl.get("country_of_origin",""),
            "Q":  pl.get("item_invoice_amount",""),
            "R":  pl.get("controlled_goods",""),
            "S":  g.get("goods_id",""),
            "T":  result.get("process_message","") or result.get("status",""),
            "U":  rsp.get("status",""),
            "V":  rsp.get("ms",""),
            "W":  rsp.get("ts",""),
            "X":  safe_val(data.get("error") or data.get("message")),
            "Y":  g.get("source",""),
        }

        for col_letter, _, _ in GOODS_COLS:
            ref = f"{col_letter}{i}"
            v   = vals.get(col_letter,"")
            if col_letter == "S":
                cell = ws[ref]; cell.value = safe_val(v)
                cell.font      = mk_mono(bold=True, color="5B21B6")
                cell.fill      = mk_fill("F5F3FF" if v else RED_L)
                cell.alignment = mk_left(); cell.border = mk_border()
            elif col_letter == "T":
                _pill(ws, ref, v)
            elif col_letter == "U":
                _pill(ws, ref, v, ok_vals=("200","201"))
            else:
                _cell(ws, ref, v,
                      mono=(col_letter in mono_cols),
                      fill=fill)


# ── LINKAGE SHEET ────────────────────────────────────────────────────────────
def _build_linkage_sheet(wb: Workbook):
    ws = wb.create_sheet("Linkage")
    ws.sheet_view.showGridLines = False
    ws.column_dimensions["A"].width = 10
    ws.column_dimensions["B"].width = 26
    ws.column_dimensions["C"].width = 10
    ws.column_dimensions["D"].width = 26
    ws.column_dimensions["E"].width = 18
    ws.column_dimensions["F"].width = 12
    ws.column_dimensions["G"].width = 30
    ws.column_dimensions["H"].width = 22
    ws.column_dimensions["I"].width = 14
    ws.column_dimensions["J"].width = 26

    # Title
    ws.merge_cells("A1:J1")
    c = ws["A1"]
    c.value     = "Declaration Linkage — ENS Header → Consignment → Goods Items"
    c.font      = Font(bold=True, color=WHITE, size=11, name="Calibri")
    c.fill      = mk_fill(NAVY)
    c.alignment = mk_center()

    hdrs_r2 = [
        ("A2","Header",""),("B2","ENS Reference",""),
        ("C2","Consignment",""),("D2","DEC Reference",""),
        ("E2","Arrival (UTC)",""),("F2","Auth Status",""),
        ("G2","Goods Description",""),("H2","Commodity Code",""),
        ("I2","Goods Item Num",""),("J2","TSS Goods ID (hex)",""),
    ]
    for ref, txt, _ in hdrs_r2:
        c2 = ws[ref]; c2.value = txt
        c2.font = Font(bold=True, color=WHITE, size=9)
        c2.fill = mk_fill(NAVY)
        c2.alignment = mk_center()
        c2.border = mk_border()

    ws.freeze_panes = "A3"
    row = 3

    for h in S.headers:
        for c in S.consignments:
            if c.get("ens_ref") != h.get("ens_ref"):
                continue
            goods_for_cons = [g for g in S.goods if g.get("dec_ref") == c.get("dec_ref")]
            for gi, g in enumerate(goods_for_cons):
                auth = c.get("auth_result",{})
                vals = [
                    h.get("label",""),
                    h.get("ens_ref",""),
                    c.get("label",""),
                    c.get("dec_ref",""),
                    h["payload"].get("arrival_date_time",""),
                    auth.get("status",""),
                    g["payload"].get("goods_description","")[:50],
                    g["payload"].get("commodity_code",""),
                    gi + 1,
                    g.get("goods_id",""),
                ]
                cols = list("ABCDEFGHIJ")
                for ci2, col in enumerate(cols):
                    ref = f"{col}{row}"
                    v   = vals[ci2]
                    if col in ("B","D","J"):
                        cell = ws[ref]; cell.value = safe_val(v)
                        cell.font = mk_mono(bold=(col=="J"), color="1E3A5F")
                        cell.alignment = mk_left(); cell.border = mk_border()
                    elif col == "F":
                        _pill(ws, ref, v, ok_vals=("authoris",))
                    else:
                        _cell(ws, ref, v)
                row += 1


# ── PRODUCT CATALOGUE SHEET ──────────────────────────────────────────────────
CAT_COLS = [
    ("A",  "Product ID",                   9),
    ("B",  "goods_description",           44),
    ("C",  "commodity_code",              16),
    ("D",  "CN8 legal description",       32),
    ("E",  "procedure_code",              14),
    ("F",  "additional_procedure_code",   22),
    ("G",  "type_of_packages",            16),
    ("H",  "number_of_packages",          18),
    ("I",  "package_marks",               18),
    ("J",  "gross_mass_kg",               14),
    ("K",  "net_mass_kg",                 14),
    ("L",  "country_of_origin",           16),
    ("M",  "item_invoice_amount",         18),
    ("N",  "controlled_goods",            16),
    ("O",  "op_type",                     10),
    ("P",  "Data source (FV1)",           44),
]

def _build_catalogue_sheet(wb: Workbook):
    ws = wb.create_sheet("Product Catalogue")
    ws.sheet_view.showGridLines = False
    _hdr_row(ws, CAT_COLS)
    ws.freeze_panes = "A2"

    for i, p in enumerate(PRODUCT_CATALOGUE, start=2):
        vals = {
            "A": p.get("catalogue_id",""),
            "B": p.get("goods_description",""),
            "C": p.get("commodity_code",""),
            "D": p.get("_cn8_desc",""),
            "E": p.get("procedure_code",""),
            "F": p.get("additional_procedure_code",""),
            "G": p.get("type_of_packages",""),
            "H": p.get("number_of_packages",""),
            "I": p.get("package_marks",""),
            "J": p.get("gross_mass_kg",""),
            "K": p.get("net_mass_kg",""),
            "L": p.get("country_of_origin",""),
            "M": p.get("item_invoice_amount",""),
            "N": p.get("controlled_goods",""),
            "O": p.get("op_type",""),
            "P": p.get("_source",""),
        }
        fill = AMBER_L if i % 2 == 0 else None
        mono = {"A","C","E","F","I","J","K","L"}
        for col_letter, _, _ in CAT_COLS:
            _cell(ws, f"{col_letter}{i}", vals.get(col_letter,""),
                  mono=(col_letter in mono), fill=fill)


# ── LOG SHEET ────────────────────────────────────────────────────────────────
def _build_log_sheet(wb: Workbook):
    ws = wb.create_sheet("Run Log")
    ws.sheet_view.showGridLines = False
    ws.column_dimensions["A"].width = 24
    ws.column_dimensions["B"].width = 8
    ws.column_dimensions["C"].width = 80

    ws.merge_cells("A1:C1")
    c = ws["A1"]
    c.value = "API Run Log"; c.font = Font(bold=True, color=WHITE, size=11)
    c.fill = mk_fill(NAVY); c.alignment = mk_center()

    for col, txt, w in [("A","Timestamp",24),("B","Level",8),("C","Message",80)]:
        ws[f"{col}2"].value = txt
        ws[f"{col}2"].font  = Font(bold=True, color=WHITE, size=9)
        ws[f"{col}2"].fill  = mk_fill(NAVY)
        ws[f"{col}2"].alignment = mk_center()

    ws.freeze_panes = "A3"
    for i, entry in enumerate(SESSION_LOG, start=3):
        lvl   = entry.get("level","")
        fll   = {"ERR": RED_L, "POLL": AMBER_L, "API": BLUE_L}.get(lvl, None)
        for col, key in [("A","ts"),("B","level"),("C","msg")]:
            c2 = ws[f"{col}{i}"]
            c2.value = entry.get(key,"")
            c2.font  = mk_mono(color={"ERR":"991B1B","POLL":"92400E"}.get(lvl, TX_DARK))
            c2.alignment = mk_left()
            c2.border = mk_border()
            if fll:
                c2.fill = mk_fill(fll)


# ─────────────────────────────────────────────────────────────────────────────
#  MAIN FLOW
# ─────────────────────────────────────────────────────────────────────────────

def save_all():
    """Write Excel + all JSON outputs. Called after every major step."""
    OUT_DIR.mkdir(parents=True, exist_ok=True)

    # JSON
    json_path = OUT_DIR / "headers.json"
    json_path.write_text(json.dumps(S.headers, indent=2, default=str))

    json_path = OUT_DIR / "consignments.json"
    json_path.write_text(json.dumps(S.consignments, indent=2, default=str))

    json_path = OUT_DIR / "goods.json"
    json_path.write_text(json.dumps(S.goods, indent=2, default=str))

    json_path = OUT_DIR / "session.json"
    json_path.write_text(json.dumps(S.to_dict(), indent=2, default=str))

    # Excel
    wb = build_workbook()
    xlsx_path = OUT_DIR / "TSS_Test_Data.xlsx"
    wb.save(xlsx_path)
    log(f"Saved: {xlsx_path}", "IO")


def main():
    log("══════════════════════════════════════════════════════", "INFO")
    log("  TSS Test Data Generator  ·  Synovia Flow  ·  BKD", "INFO")
    log("══════════════════════════════════════════════════════", "INFO")
    log(f"Output dir : {OUT_DIR}", "INFO")
    log(f"Tomorrow   : {TOMORROW}", "INFO")
    log(f"Username   : {USERNAME}", "INFO")

    # Auth diagnostic — print the exact header value so it can be verified
    import base64
    _tok = base64.b64encode(f"{USERNAME}:{PASSWORD}".encode("utf-8")).decode("ascii")
    log(f"Auth token : Basic {_tok[:12]}…  (full: {len(_tok)} chars)", "INFO")
    log(f"Verify:      curl -H \"Authorization: Basic {_tok}\" "
        f"\"https://api.tsstestenv.co.uk/api/x_fhmrc_tss_api/v1/tss_api/permission_grant"
        f"?importer_eori=GB379692092000\"", "INFO")

    # ── PHASE 0: Permission grant check ──────────────────────────────────────
    log("── Phase 0: Permission grant ─────────────────────────", "INFO")
    perm = api_call("GET", "permission_grant",
                    {"importer_eori": CONSIGNMENT_PROFILES[0]["importer_eori"]})
    if perm["ok"]:
        result = perm["data"].get("result", {})
        registered = result.get("eori_registered", "?")
        log(f"Permission grant: eori_registered={registered}", "INFO")
        if not registered:
            log("WARNING: EORI not registered — SFDs will not generate", "WARN")
    else:
        log("Permission grant call failed — continuing anyway", "WARN")

    # ── PHASE 1: Create ENS Headers ──────────────────────────────────────────
    log("── Phase 1: Create 5 ENS Headers ────────────────────", "INFO")

    for hd in HEADER_DEFS:
        label   = hd["_label"]
        desc    = hd["_desc"]
        payload = {k: v for k, v in hd.items() if not k.startswith("_")}

        log(f"Creating header {label} — {hd['identity_no_of_transport']}", "INFO")
        rsp = api_call("POST", "declaration_headers", payload)
        ens_ref = extract_ref(rsp)

        record = {
            "label":    label,
            "desc":     desc,
            "ens_ref":  ens_ref,
            "payload":  payload,
            "response": rsp,
        }
        S.headers.append(record)

        if ens_ref:
            log(f"  ✓ {label} → {ens_ref}", "INFO")
        else:
            err = rsp.get("data",{}).get("error","") or rsp.get("error","")
            log(f"  ✗ {label} FAILED: {err}", "ERR")

        save_all()
        time.sleep(0.5)

    # ── PHASE 2: Create Consignments ─────────────────────────────────────────
    log("── Phase 2: Create 10 Consignments ──────────────────", "INFO")

    for ci, prof in enumerate(CONSIGNMENT_PROFILES):
        h_idx  = ci // 2          # which header (0–4)
        hdr    = S.headers[h_idx]
        ens_ref = hdr.get("ens_ref")
        label   = prof["_label"]
        source  = prof["_source"]

        if not ens_ref:
            log(f"  Skipping {label} — parent header has no ENS ref", "WARN")
            S.consignments.append({
                "label": label, "ens_ref": None, "dec_ref": None,
                "payload": {k:v for k,v in prof.items() if not k.startswith("_")},
                "response": {}, "auth_result": {}, "source": source,
                "header_label": hdr["label"],
            })
            continue

        payload = {k: v for k, v in prof.items() if not k.startswith("_")}
        payload["declaration_header_number"] = ens_ref

        log(f"Creating consignment {label} under {ens_ref}", "INFO")
        rsp = api_call("POST", "consignments", payload)
        dec_ref = extract_ref(rsp)

        record = {
            "label":        label,
            "ens_ref":      ens_ref,
            "dec_ref":      dec_ref,
            "payload":      payload,
            "response":     rsp,
            "auth_result":  {},
            "source":       source,
            "header_label": hdr["label"],
            "header_idx":   h_idx,
        }

        if dec_ref:
            log(f"  ✓ {label} → {dec_ref}", "INFO")
        else:
            log(f"  ✗ {label} FAILED", "ERR")

        S.consignments.append(record)
        save_all()
        time.sleep(0.5)

    # ── PHASE 3: Add Goods Items (3 per consignment) ──────────────────────────
    log("── Phase 3: Add Goods Items ──────────────────────────", "INFO")
    # Product rotation:
    #   Consignment A (even idx) → products P001, P002, P003
    #   Consignment B (odd  idx) → products P004, P005, P006
    #   Next pair A             → products P007, P008, P009
    #   Next pair B             → products P010, P001, P002  (wraps)
    # For simplicity: consignment index ci → products [ci*3 % 10, ci*3+1 % 10, ci*3+2 % 10]

    for ci, cons in enumerate(S.consignments):
        dec_ref      = cons.get("dec_ref")
        cons_label   = cons.get("label","")
        header_label = cons.get("header_label","")
        h_idx        = cons.get("header_idx", 0)

        if not dec_ref:
            log(f"  Skipping goods for {cons_label} — no DEC ref", "WARN")
            continue

        # Pick 3 products from the 10-item catalogue (rotated)
        p_indices = [(ci * 3 + k) % len(PRODUCT_CATALOGUE) for k in range(3)]
        products  = [PRODUCT_CATALOGUE[p] for p in p_indices]

        log(f"Adding 3 goods to {cons_label} ({dec_ref})", "INFO")
        for gi, prod in enumerate(products):
            cat_id  = prod["catalogue_id"]
            payload = {k: v for k, v in prod.items() if not k.startswith("_")}
            payload["consignment_number"] = dec_ref
            # Personalise package marks per consignment
            payload["package_marks"] = f"{prod['package_marks']}-{cons_label}"

            log(f"  Adding {cat_id} ({prod['commodity_code']}) to {cons_label}", "INFO")
            rsp      = api_call("POST", "goods", payload)
            result   = rsp.get("data", {}).get("result", {})
            goods_id = result.get("goods_id") if isinstance(result, dict) else None

            g_record = {
                "label":        f"{cons_label}-G{gi+1}",
                "dec_ref":      dec_ref,
                "ens_ref":      cons.get("ens_ref",""),
                "header_label": header_label,
                "cons_label":   cons_label,
                "header_idx":   h_idx,
                "cat_id":       cat_id,
                "goods_id":     goods_id,
                "payload":      payload,
                "response":     rsp,
                "source":       prod.get("_source",""),
            }
            S.goods.append(g_record)

            if goods_id:
                log(f"    ✓ {cat_id} → goods_id: {goods_id}", "INFO")
            else:
                log(f"    ✗ {cat_id} FAILED: {rsp.get('data',{}).get('error','')}", "ERR")

            save_all()
            time.sleep(0.3)

    # ── PHASE 4: Submit consignments + poll ───────────────────────────────────
    log("── Phase 4: Submit & Poll Consignments ───────────────", "INFO")

    for cons in S.consignments:
        dec_ref    = cons.get("dec_ref")
        cons_label = cons.get("label","")
        if not dec_ref:
            continue

        # Submit
        log(f"Submitting {cons_label} ({dec_ref})", "INFO")
        sub_rsp = api_call("POST", "consignments",
                           {"op_type": "submit", "consignment_number": dec_ref})
        cons["submit_response"] = sub_rsp

        if not sub_rsp["ok"]:
            log(f"  ✗ Submit failed for {cons_label}", "ERR")
            cons["auth_result"] = {"status": "SUBMIT_FAILED", "mrn": "", "error": ""}
            save_all()
            continue

        log(f"  ✓ Submitted — polling…", "INFO")
        auth = poll_authorised(dec_ref)
        cons["auth_result"] = auth
        save_all()

        if "authoris" in auth.get("status","").lower():
            log(f"  ✓ AUTHORISED — MRN: {auth.get('mrn','')}", "INFO")
        else:
            log(f"  ✗ NOT authorised: {auth.get('status','')}", "ERR")

        time.sleep(1)

    # ── FINAL SAVE ────────────────────────────────────────────────────────────
    log("── Final save ────────────────────────────────────────", "INFO")
    save_all()
    log("══════════════════════════════════════════════════════", "INFO")
    log(f"Complete. Open: {OUT_DIR / 'TSS_Test_Data.xlsx'}", "INFO")
    log(f"  Headers     : {len(S.headers)}", "INFO")
    log(f"  Consignments: {len(S.consignments)}", "INFO")
    log(f"  Goods       : {len(S.goods)}", "INFO")
    auth_ok = sum(1 for c in S.consignments
                  if "authoris" in c.get("auth_result",{}).get("status","").lower())
    log(f"  Authorised  : {auth_ok}/{len(S.consignments)}", "INFO")
    log("══════════════════════════════════════════════════════", "INFO")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        log("Interrupted — saving partial results", "WARN")
        save_all()
        sys.exit(1)
    except Exception as e:
        log(f"FATAL: {e}", "ERR")
        log(traceback.format_exc(), "ERR")
        save_all()
        raise
