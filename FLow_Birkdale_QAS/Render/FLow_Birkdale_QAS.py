# ==============================================================================
#  Synovia Digital Ltd
#  Product  : Synovia Flow (Fusion Release 4)
#  Module   : BKD_Data_Model_Report.py
#  Purpose  : Analyse init schema tables in Fusion_Flow_Birkdale and produce
#             a branded, multi-tab Excel data model report.
#
#  Tabs produced:
#    1  Overview          — Table inventory, row counts, link map
#    2  ENS_Headers       — Column profiling (nulls, distinct, samples)
#    3  Consignment_Hdr   — Column profiling
#    4  Consignment_Dtl   — Column profiling
#    5  Goods_Lookup      — Column profiling
#    6  Goods_Detail      — Column profiling
#    7  Consignors        — Distinct consignor EORIs + names, shipment counts
#    8  Consignees        — Distinct consignee EORIs + names, shipment counts
#    9  Importers         — Distinct importer EORIs, shipment counts
#   10  Exporters         — Distinct exporter EORIs, shipment counts
#   11  Buyers_Sellers    — Buyer/seller EORI analysis
#   12  Goods_Commodity   — Commodity code frequency, mass, packages
#   13  Movement_Timeline — Movements by month/year
#   14  Relationships     — FK join health (matched vs orphan counts)
#   15  Data_Quality      — Null % heatmap across all tables
#
#  Output: d:\BKD_Data_Model\BKD_Data_Model_Report.xlsx
# ==============================================================================

import os
import sys
import configparser
from datetime import datetime
from pathlib import Path

import pyodbc
from openpyxl import Workbook
from openpyxl.styles import (
    Font, PatternFill, Alignment, Border, Side, GradientFill
)
from openpyxl.styles.numbers import FORMAT_PERCENTAGE_00
from openpyxl.utils import get_column_letter
from openpyxl.chart import BarChart, Reference
from openpyxl.chart.series import DataPoint

# ── SETTINGS ───────────────────────────────────────────────────────────────────
CONFIG_PATH = r"D:\Applications\FLow_V2\Birkdale\Birkdale\Configuration\config.ini"
OUTPUT_DIR  = r"D:\BKD_Data_Model"
OUTPUT_FILE = "BKD_Data_Model_Report.xlsx"

# ── BRAND COLOURS (Synovia navy / amber) ───────────────────────────────────────
NAVY      = "0D1B3E"
NAVY_MID  = "1A3A6B"
NAVY_LITE = "2E5FA3"
AMBER     = "F5A623"
AMBER_LT  = "FDE9C0"
WHITE     = "FFFFFF"
GREY_HD   = "E8ECF3"
GREY_ROW  = "F5F7FB"
GREEN_OK  = "D4EDDA"
RED_WARN  = "F8D7DA"
YELLOW_W  = "FFF3CD"
TEAL      = "17A2B8"
TEAL_LT   = "D1ECF1"

def _strip(s):
    return s.strip().strip('"').strip("'").strip()

def get_conn():
    cfg = configparser.ConfigParser()
    cfg.read(CONFIG_PATH)
    s = cfg["database_server"]
    cs = (
        f"DRIVER={{{_strip(s['driver'])}}};"
        f"SERVER={_strip(s['server'])};"
        f"DATABASE={_strip(s['database'])};"
        f"UID={_strip(s['user'])};"
        f"PWD={_strip(s['password'])};"
        f"Encrypt={_strip(s.get('encrypt','yes'))};"
        f"TrustServerCertificate={_strip(s.get('trust_server_certificate','no'))};"
    )
    return pyodbc.connect(cs, timeout=30)

def qry(conn, sql, params=None):
    cur = conn.cursor()
    cur.execute(sql, params or [])
    cols = [d[0] for d in cur.description]
    rows = cur.fetchall()
    return cols, [list(r) for r in rows]

# ── STYLE HELPERS ──────────────────────────────────────────────────────────────

def fill(hex_colour):
    return PatternFill("solid", fgColor=hex_colour)

def font(bold=False, colour=WHITE, size=10, italic=False, name="Montserrat"):
    return Font(bold=bold, color=colour, size=size, italic=italic, name=name)

def border_thin():
    s = Side(style="thin", color="CCCCCC")
    return Border(left=s, right=s, top=s, bottom=s)

def border_bottom(colour="CCCCCC"):
    return Border(bottom=Side(style="thin", color=colour))

def align(h="left", v="center", wrap=False):
    return Alignment(horizontal=h, vertical=v, wrap_text=wrap)

def hdr_cell(ws, row, col, value,
             bg=NAVY, fg=WHITE, bold=True, size=10,
             h="center", wrap=False, italic=False):
    c = ws.cell(row=row, column=col, value=value)
    c.fill     = fill(bg)
    c.font     = font(bold=bold, colour=fg, size=size, italic=italic)
    c.alignment = align(h=h, v="center", wrap=wrap)
    c.border   = border_thin()
    return c

def data_cell(ws, row, col, value,
              bg=None, fg="1A1A2E", bold=False,
              h="left", wrap=False, num_fmt=None):
    c = ws.cell(row=row, column=col, value=value)
    if bg:
        c.fill = fill(bg)
    c.font      = Font(bold=bold, color=fg, size=10, name="Consolas")
    c.alignment = align(h=h, v="center", wrap=wrap)
    c.border    = border_thin()
    if num_fmt:
        c.number_format = num_fmt
    return c

def section_title(ws, row, col, value, span=1, bg=NAVY_MID):
    c = ws.cell(row=row, column=col, value=value)
    c.fill      = fill(bg)
    c.font      = font(bold=True, colour=WHITE, size=11)
    c.alignment = align(h="left", v="center")
    if span > 1:
        ws.merge_cells(
            start_row=row, start_column=col,
            end_row=row,   end_column=col+span-1
        )
    return c

def percent_colour(pct):
    """Background colour for null % — green=0, yellow=mid, red=high."""
    if pct == 0:      return GREEN_OK
    if pct < 10:      return "E8F5E9"
    if pct < 30:      return YELLOW_W
    if pct < 60:      return "FFE0B2"
    return RED_WARN

def autofit(ws, min_w=10, max_w=50):
    for col in ws.columns:
        best = min_w
        for cell in col:
            try:
                v = str(cell.value) if cell.value is not None else ""
                best = max(best, min(len(v)+2, max_w))
            except Exception:
                pass
        ws.column_dimensions[get_column_letter(col[0].column)].width = best

def freeze(ws, row=2, col=1):
    ws.freeze_panes = ws.cell(row=row, column=col)

def sheet_tab_colour(ws, hex_c):
    ws.sheet_properties.tabColor = hex_c

# ── HEADER BANNER ──────────────────────────────────────────────────────────────

def add_banner(ws, title, subtitle, ncols=12):
    ws.row_dimensions[1].height = 40
    ws.row_dimensions[2].height = 22
    ws.merge_cells(start_row=1,start_column=1,end_row=1,end_column=ncols)
    c = ws.cell(row=1, column=1,
                value=f"  Synovia Flow  ·  BKD Data Model  ·  {title}")
    c.fill      = fill(NAVY)
    c.font      = Font(bold=True, color=WHITE, size=14, name="Montserrat")
    c.alignment = align(h="left", v="center")

    ws.merge_cells(start_row=2,start_column=1,end_row=2,end_column=ncols)
    c2 = ws.cell(row=2, column=1, value=f"  {subtitle}")
    c2.fill      = fill(NAVY_MID)
    c2.font      = Font(bold=False, color=AMBER, size=10, name="Montserrat",italic=True)
    c2.alignment = align(h="left", v="center")

# ── PROFILING QUERY ────────────────────────────────────────────────────────────

def profile_table(conn, schema, table):
    """Return list of dicts: col, dtype, total, nulls, null_pct, distinct, sample."""
    cols_sql = """
        SELECT COLUMN_NAME, DATA_TYPE
        FROM   INFORMATION_SCHEMA.COLUMNS
        WHERE  TABLE_SCHEMA=? AND TABLE_NAME=?
        ORDER  BY ORDINAL_POSITION
    """
    _, col_rows = qry(conn, cols_sql, [schema, table])

    _, cnt_rows = qry(conn, f"SELECT COUNT(*) FROM [{schema}].[{table}]")
    total = cnt_rows[0][0] if cnt_rows else 0

    results = []
    for col_name, dtype in col_rows:
        safe = col_name.replace("'","''")
        null_sql = (
            f"SELECT COUNT(*) FROM [{schema}].[{table}] "
            f"WHERE [{safe}] IS NULL"
        )
        dist_sql = (
            f"SELECT COUNT(DISTINCT [{safe}]) FROM [{schema}].[{table}] "
            f"WHERE [{safe}] IS NOT NULL"
        )
        samp_sql = (
            f"SELECT TOP 3 CAST([{safe}] AS NVARCHAR(80)) "
            f"FROM [{schema}].[{table}] "
            f"WHERE [{safe}] IS NOT NULL ORDER BY [{safe}]"
        )
        try:
            _, nr = qry(conn, null_sql); nulls = nr[0][0]
        except Exception: nulls = 0
        try:
            _, dr = qry(conn, dist_sql); distinct = dr[0][0]
        except Exception: distinct = 0
        try:
            _, sr = qry(conn, samp_sql)
            sample = " | ".join(str(r[0]) for r in sr[:3]) if sr else ""
        except Exception: sample = ""

        null_pct = round((nulls/total*100) if total else 0, 1)
        results.append({
            "col": col_name, "dtype": dtype, "total": total,
            "nulls": nulls, "null_pct": null_pct,
            "distinct": distinct, "sample": sample
        })
    return results, total

# ── WRITE PROFILE SHEET ────────────────────────────────────────────────────────

def write_profile_sheet(ws, profile, table_name, total_rows, tab_colour=NAVY_LITE):
    sheet_tab_colour(ws, tab_colour)
    add_banner(ws, f"Column Profile — {table_name}",
               f"{total_rows:,} rows  ·  {len(profile)} columns  ·  "
               f"Generated {datetime.utcnow().strftime('%Y-%m-%d %H:%M')} UTC",
               ncols=8)

    # Column headers
    hdrs = ["Column", "Data Type", "Total Rows", "Nulls",
            "Null %", "Distinct Values", "Populated %", "Sample Values (top 3)"]
    for ci, h in enumerate(hdrs, 1):
        hdr_cell(ws, 3, ci, h, bg=NAVY)

    for ri, row in enumerate(profile, 4):
        bg = GREY_ROW if ri % 2 == 0 else WHITE
        null_bg = percent_colour(row["null_pct"])
        pop_pct = round(100 - row["null_pct"], 1)

        data_cell(ws, ri, 1, row["col"],     bg=bg,        bold=True, fg=NAVY_MID)
        data_cell(ws, ri, 2, row["dtype"],   bg=bg,        fg="555555")
        data_cell(ws, ri, 3, row["total"],   bg=bg,        h="right")
        data_cell(ws, ri, 4, row["nulls"],   bg=null_bg,   h="right",
                  fg="CC0000" if row["nulls"] > 0 else "228B22")
        c = data_cell(ws, ri, 5, row["null_pct"] / 100, bg=null_bg, h="right",
                      num_fmt="0.0%")
        data_cell(ws, ri, 6, row["distinct"], bg=bg,       h="right")
        data_cell(ws, ri, 7, pop_pct / 100,  bg=bg,        h="right",
                  num_fmt="0.0%")
        data_cell(ws, ri, 8, row["sample"],  bg=bg,        wrap=True, fg="444444")

    ws.column_dimensions["A"].width = 38
    ws.column_dimensions["B"].width = 16
    ws.column_dimensions["C"].width = 12
    ws.column_dimensions["D"].width = 12
    ws.column_dimensions["E"].width = 10
    ws.column_dimensions["F"].width = 18
    ws.column_dimensions["G"].width = 14
    ws.column_dimensions["H"].width = 52
    ws.row_dimensions[3].height = 22
    freeze(ws, row=4, col=1)

# ── ENTITY SHEET ──────────────────────────────────────────────────────────────

def write_entity_sheet(ws, conn, sql, title, subtitle,
                       col_headers, col_widths,
                       tab_colour=NAVY, max_rows=2000):
    sheet_tab_colour(ws, tab_colour)
    ncols = len(col_headers)
    add_banner(ws, title, subtitle, ncols=ncols)
    for ci, h in enumerate(col_headers, 1):
        hdr_cell(ws, 3, ci, h, bg=NAVY)

    _, rows = qry(conn, sql)
    for ri, row in enumerate(rows[:max_rows], 4):
        bg = GREY_ROW if ri % 2 == 0 else WHITE
        for ci, val in enumerate(row, 1):
            h = "right" if isinstance(val, (int, float)) else "left"
            data_cell(ws, ri, ci, val, bg=bg, h=h)

    for ci, w in enumerate(col_widths, 1):
        ws.column_dimensions[get_column_letter(ci)].width = w
    ws.row_dimensions[3].height = 22
    freeze(ws, row=4, col=1)
    return len(rows)

# ══════════════════════════════════════════════════════════════════════════════
#  MAIN
# ══════════════════════════════════════════════════════════════════════════════

def main():
    print(f"Connecting to database...")
    conn = get_conn()
    print("Connected.")

    Path(OUTPUT_DIR).mkdir(parents=True, exist_ok=True)
    out_path = os.path.join(OUTPUT_DIR, OUTPUT_FILE)

    wb = Workbook()
    wb.remove(wb.active)   # remove default sheet

    # ── 1. OVERVIEW ───────────────────────────────────────────────────────────
    print("Building: Overview...")
    ws = wb.create_sheet("Overview")
    sheet_tab_colour(ws, NAVY)
    add_banner(ws, "Data Model Overview",
               f"Fusion_Flow_Birkdale  ·  Schema: init  ·  "
               f"Generated {datetime.utcnow().strftime('%Y-%m-%d %H:%M')} UTC",
               ncols=8)

    # Table inventory
    section_title(ws, 4, 1, "  Table Inventory", span=8)
    inv_hdrs = ["Table", "Schema", "Rows", "Columns",
                "PK Column", "Description", "Stage", "Status"]
    for ci, h in enumerate(inv_hdrs, 1):
        hdr_cell(ws, 5, ci, h)

    tables = [
        ("ENS_Queue",             "init", "ens_reference",           "ENS reference queue from Phase 1 CSV seed",            "Phase 1",  "init"),
        ("ENS_Headers",           "init", "ens_reference",           "Full ENS Declaration Header — 16 API fields",          "Phase 2",  "Complete"),
        ("Consignment_Header_TSS","init", "consignment_reference",   "Consignment index from TSS portal CSV export",         "Phase 1b", "Complete"),
        ("Consignment_Detail_TSS","init", "consignment_reference",   "Full consignment detail — 68 API fields",              "Phase 3",  "Complete"),
        ("Goods_Lookup_TSS",      "init", "goods_id",                "Goods ID index (lookup step) per consignment",         "Phase 4a", "Complete"),
        ("Goods_Detail_TSS",      "init", "goods_id",                "Full goods line detail — 38 fields + 7 nested arrays", "Phase 4b", "Complete"),
    ]

    row_counts = {}
    col_counts = {}
    for ri, (tbl, sch, pk, desc, stage, status) in enumerate(tables, 6):
        bg = GREY_ROW if ri % 2 == 0 else WHITE
        try:
            _, cr = qry(conn, f"SELECT COUNT(*) FROM [{sch}].[{tbl}]")
            rc = cr[0][0]
        except Exception: rc = 0
        try:
            _, ccr = qry(conn, f"""
                SELECT COUNT(*) FROM INFORMATION_SCHEMA.COLUMNS
                WHERE TABLE_SCHEMA='{sch}' AND TABLE_NAME='{tbl}'""")
            cc = ccr[0][0]
        except Exception: cc = 0
        row_counts[tbl] = rc
        col_counts[tbl] = cc

        status_bg = GREEN_OK if status in ("Complete","init") else YELLOW_W
        data_cell(ws, ri, 1, f"init.{tbl}", bg=bg, bold=True, fg=NAVY_MID)
        data_cell(ws, ri, 2, sch,   bg=bg)
        data_cell(ws, ri, 3, rc,    bg=bg, h="right")
        data_cell(ws, ri, 4, cc,    bg=bg, h="right")
        data_cell(ws, ri, 5, pk,    bg=bg, fg="555555")
        data_cell(ws, ri, 6, desc,  bg=bg, wrap=True)
        data_cell(ws, ri, 7, stage, bg=bg)
        data_cell(ws, ri, 8, status, bg=status_bg, h="center",
                  bold=True, fg=NAVY_MID)

    # Relationship map
    rn = len(tables) + 8
    section_title(ws, rn, 1, "  Entity Relationship — Link Map", span=8, bg=NAVY_MID)
    rn += 1
    links = [
        ("ENS_Queue",             "ens_reference",           "→", "ENS_Headers",             "ens_reference",           "1 : 1"),
        ("ENS_Headers",           "ens_reference",           "→", "Consignment_Header_TSS",  "ens_reference",           "1 : N"),
        ("Consignment_Header_TSS","consignment_reference",   "→", "Consignment_Detail_TSS",  "consignment_reference",   "1 : 1"),
        ("Consignment_Detail_TSS","consignment_reference",   "→", "Goods_Lookup_TSS",        "consignment_reference",   "1 : N"),
        ("Goods_Lookup_TSS",      "goods_id",                "→", "Goods_Detail_TSS",        "goods_id",                "1 : 1"),
    ]
    lnk_hdrs = ["Parent Table", "Parent Key", "", "Child Table", "Child Key", "Cardinality"]
    for ci, h in enumerate(lnk_hdrs, 1):
        hdr_cell(ws, rn, ci, h)
    rn += 1
    for ri2, (pt, pk2, arr, ct, ck, card) in enumerate(links, rn):
        bg = GREY_ROW if ri2 % 2 == 0 else WHITE
        data_cell(ws, ri2, 1, f"init.{pt}", bg=bg, bold=True, fg=NAVY_MID)
        data_cell(ws, ri2, 2, pk2,    bg=bg, fg="555555")
        data_cell(ws, ri2, 3, "→",    bg=AMBER_LT, h="center", bold=True, fg=NAVY)
        data_cell(ws, ri2, 4, f"init.{ct}", bg=bg, bold=True, fg=NAVY_MID)
        data_cell(ws, ri2, 5, ck,     bg=bg, fg="555555")
        data_cell(ws, ri2, 6, card,   bg=TEAL_LT, h="center", bold=True, fg=NAVY)

    ws.column_dimensions["A"].width = 32
    ws.column_dimensions["B"].width = 28
    ws.column_dimensions["C"].width = 5
    ws.column_dimensions["D"].width = 32
    ws.column_dimensions["E"].width = 28
    ws.column_dimensions["F"].width = 14
    ws.column_dimensions["G"].width = 20
    ws.column_dimensions["H"].width = 14
    freeze(ws, row=6, col=1)

    # ── 2-6. PROFILE SHEETS ───────────────────────────────────────────────────
    profile_defs = [
        ("ENS_Headers",           "ENS_Headers",           NAVY_LITE),
        ("Consignment_Hdr",       "Consignment_Header_TSS",NAVY_MID),
        ("Consignment_Dtl",       "Consignment_Detail_TSS",NAVY),
        ("Goods_Lookup",          "Goods_Lookup_TSS",      TEAL),
        ("Goods_Detail",          "Goods_Detail_TSS",      "1A7A4A"),
    ]
    for sheet_name, tbl_name, tc in profile_defs:
        print(f"Building: {sheet_name} profile...")
        ws2 = wb.create_sheet(sheet_name)
        prof, total = profile_table(conn, "init", tbl_name)
        write_profile_sheet(ws2, prof, tbl_name, total, tab_colour=tc)

    # ── 7. CONSIGNORS ─────────────────────────────────────────────────────────
    print("Building: Consignors...")
    ws = wb.create_sheet("Consignors")
    consignor_sql = """
        SELECT
            ISNULL(d.consignor_eori,'(no EORI)')              AS consignor_eori,
            ISNULL(d.consignor_name,'(no name)')              AS consignor_name,
            ISNULL(d.consignor_country,'')                    AS country,
            ISNULL(d.consignor_city,'')                       AS city,
            ISNULL(d.consignor_postcode,'')                   AS postcode,
            COUNT(DISTINCT d.consignment_reference)           AS shipments,
            COUNT(DISTINCT h.ens_reference)                   AS ens_movements,
            ISNULL(SUM(TRY_CAST(d.gross_mass_kg AS FLOAT)),0) AS total_kg
        FROM  init.Consignment_Detail_TSS d
        LEFT JOIN init.Consignment_Header_TSS h
               ON h.consignment_reference = d.consignment_reference
        GROUP BY d.consignor_eori, d.consignor_name,
                 d.consignor_country, d.consignor_city, d.consignor_postcode
        ORDER BY shipments DESC
    """
    n = write_entity_sheet(
        ws, conn, consignor_sql,
        "Consignors", "Distinct consignor entities across all consignments",
        ["Consignor EORI","Consignor Name","Country","City","Postcode",
         "Shipments","ENS Movements","Total KG"],
        [22, 38, 10, 20, 12, 12, 14, 14],
        tab_colour="C0392B"
    )
    section_title(ws, 3 + n + 2, 1, f"  {n} distinct consignor entities", span=8)

    # ── 8. CONSIGNEES ─────────────────────────────────────────────────────────
    print("Building: Consignees...")
    ws = wb.create_sheet("Consignees")
    consignee_sql = """
        SELECT
            ISNULL(consignee_eori,'(no EORI)')         AS consignee_eori,
            ISNULL(consignee_name,'(no name)')         AS consignee_name,
            ISNULL(consignee_country,'')               AS country,
            ISNULL(consignee_city,'')                  AS city,
            ISNULL(consignee_postcode,'')              AS postcode,
            COUNT(DISTINCT consignment_reference)      AS shipments,
            ISNULL(SUM(TRY_CAST(gross_mass_kg AS FLOAT)),0) AS total_kg
        FROM init.Consignment_Detail_TSS
        GROUP BY consignee_eori,consignee_name,
                 consignee_country,consignee_city,consignee_postcode
        ORDER BY shipments DESC
    """
    n = write_entity_sheet(
        ws, conn, consignee_sql,
        "Consignees", "Distinct consignee entities — delivery destinations in NI",
        ["Consignee EORI","Consignee Name","Country","City","Postcode",
         "Shipments","Total KG"],
        [22, 38, 10, 22, 12, 12, 14],
        tab_colour="8E44AD"
    )

    # ── 9. IMPORTERS ──────────────────────────────────────────────────────────
    print("Building: Importers...")
    ws = wb.create_sheet("Importers")
    importer_sql = """
        SELECT
            ISNULL(d.importer_eori,'(no EORI)')             AS importer_eori,
            ISNULL(d.importer_name,'(no name)')             AS importer_name,
            ISNULL(d.importer_country,'')                   AS country,
            ISNULL(d.importer_city,'')                      AS city,
            ISNULL(d.importer_parent_organisation_eori,'')  AS parent_org_eori,
            COUNT(DISTINCT d.consignment_reference)         AS consignments,
            COUNT(DISTINCT h.ens_reference)                 AS ens_movements
        FROM  init.Consignment_Detail_TSS d
        LEFT JOIN init.Consignment_Header_TSS h
               ON h.consignment_reference = d.consignment_reference
        GROUP BY d.importer_eori, d.importer_name,
                 d.importer_country, d.importer_city,
                 d.importer_parent_organisation_eori
        ORDER BY consignments DESC
    """
    write_entity_sheet(
        ws, conn, importer_sql,
        "Importers", "Distinct importer EORIs — legally responsible for customs",
        ["Importer EORI","Importer Name","Country","City","Parent Org EORI",
         "Consignments","ENS Movements"],
        [22, 38, 10, 22, 22, 14, 14],
        tab_colour="1E8BC3"
    )

    # ── 10. EXPORTERS ─────────────────────────────────────────────────────────
    print("Building: Exporters...")
    ws = wb.create_sheet("Exporters")
    exporter_sql = """
        SELECT
            ISNULL(exporter_eori,'(no EORI)')          AS exporter_eori,
            ISNULL(exporter_name,'(no name)')          AS exporter_name,
            ISNULL(exporter_country,'')                AS country,
            ISNULL(exporter_city,'')                   AS city,
            COUNT(DISTINCT consignment_reference)      AS consignments
        FROM init.Consignment_Detail_TSS
        GROUP BY exporter_eori,exporter_name,exporter_country,exporter_city
        ORDER BY consignments DESC
    """
    write_entity_sheet(
        ws, conn, exporter_sql,
        "Exporters", "Distinct exporter EORIs",
        ["Exporter EORI","Exporter Name","Country","City","Consignments"],
        [22, 38, 10, 22, 14],
        tab_colour="27AE60"
    )

    # ── 11. BUYERS & SELLERS ──────────────────────────────────────────────────
    print("Building: Buyers_Sellers...")
    ws = wb.create_sheet("Buyers_Sellers")
    bs_sql = """
        SELECT
            ISNULL(buyer_eori,'(no EORI)')             AS buyer_eori,
            ISNULL(buyer_name,'(no name)')             AS buyer_name,
            buyer_same_as_importer,
            ISNULL(seller_eori,'(no EORI)')            AS seller_eori,
            ISNULL(seller_name,'(no name)')            AS seller_name,
            seller_same_as_exporter,
            COUNT(*)                                   AS consignments
        FROM init.Consignment_Detail_TSS
        GROUP BY buyer_eori,buyer_name,buyer_same_as_importer,
                 seller_eori,seller_name,seller_same_as_exporter
        ORDER BY consignments DESC
    """
    write_entity_sheet(
        ws, conn, bs_sql,
        "Buyers & Sellers", "Buyer/seller EORI breakdown",
        ["Buyer EORI","Buyer Name","Buyer=Importer?",
         "Seller EORI","Seller Name","Seller=Exporter?","Consignments"],
        [22, 32, 16, 22, 32, 18, 14],
        tab_colour="E67E22"
    )

    # ── 12. GOODS COMMODITY ────────────────────────────────────────────────────
    print("Building: Goods_Commodity...")
    ws = wb.create_sheet("Goods_Commodity")
    goods_sql = """
        SELECT
            ISNULL(g.commodity_code,'(none)')          AS commodity_code,
            ISNULL(g.goods_description,'')             AS goods_description,
            ISNULL(g.controlled_goods,'')              AS controlled_goods,
            ISNULL(g.country_of_origin,'')             AS country_of_origin,
            ISNULL(g.additional_procedure_code,'')     AS apc,
            COUNT(*)                                   AS goods_lines,
            ISNULL(SUM(TRY_CAST(g.number_of_packages AS INT)),0)   AS total_packages,
            ISNULL(SUM(TRY_CAST(g.gross_mass_kg AS FLOAT)),0)      AS total_kg,
            ISNULL(AVG(TRY_CAST(g.gross_mass_kg AS FLOAT)),0)      AS avg_kg,
            ISNULL(SUM(TRY_CAST(g.item_invoice_amount AS FLOAT)),0) AS total_invoice_value
        FROM init.Goods_Detail_TSS g
        GROUP BY g.commodity_code,g.goods_description,
                 g.controlled_goods,g.country_of_origin,
                 g.additional_procedure_code
        ORDER BY goods_lines DESC
    """
    write_entity_sheet(
        ws, conn, goods_sql,
        "Goods — Commodity Analysis",
        "Commodity code frequency, mass and invoice value across all goods lines",
        ["Commodity Code","Goods Description","Controlled","Country of Origin",
         "APC","Goods Lines","Total Packages","Total KG","Avg KG","Total Invoice Value"],
        [16, 40, 12, 16, 8, 12, 16, 14, 12, 20],
        tab_colour="2ECC71"
    )

    # ── 13. MOVEMENT TIMELINE ─────────────────────────────────────────────────
    print("Building: Movement_Timeline...")
    ws = wb.create_sheet("Movement_Timeline")
    sheet_tab_colour(ws, AMBER)
    timeline_sql = """
        SELECT
            LEFT(arrival_date_time, 10)                AS arrival_date,
            LEFT(arrival_date_time, 7)                 AS yr_month,
            LEFT(arrival_date_time, 4)                 AS yr,
            COUNT(DISTINCT h.ens_reference)            AS ens_movements,
            COUNT(DISTINCT c.consignment_reference)    AS consignments,
            ISNULL(SUM(TRY_CAST(d.gross_mass_kg AS FLOAT)),0)  AS total_kg,
            ISNULL(SUM(TRY_CAST(d.goods_count AS INT)),0)      AS goods_lines
        FROM init.ENS_Headers h
        JOIN init.Consignment_Header_TSS c ON c.ens_reference = h.ens_reference
        JOIN init.Consignment_Detail_TSS d ON d.consignment_reference = c.consignment_reference
        WHERE h.arrival_date_time IS NOT NULL
        GROUP BY LEFT(arrival_date_time,10),
                 LEFT(arrival_date_time,7),
                 LEFT(arrival_date_time,4)
        ORDER BY arrival_date
    """
    add_banner(ws, "Movement Timeline",
               "Daily / monthly / annual movement volumes — from ENS arrival_date_time",
               ncols=7)
    hdrs = ["Arrival Date","Year-Month","Year","ENS Movements",
            "Consignments","Total KG","Goods Lines"]
    for ci, h in enumerate(hdrs, 1):
        hdr_cell(ws, 3, ci, h, bg=NAVY)
    _, tl_rows = qry(conn, timeline_sql)
    for ri, row in enumerate(tl_rows, 4):
        bg = GREY_ROW if ri % 2 == 0 else WHITE
        for ci, val in enumerate(row, 1):
            h = "right" if isinstance(val, (int, float)) else "left"
            data_cell(ws, ri, ci, val, bg=bg, h=h)
    ws.column_dimensions["A"].width = 16
    ws.column_dimensions["B"].width = 14
    ws.column_dimensions["C"].width = 8
    ws.column_dimensions["D"].width = 16
    ws.column_dimensions["E"].width = 14
    ws.column_dimensions["F"].width = 14
    ws.column_dimensions["G"].width = 14
    freeze(ws, row=4, col=1)

    # Monthly summary
    month_sql = """
        SELECT
            LEFT(h.arrival_date_time,7)                AS yr_month,
            COUNT(DISTINCT h.ens_reference)            AS ens_movements,
            COUNT(DISTINCT c.consignment_reference)    AS consignments,
            ISNULL(SUM(TRY_CAST(d.gross_mass_kg AS FLOAT)),0) AS total_kg
        FROM init.ENS_Headers h
        JOIN init.Consignment_Header_TSS c ON c.ens_reference = h.ens_reference
        JOIN init.Consignment_Detail_TSS d ON d.consignment_reference = c.consignment_reference
        WHERE h.arrival_date_time IS NOT NULL
        GROUP BY LEFT(h.arrival_date_time,7)
        ORDER BY yr_month
    """

    # ── 14. RELATIONSHIPS ─────────────────────────────────────────────────────
    print("Building: Relationships...")
    ws = wb.create_sheet("Relationships")
    sheet_tab_colour(ws, NAVY_MID)
    add_banner(ws, "Relationship Health",
               "FK join match rates across all table links", ncols=7)
    hdr_cell(ws, 3, 1, "Join",         bg=NAVY)
    hdr_cell(ws, 3, 2, "Parent Table", bg=NAVY)
    hdr_cell(ws, 3, 3, "Child Table",  bg=NAVY)
    hdr_cell(ws, 3, 4, "Parent Rows",  bg=NAVY)
    hdr_cell(ws, 3, 5, "Matched",      bg=NAVY)
    hdr_cell(ws, 3, 6, "Orphans",      bg=NAVY)
    hdr_cell(ws, 3, 7, "Match %",      bg=NAVY)

    rel_checks = [
        ("ENS→Consignment_Hdr",
         "SELECT COUNT(*) FROM init.ENS_Headers h JOIN init.Consignment_Header_TSS c ON c.ens_reference=h.ens_reference",
         "SELECT COUNT(*) FROM init.ENS_Headers"),
        ("Consignment_Hdr→Detail",
         "SELECT COUNT(*) FROM init.Consignment_Header_TSS h JOIN init.Consignment_Detail_TSS d ON d.consignment_reference=h.consignment_reference",
         "SELECT COUNT(*) FROM init.Consignment_Header_TSS"),
        ("Consignment_Dtl→Goods_Lookup",
         "SELECT COUNT(DISTINCT d.consignment_reference) FROM init.Consignment_Detail_TSS d JOIN init.Goods_Lookup_TSS g ON g.consignment_reference=d.consignment_reference",
         "SELECT COUNT(*) FROM init.Consignment_Detail_TSS"),
        ("Goods_Lookup→Goods_Detail",
         "SELECT COUNT(*) FROM init.Goods_Lookup_TSS l JOIN init.Goods_Detail_TSS d ON d.goods_id=l.goods_id",
         "SELECT COUNT(*) FROM init.Goods_Lookup_TSS"),
    ]

    for ri, (label, match_sql, parent_sql) in enumerate(rel_checks, 4):
        bg = GREY_ROW if ri % 2 == 0 else WHITE
        try:
            _, mr = qry(conn, match_sql);  matched = mr[0][0]
            _, pr = qry(conn, parent_sql); parent  = pr[0][0]
            orphans = parent - matched
            pct     = matched / parent if parent else 0
        except Exception:
            matched = parent = orphans = 0; pct = 0
        pct_bg = GREEN_OK if pct >= 0.99 else (YELLOW_W if pct >= 0.9 else RED_WARN)
        data_cell(ws, ri, 1, label,   bg=bg, bold=True, fg=NAVY_MID)
        data_cell(ws, ri, 2, label.split("→")[0], bg=bg)
        data_cell(ws, ri, 3, label.split("→")[1], bg=bg)
        data_cell(ws, ri, 4, parent,  bg=bg,    h="right")
        data_cell(ws, ri, 5, matched, bg=GREEN_OK, h="right", bold=True)
        data_cell(ws, ri, 6, orphans, bg=RED_WARN if orphans > 0 else GREEN_OK,
                  h="right", fg="CC0000" if orphans > 0 else "228B22")
        data_cell(ws, ri, 7, pct,     bg=pct_bg, h="right", num_fmt="0.0%", bold=True)

    for ci, w in enumerate([28,24,24,14,14,14,12], 1):
        ws.column_dimensions[get_column_letter(ci)].width = w
    freeze(ws, row=4, col=1)

    # ── 15. DATA QUALITY HEATMAP ──────────────────────────────────────────────
    print("Building: Data_Quality...")
    ws = wb.create_sheet("Data_Quality")
    sheet_tab_colour(ws, "E74C3C")
    add_banner(ws, "Data Quality Heatmap",
               "Null % per column per table — green=0% null, red=high null", ncols=10)
    section_title(ws, 3, 1, "  Table Summary — Null Rates", span=5, bg=NAVY_MID)

    dq_hdrs = ["Table","Total Rows","Total Cols","Cols with Nulls",
               "Fully Populated Cols","Avg Null %"]
    for ci, h in enumerate(dq_hdrs, 1):
        hdr_cell(ws, 4, ci, h)

    prof_tables = [
        ("ENS_Headers",           "init"),
        ("Consignment_Header_TSS","init"),
        ("Consignment_Detail_TSS","init"),
        ("Goods_Lookup_TSS",      "init"),
        ("Goods_Detail_TSS",      "init"),
    ]

    dq_row = 5
    for tbl, sch in prof_tables:
        prof, total = profile_table(conn, sch, tbl)
        cols_with_null  = sum(1 for p in prof if p["nulls"] > 0)
        cols_full       = sum(1 for p in prof if p["nulls"] == 0)
        avg_null        = sum(p["null_pct"] for p in prof) / len(prof) if prof else 0
        bg = GREY_ROW if dq_row % 2 == 0 else WHITE
        avg_bg = percent_colour(avg_null)
        data_cell(ws, dq_row, 1, f"init.{tbl}", bg=bg, bold=True, fg=NAVY_MID)
        data_cell(ws, dq_row, 2, total,           bg=bg, h="right")
        data_cell(ws, dq_row, 3, len(prof),       bg=bg, h="right")
        data_cell(ws, dq_row, 4, cols_with_null,  bg=RED_WARN if cols_with_null > 0 else GREEN_OK, h="right")
        data_cell(ws, dq_row, 5, cols_full,       bg=GREEN_OK, h="right")
        data_cell(ws, dq_row, 6, avg_null/100,    bg=avg_bg, h="right", num_fmt="0.0%")
        dq_row += 1

    # Per-column heatmap for Consignment_Detail_TSS (most interesting)
    dq_row += 2
    section_title(ws, dq_row, 1,
                  "  Null % Heatmap — init.Consignment_Detail_TSS",
                  span=5, bg=NAVY)
    dq_row += 1
    for ci, h in enumerate(["Column","Data Type","Nulls","Null %","Populated %"],1):
        hdr_cell(ws, dq_row, ci, h)
    dq_row += 1

    prof_cdt, _ = profile_table(conn, "init", "Consignment_Detail_TSS")
    for p in sorted(prof_cdt, key=lambda x: -x["null_pct"]):
        bg_row = percent_colour(p["null_pct"])
        data_cell(ws, dq_row, 1, p["col"],      bg=bg_row, bold=(p["null_pct"]==0))
        data_cell(ws, dq_row, 2, p["dtype"],    bg=bg_row)
        data_cell(ws, dq_row, 3, p["nulls"],    bg=bg_row, h="right")
        data_cell(ws, dq_row, 4, p["null_pct"]/100, bg=bg_row, h="right", num_fmt="0.0%")
        data_cell(ws, dq_row, 5, (100-p["null_pct"])/100, bg=bg_row, h="right", num_fmt="0.0%")
        dq_row += 1

    ws.column_dimensions["A"].width = 40
    ws.column_dimensions["B"].width = 18
    ws.column_dimensions["C"].width = 14
    ws.column_dimensions["D"].width = 12
    ws.column_dimensions["E"].width = 14
    freeze(ws, row=5, col=1)

    # ── SAVE ──────────────────────────────────────────────────────────────────
    print(f"Saving to {out_path}...")
    wb.save(out_path)
    print(f"\n✓ Report saved: {out_path}")
    print(f"  Sheets:  {len(wb.sheetnames)}")
    for s in wb.sheetnames:
        print(f"    • {s}")

if __name__ == "__main__":
    main()
