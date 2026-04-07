# ==============================================================================
#  Synovia Digital Ltd  ·  Synovia Flow (Fusion Release 4)
#  Module   : BKD_Full_Data_Export.py
#  Purpose  : Comprehensive Excel export of all init schema tables with:
#               • Up to 2,000 data rows per table (with Excel Table styling,
#                 AutoFilter, freeze panes, conditional formatting)
#               • Column profile tab per table (nulls, distinct, data bar CF)
#               • Join Health tab — FK match rates across all relationships
#               • Deep Analysis tab — consignee map, commodity, MRN, duty totals
#               • OPENJSON expansion tabs for nested JSON arrays
#               • Overview / ERD diagram tab
#
#  Output   : D:\BKD_Data_Model\BKD_Full_Data_Export.xlsx
#  Requires : openpyxl, pyodbc
# ==============================================================================
__version__ = "1.0.0"

import os
import sys
import json
import re
import configparser
from datetime import datetime, timezone
from pathlib import Path

import pyodbc
from openpyxl import Workbook
from openpyxl.styles import (
    Font, PatternFill, Alignment, Border, Side
)
from openpyxl.formatting.rule import (
    ColorScaleRule, DataBarRule, CellIsRule
)
from openpyxl.chart import BarChart, LineChart, Reference
from openpyxl.utils import get_column_letter
from openpyxl.worksheet.table import Table, TableStyleInfo

# ── CONFIG ─────────────────────────────────────────────────────────────────────
CONFIG_PATH  = r"D:\Applications\FLow_V2\Birkdale\Birkdale\Configuration\config.ini"
OUTPUT_DIR   = r"D:\BKD_Data_Model"
OUTPUT_FILE  = "BKD_Full_Data_Export.xlsx"
MAX_ROWS     = 2000

# ── BRAND COLOURS ──────────────────────────────────────────────────────────────
NAVY      = "0D1B3E"
NAVY_MID  = "1A3A6B"
NAVY_LITE = "2E5FA3"
AMBER     = "F5A623"
AMBER_LT  = "FDE9C0"
WHITE     = "FFFFFF"
GREY_HD   = "E8ECF3"
GREY_ALT  = "F5F7FB"
GREEN_OK  = "D4EDDA"
RED_WARN  = "F8D7DA"
YELLOW_W  = "FFF3CD"
TEAL      = "17A2B8"
TEAL_LT   = "D1ECF1"
PURPLE    = "6F42C1"
PURPLE_LT = "E2D9F3"

# ── TABLES TO EXPORT ───────────────────────────────────────────────────────────
TABLES = [
    ("init", "ENS_Queue",             "ENS Queue",          "1A3A6B"),
    ("init", "ENS_Headers",           "ENS Headers",        "2E5FA3"),
    ("init", "Consignment_Header_TSS","Consignment Hdr",    "17A2B8"),
    ("init", "Consignment_Detail_TSS","Consignment Dtl",    "0D1B3E"),
    ("init", "Goods_Lookup_TSS",      "Goods Lookup",       "28A745"),
    ("init", "Goods_Detail_TSS",      "Goods Detail",       "1E7E34"),
    ("init", "SFD_TSS",               "SFD",                "6F42C1"),
    ("init", "SDI_TSS",               "SDI",                "DC3545"),
]

# ── NESTED JSON COLUMNS TO EXPAND ─────────────────────────────────────────────
NESTED_EXPANSIONS = [
    ("SDI_TSS",               "duty_lines",
     ["duty_number","duty_total","type_code","tax_type",
      "payment_amount","state","response_id"],
     "sup_dec_number", "SDI Duty Lines"),
    ("SDI_TSS",               "duty_totals",
     ["number","duty","excise","vat","total","subsidy_total","state"],
     "sup_dec_number", "SDI Duty Totals"),
    ("SDI_TSS",               "holder_of_authorisation",
     ["auth_role_id","auth_role_type","auth_type_code","eori","name"],
     "sup_dec_number", "SDI Auth Holders"),
    ("Goods_Detail_TSS",      "document_references",
     ["document_code","document_reference","document_status",
      "date_of_validity","issuing_authority"],
     "goods_id", "Goods Doc Refs"),
    ("Goods_Detail_TSS",      "additional_information",
     ["additional_info_code","additional_info_description"],
     "goods_id", "Goods Add Info"),
    ("Consignment_Detail_TSS","holder_of_authorisation",
     ["auth_role_id","auth_type_code","auth_role_type"],
     "consignment_reference", "Cons Auth Holders"),
]

print(f"BKD Full Data Export  v{__version__}")
print(f"Started: {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')} UTC")

# ══════════════════════════════════════════════════════════════════════════════
#  STYLE HELPERS
# ══════════════════════════════════════════════════════════════════════════════

def fill(h): return PatternFill("solid", fgColor=h)
def fnt(bold=False, colour=WHITE, sz=10, italic=False):
    return Font(bold=bold, color=colour, size=sz, italic=italic, name="Calibri")
def aln(h="left", v="center", wrap=False):
    return Alignment(horizontal=h, vertical=v, wrap_text=wrap)
def thin_border():
    s = Side(style="thin", color="D0D0D0")
    return Border(left=s, right=s, top=s, bottom=s)

def hdr(ws, row, col, val, bg=NAVY, fg=WHITE, bold=True, sz=10, h="center"):
    c = ws.cell(row=row, column=col, value=val)
    c.fill      = fill(bg)
    c.font      = fnt(bold=bold, colour=fg, sz=sz)
    c.alignment = aln(h=h, v="center")
    c.border    = thin_border()
    return c

def dat(ws, row, col, val, bg=None, fg="1A1A2E", bold=False, h="left", wrap=False, fmt=None):
    c = ws.cell(row=row, column=col, value=val)
    if bg: c.fill = fill(bg)
    c.font      = Font(bold=bold, color=fg, size=9, name="Consolas")
    c.alignment = aln(h=h, v="center", wrap=wrap)
    c.border    = thin_border()
    if fmt: c.number_format = fmt
    return c

def sec_title(ws, row, col, val, span=10, bg=NAVY_MID):
    c = ws.cell(row=row, column=col, value=val)
    c.fill      = fill(bg)
    c.font      = fnt(bold=True, colour=WHITE, sz=11)
    c.alignment = aln(h="left", v="center")
    if span > 1:
        ws.merge_cells(start_row=row, start_column=col,
                       end_row=row,   end_column=col+span-1)
    return c

def banner(ws, title, subtitle, ncols=12):
    ws.row_dimensions[1].height = 36
    ws.row_dimensions[2].height = 20
    ws.merge_cells(start_row=1, start_column=1, end_row=1, end_column=ncols)
    c = ws.cell(row=1, column=1,
                value=f"  Synovia Flow  ·  BKD Data Export  ·  {title}")
    c.fill = fill(NAVY)
    c.font = Font(bold=True, color=WHITE, size=14, name="Montserrat")
    c.alignment = aln(h="left", v="center")
    ws.merge_cells(start_row=2, start_column=1, end_row=2, end_column=ncols)
    c2 = ws.cell(row=2, column=1, value=f"  {subtitle}")
    c2.fill = fill(NAVY_MID)
    c2.font = Font(bold=False, color=AMBER, size=10, italic=True, name="Montserrat")
    c2.alignment = aln(h="left", v="center")

def null_colour(pct):
    if pct == 0:   return GREEN_OK
    if pct < 10:   return "E8F5E9"
    if pct < 30:   return YELLOW_W
    if pct < 60:   return "FFE0B2"
    return RED_WARN

def set_tab(ws, colour): ws.sheet_properties.tabColor = colour

def autofit(ws, min_w=8, max_w=45):
    for col in ws.columns:
        w = min_w
        for cell in col:
            try:
                v = str(cell.value) if cell.value is not None else ""
                w = max(w, min(len(v)+2, max_w))
            except Exception:
                pass
        ws.column_dimensions[get_column_letter(col[0].column)].width = w

# ══════════════════════════════════════════════════════════════════════════════
#  DATABASE
# ══════════════════════════════════════════════════════════════════════════════

def _strip(s): return s.strip().strip('"').strip("'").strip()

def get_conn():
    cfg = configparser.ConfigParser()
    cfg.read(CONFIG_PATH)
    s = cfg["database_server"]
    cs = (f"DRIVER={{{_strip(s['driver'])}}};"
          f"SERVER={_strip(s['server'])};"
          f"DATABASE={_strip(s['database'])};"
          f"UID={_strip(s['user'])};"
          f"PWD={_strip(s['password'])};"
          f"Encrypt={_strip(s.get('encrypt','yes'))};"
          f"TrustServerCertificate={_strip(s.get('trust_server_certificate','no'))};")
    return pyodbc.connect(cs, timeout=30)

def qry(conn, sql, params=None):
    cur = conn.cursor()
    cur.execute(sql, params or [])
    cols = [d[0] for d in cur.description]
    rows = cur.fetchall()
    return cols, [list(r) for r in rows]

def table_row_count(conn, schema, table):
    _, r = qry(conn, f"SELECT COUNT(*) FROM [{schema}].[{table}]")
    return r[0][0]

def get_columns(conn, schema, table):
    _, rows = qry(conn, """
        SELECT COLUMN_NAME, DATA_TYPE
        FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA=? AND TABLE_NAME=?
        ORDER BY ORDINAL_POSITION
    """, [schema, table])
    return rows

def profile_column(conn, schema, table, col, total):
    safe = col.replace("'","''")
    try:
        _, r = qry(conn, f"SELECT COUNT(*) FROM [{schema}].[{table}] WHERE [{safe}] IS NULL")
        nulls = r[0][0]
    except Exception: nulls = 0
    try:
        _, r = qry(conn, f"SELECT COUNT(DISTINCT [{safe}]) FROM [{schema}].[{table}] WHERE [{safe}] IS NOT NULL")
        distinct = r[0][0]
    except Exception: distinct = 0
    try:
        _, r = qry(conn, f"SELECT TOP 3 CAST([{safe}] AS NVARCHAR(60)) FROM [{schema}].[{table}] WHERE [{safe}] IS NOT NULL ORDER BY [{safe}]")
        sample = " | ".join(str(x[0]) for x in r[:3]) if r else ""
    except Exception: sample = ""
    pct = round(nulls/total*100, 1) if total else 0
    return nulls, distinct, pct, sample

# ══════════════════════════════════════════════════════════════════════════════
#  DATA SHEET — 2000 rows with Excel Table + conditional formatting
# ══════════════════════════════════════════════════════════════════════════════

def write_data_sheet(wb, conn, schema, table, sheet_name, tab_colour, total_rows):
    print(f"  Writing data: {sheet_name} ...", end="", flush=True)
    ws = wb.create_sheet(sheet_name)
    set_tab(ws, tab_colour)

    subtitle = (f"{min(total_rows, MAX_ROWS):,} of {total_rows:,} rows  ·  "
                f"Schema: {schema}  ·  "
                f"{datetime.utcnow().strftime('%Y-%m-%d %H:%M')} UTC")
    banner(ws, f"[{schema}].[{table}]", subtitle, ncols=20)

    # Fetch data
    cols, rows = qry(conn, f"""
        SELECT TOP {MAX_ROWS} * FROM [{schema}].[{table}]
        ORDER BY (SELECT NULL)
    """)

    # Header row
    for ci, col_name in enumerate(cols, 1):
        hdr(ws, 3, ci, col_name)

    # Data rows with alternating fill
    for ri, row in enumerate(rows, 4):
        bg = GREY_ALT if ri % 2 == 0 else WHITE
        for ci, val in enumerate(row, 1):
            # Truncate very long JSON strings for display
            display_val = val
            if isinstance(val, str) and len(val) > 500:
                display_val = val[:497] + "…"
            h = "right" if isinstance(val, (int, float)) else "left"
            dat(ws, ri, ci, display_val, bg=bg, h=h)

    # Excel Table for AutoFilter + sort
    if rows:
        last_col = get_column_letter(len(cols))
        last_row = 3 + len(rows)
        tbl_name = re.sub(r'[^A-Za-z0-9_]', '_', f"tbl_{table}")
        tbl = Table(
            displayName=tbl_name,
            ref=f"A3:{last_col}{last_row}"
        )
        style = TableStyleInfo(
            name="TableStyleMedium2",
            showFirstColumn=False, showLastColumn=False,
            showRowStripes=True, showColumnStripes=False
        )
        tbl.tableStyleInfo = style
        ws.add_table(tbl)

    # Freeze header
    ws.freeze_panes = ws.cell(row=4, column=1)
    ws.row_dimensions[3].height = 22
    autofit(ws)
    print(f" {len(rows)} rows")
    return len(rows)

# ══════════════════════════════════════════════════════════════════════════════
#  COLUMN PROFILE SHEET
# ══════════════════════════════════════════════════════════════════════════════

def write_profile_sheet(wb, conn, schema, table, sheet_name, tab_colour):
    print(f"  Profiling: {sheet_name} ...", end="", flush=True)
    ws_name = f"⚡ {sheet_name[:22]}"
    ws = wb.create_sheet(ws_name)
    set_tab(ws, tab_colour)

    total = table_row_count(conn, schema, table)
    col_defs = get_columns(conn, schema, table)

    banner(ws, f"Column Profile — {table}",
           f"{total:,} total rows  ·  {len(col_defs)} columns", ncols=8)

    hdrs = ["Column","Type","Total Rows","Nulls","Null %",
            "Distinct","Populated %","Sample (top 3)"]
    for ci, h in enumerate(hdrs, 1):
        hdr(ws, 3, ci, h)

    for ri, (col_name, dtype) in enumerate(col_defs, 4):
        nulls, distinct, null_pct, sample = profile_column(
            conn, schema, table, col_name, total
        )
        pop_pct = round(100 - null_pct, 1)
        bg_row  = GREY_ALT if ri % 2 == 0 else WHITE
        null_bg = null_colour(null_pct)

        dat(ws, ri, 1, col_name,          bg=bg_row, bold=True, fg=NAVY_MID)
        dat(ws, ri, 2, dtype,             bg=bg_row, fg="555555")
        dat(ws, ri, 3, total,             bg=bg_row, h="right")
        dat(ws, ri, 4, nulls,             bg=null_bg, h="right",
            fg="CC0000" if nulls > 0 else "228B22")
        dat(ws, ri, 5, null_pct/100,      bg=null_bg, h="right", fmt="0.0%")
        dat(ws, ri, 6, distinct,          bg=bg_row, h="right")
        dat(ws, ri, 7, pop_pct/100,       bg=bg_row, h="right", fmt="0.0%")
        dat(ws, ri, 8, sample[:120],      bg=bg_row, wrap=True, fg="444444")

    # Data bar on Null % column (col E = col 5)
    last_data = 3 + len(col_defs)
    ws.conditional_formatting.add(
        f"E4:E{last_data}",
        DataBarRule(start_type="num", start_value=0,
                    end_type="num",   end_value=100,
                    color="FF4444")
    )
    # Color scale on Populated %
    ws.conditional_formatting.add(
        f"G4:G{last_data}",
        ColorScaleRule(
            start_type="num", start_value=0,   start_color="F8D7DA",
            mid_type="num",   mid_value=0.5,   mid_color="FFF3CD",
            end_type="num",   end_value=1,     end_color="D4EDDA",
        )
    )

    ws.column_dimensions["A"].width = 38
    ws.column_dimensions["B"].width = 16
    ws.column_dimensions["C"].width = 12
    ws.column_dimensions["D"].width = 10
    ws.column_dimensions["E"].width = 10
    ws.column_dimensions["F"].width = 12
    ws.column_dimensions["G"].width = 14
    ws.column_dimensions["H"].width = 55
    ws.freeze_panes = ws.cell(row=4, column=1)
    print(f" {len(col_defs)} columns profiled")

# ══════════════════════════════════════════════════════════════════════════════
#  JOIN HEALTH SHEET
# ══════════════════════════════════════════════════════════════════════════════

def write_join_health(wb, conn):
    print("  Writing: Join Health ...", end="", flush=True)
    ws = wb.create_sheet("🔗 Join Health")
    set_tab(ws, NAVY)
    banner(ws, "Foreign Key Join Health",
           "Match rates across all init schema relationships", ncols=8)

    hdrs = ["Relationship","Parent Table","Parent Key",
            "Child Table","Child Key","Parent Rows",
            "Matched","Orphans","Match %","Status"]
    for ci, h in enumerate(hdrs, 1):
        hdr(ws, 3, ci, h)

    joins = [
        ("ENS Queue → ENS Headers",
         "init.ENS_Queue",            "ens_reference",
         "init.ENS_Headers",          "ens_reference",
         "SELECT COUNT(*) FROM init.ENS_Queue",
         """SELECT COUNT(*) FROM init.ENS_Queue q
            JOIN init.ENS_Headers h ON h.ens_reference=q.ens_reference"""),
        ("ENS Headers → Consignment Hdr",
         "init.ENS_Headers",          "ens_reference",
         "init.Consignment_Header_TSS","ens_reference",
         "SELECT COUNT(*) FROM init.ENS_Headers",
         """SELECT COUNT(DISTINCT h.ens_reference)
            FROM init.ENS_Headers h
            JOIN init.Consignment_Header_TSS c ON c.ens_reference=h.ens_reference"""),
        ("Consignment Hdr → Detail",
         "init.Consignment_Header_TSS","consignment_reference",
         "init.Consignment_Detail_TSS","consignment_reference",
         "SELECT COUNT(*) FROM init.Consignment_Header_TSS",
         """SELECT COUNT(*) FROM init.Consignment_Header_TSS h
            JOIN init.Consignment_Detail_TSS d
              ON d.consignment_reference=h.consignment_reference"""),
        ("Consignment Detail → Goods Lookup",
         "init.Consignment_Detail_TSS","consignment_reference",
         "init.Goods_Lookup_TSS",      "consignment_reference",
         "SELECT COUNT(*) FROM init.Consignment_Detail_TSS",
         """SELECT COUNT(DISTINCT d.consignment_reference)
            FROM init.Consignment_Detail_TSS d
            JOIN init.Goods_Lookup_TSS g
              ON g.consignment_reference=d.consignment_reference"""),
        ("Goods Lookup → Goods Detail",
         "init.Goods_Lookup_TSS",     "goods_id",
         "init.Goods_Detail_TSS",     "goods_id",
         "SELECT COUNT(*) FROM init.Goods_Lookup_TSS",
         """SELECT COUNT(*) FROM init.Goods_Lookup_TSS l
            JOIN init.Goods_Detail_TSS d ON d.goods_id=l.goods_id"""),
        ("Consignment Detail → SFD",
         "init.Consignment_Detail_TSS","consignment_reference",
         "init.SFD_TSS",               "consignment_reference",
         "SELECT COUNT(*) FROM init.Consignment_Detail_TSS",
         """SELECT COUNT(DISTINCT d.consignment_reference)
            FROM init.Consignment_Detail_TSS d
            JOIN init.SFD_TSS s ON s.consignment_reference=d.consignment_reference"""),
        ("SFD → SDI",
         "init.SFD_TSS","sfd_number",
         "init.SDI_TSS","sfd_number",
         "SELECT COUNT(*) FROM init.SFD_TSS",
         """SELECT COUNT(DISTINCT s.sfd_number)
            FROM init.SFD_TSS s
            JOIN init.SDI_TSS d ON d.sfd_number=s.sfd_number"""),
    ]

    for ri, (label, pt, pk, ct, ck, parent_sql, match_sql) in enumerate(joins, 4):
        bg = GREY_ALT if ri % 2 == 0 else WHITE
        try:
            _, pr = qry(conn, parent_sql);  parent  = pr[0][0]
            _, mr = qry(conn, match_sql);   matched = mr[0][0]
            orphan = parent - matched
            pct    = matched / parent if parent else 0
        except Exception:
            parent = matched = orphan = 0; pct = 0

        status_bg  = GREEN_OK if pct >= 0.99 else (YELLOW_W if pct >= 0.8 else RED_WARN)
        status_txt = "✓ Full" if pct >= 0.99 else ("⚠ Partial" if pct >= 0.5 else "✗ Gap")

        dat(ws, ri, 1, label,          bg=bg, bold=True, fg=NAVY_MID)
        dat(ws, ri, 2, pt,             bg=bg)
        dat(ws, ri, 3, pk,             bg=bg, fg="555555")
        dat(ws, ri, 4, ct,             bg=bg)
        dat(ws, ri, 5, ck,             bg=bg, fg="555555")
        dat(ws, ri, 6, parent,         bg=bg, h="right")
        dat(ws, ri, 7, matched,        bg=GREEN_OK, h="right", bold=True)
        dat(ws, ri, 8, orphan,         bg=RED_WARN if orphan>0 else GREEN_OK,
            h="right", fg="CC0000" if orphan>0 else "228B22")
        dat(ws, ri, 9, pct,            bg=status_bg, h="right", fmt="0.0%", bold=True)
        dat(ws, ri,10, status_txt,     bg=status_bg, h="center", bold=True, fg=NAVY_MID)

    # Color scale on Match %
    last = 3 + len(joins)
    ws.conditional_formatting.add(
        f"I4:I{last}",
        ColorScaleRule(
            start_type="num", start_value=0,   start_color="F8D7DA",
            mid_type="num",   mid_value=0.5,   mid_color="FFF3CD",
            end_type="num",   end_value=1,     end_color="D4EDDA",
        )
    )

    for ci, w in enumerate([32,26,22,26,22,13,12,12,11,12], 1):
        ws.column_dimensions[get_column_letter(ci)].width = w
    ws.freeze_panes = ws.cell(row=4, column=1)
    print(" done")

# ══════════════════════════════════════════════════════════════════════════════
#  DEEP ANALYSIS SHEET
# ══════════════════════════════════════════════════════════════════════════════

def write_deep_analysis(wb, conn):
    print("  Writing: Deep Analysis ...", end="", flush=True)
    ws = wb.create_sheet("📊 Deep Analysis")
    set_tab(ws, AMBER)
    banner(ws, "Deep Analysis",
           "Consignee landscape · Commodity analysis · MRN coverage · Duty totals · Timeline",
           ncols=10)

    row = 4

    # ── A. Consignee landscape ────────────────────────────────────────────────
    sec_title(ws, row, 1, "  A.  Consignee Landscape", span=8, bg=NAVY_MID)
    row += 1
    cons_hdrs = ["Consignee EORI","Consignee Name","City","Consignments",
                 "Total KG","ENS Movements"]
    for ci, h in enumerate(cons_hdrs, 1):
        hdr(ws, row, ci, h)
    row += 1

    _, cee_rows = qry(conn, """
        SELECT TOP 50
            ISNULL(consignee_eori,'(no EORI)'),
            ISNULL(consignee_name,'(no name)'),
            ISNULL(consignee_city,''),
            COUNT(DISTINCT d.consignment_reference),
            ISNULL(SUM(TRY_CAST(d.gross_mass_kg AS FLOAT)),0),
            COUNT(DISTINCT h.ens_reference)
        FROM init.Consignment_Detail_TSS d
        LEFT JOIN init.Consignment_Header_TSS h
               ON h.consignment_reference=d.consignment_reference
        GROUP BY consignee_eori,consignee_name,consignee_city
        ORDER BY COUNT(DISTINCT d.consignment_reference) DESC
    """)
    for ri, r in enumerate(cee_rows, row):
        bg = GREY_ALT if ri % 2 == 0 else WHITE
        for ci, v in enumerate(r, 1):
            ht = "right" if isinstance(v, (int,float)) else "left"
            dat(ws, ri, ci, v, bg=bg, h=ht)
    row += len(cee_rows) + 2

    # ── B. Commodity Analysis ─────────────────────────────────────────────────
    sec_title(ws, row, 1, "  B.  Commodity Code Analysis", span=8, bg=NAVY_MID)
    row += 1
    com_hdrs = ["Commodity Code","Goods Description","Goods Lines",
                "Total Packages","Total KG","Avg KG / Line",
                "Invoice Value Sum","Country of Origin"]
    for ci, h in enumerate(com_hdrs, 1):
        hdr(ws, row, ci, h)
    row += 1
    _, com_rows = qry(conn, """
        SELECT TOP 50
            ISNULL(commodity_code,'(none)'),
            ISNULL(goods_description,''),
            COUNT(*),
            ISNULL(SUM(TRY_CAST(number_of_packages AS INT)),0),
            ISNULL(ROUND(SUM(TRY_CAST(gross_mass_kg AS FLOAT)),2),0),
            ISNULL(ROUND(AVG(TRY_CAST(gross_mass_kg AS FLOAT)),2),0),
            ISNULL(ROUND(SUM(TRY_CAST(item_invoice_amount AS FLOAT)),2),0),
            ISNULL(country_of_origin,'')
        FROM init.Goods_Detail_TSS
        GROUP BY commodity_code,goods_description,country_of_origin
        ORDER BY COUNT(*) DESC
    """)
    for ri, r in enumerate(com_rows, row):
        bg = GREY_ALT if ri % 2 == 0 else WHITE
        for ci, v in enumerate(r, 1):
            ht = "right" if isinstance(v, (int,float)) else "left"
            dat(ws, ri, ci, v, bg=bg, h=ht)
    row += len(com_rows) + 2

    # ── C. MRN Coverage ───────────────────────────────────────────────────────
    sec_title(ws, row, 1, "  C.  MRN Coverage by Declaration Stage", span=5, bg=NAVY_MID)
    row += 1
    mrn_hdrs = ["Stage","Total Records","With MRN","Without MRN","Coverage %"]
    for ci, h in enumerate(mrn_hdrs, 1):
        hdr(ws, row, ci, h)
    row += 1
    mrn_checks = [
        ("ENS Headers",
         "SELECT COUNT(*) FROM init.ENS_Headers",
         "SELECT COUNT(*) FROM init.ENS_Headers WHERE movement_reference_number IS NOT NULL"),
        ("Consignment Detail",
         "SELECT COUNT(*) FROM init.Consignment_Detail_TSS",
         "SELECT COUNT(*) FROM init.Consignment_Detail_TSS WHERE movement_reference_number IS NOT NULL"),
        ("SFD",
         "SELECT COUNT(*) FROM init.SFD_TSS",
         "SELECT COUNT(*) FROM init.SFD_TSS WHERE movement_reference_number IS NOT NULL"),
        ("SDI",
         "SELECT COUNT(*) FROM init.SDI_TSS",
         "SELECT COUNT(*) FROM init.SDI_TSS WHERE movement_reference_number IS NOT NULL"),
    ]
    for ri, (stage, tot_sql, mrn_sql) in enumerate(mrn_checks, row):
        bg = GREY_ALT if ri % 2 == 0 else WHITE
        _, tr = qry(conn, tot_sql); total = tr[0][0]
        _, mr = qry(conn, mrn_sql); with_mrn = mr[0][0]
        without = total - with_mrn
        pct = with_mrn/total if total else 0
        dat(ws, ri, 1, stage,     bg=bg, bold=True)
        dat(ws, ri, 2, total,     bg=bg, h="right")
        dat(ws, ri, 3, with_mrn,  bg=GREEN_OK, h="right", bold=True)
        dat(ws, ri, 4, without,   bg=RED_WARN if without>0 else GREEN_OK, h="right")
        dat(ws, ri, 5, pct,       bg=null_colour(100-pct*100), h="right", fmt="0.0%", bold=True)
    row += len(mrn_checks) + 2

    # ── D. Duty Totals Summary ────────────────────────────────────────────────
    sec_title(ws, row, 1, "  D.  Duty Totals from SDI (OPENJSON)", span=6, bg=NAVY_MID)
    row += 1
    duty_hdrs = ["SDI Reference","State","Duty £","Excise £","VAT £","Total £"]
    for ci, h in enumerate(duty_hdrs, 1):
        hdr(ws, row, ci, h)
    row += 1
    _, duty_rows = qry(conn, """
        SELECT TOP 100
            s.sup_dec_number,
            j.state,
            TRY_CAST(j.duty AS FLOAT),
            TRY_CAST(j.excise AS FLOAT),
            TRY_CAST(j.vat AS FLOAT),
            TRY_CAST(j.total AS FLOAT)
        FROM init.SDI_TSS s
        CROSS APPLY OPENJSON(s.duty_totals)
            WITH (
                state  NVARCHAR(20) '$.state',
                duty   NVARCHAR(20) '$.duty',
                excise NVARCHAR(20) '$.excise',
                vat    NVARCHAR(20) '$.vat',
                total  NVARCHAR(20) '$.total'
            ) j
        WHERE s.duty_totals IS NOT NULL
        ORDER BY TRY_CAST(j.total AS FLOAT) DESC
    """)
    for ri, r in enumerate(duty_rows, row):
        bg = GREY_ALT if ri % 2 == 0 else WHITE
        for ci, v in enumerate(r, 1):
            ht = "right" if isinstance(v, (int,float)) else "left"
            dat(ws, ri, ci, v, bg=bg, h=ht)
    row += len(duty_rows) + 2

    # ── E. Monthly timeline ───────────────────────────────────────────────────
    sec_title(ws, row, 1, "  E.  Monthly Movement Timeline", span=5, bg=NAVY_MID)
    row += 1
    tl_hdrs = ["Year-Month","ENS Movements","Consignments","Goods Lines","Total KG"]
    for ci, h in enumerate(tl_hdrs, 1):
        hdr(ws, row, ci, h)
    tl_start = row + 1
    _, tl_rows = qry(conn, """
        SELECT
            LEFT(h.arrival_date_time,7)           AS yr_month,
            COUNT(DISTINCT h.ens_reference),
            COUNT(DISTINCT c.consignment_reference),
            ISNULL(SUM(TRY_CAST(d.goods_count AS INT)),0),
            ISNULL(ROUND(SUM(TRY_CAST(d.gross_mass_kg AS FLOAT)),1),0)
        FROM init.ENS_Headers h
        JOIN init.Consignment_Header_TSS c ON c.ens_reference=h.ens_reference
        JOIN init.Consignment_Detail_TSS d ON d.consignment_reference=c.consignment_reference
        WHERE h.arrival_date_time IS NOT NULL
        GROUP BY LEFT(h.arrival_date_time,7)
        ORDER BY yr_month
    """)
    for ri, r in enumerate(tl_rows, tl_start):
        bg = GREY_ALT if ri % 2 == 0 else WHITE
        for ci, v in enumerate(r, 1):
            ht = "right" if isinstance(v, (int,float)) else "left"
            dat(ws, ri, ci, v, bg=bg, h=ht)

    # ── Bar chart: consignments per month ─────────────────────────────────────
    if tl_rows:
        chart = BarChart()
        chart.type     = "col"
        chart.title    = "Consignments per Month"
        chart.y_axis.title = "Consignments"
        chart.x_axis.title = "Month"
        chart.style    = 10
        chart.width    = 22
        chart.height   = 12
        tl_end = tl_start + len(tl_rows) - 1
        data   = Reference(ws, min_col=3, max_col=3,
                           min_row=row,   max_row=tl_end)
        cats   = Reference(ws, min_col=1,
                           min_row=tl_start, max_row=tl_end)
        chart.add_data(data, titles_from_data=True)
        chart.set_categories(cats)
        ws.add_chart(chart, f"G{row}")

    for ci, w in enumerate([20,18,16,55,16,16,16,16], 1):
        ws.column_dimensions[get_column_letter(ci)].width = w
    ws.freeze_panes = ws.cell(row=4, column=1)
    print(" done")

# ══════════════════════════════════════════════════════════════════════════════
#  OPENJSON EXPANSION SHEETS
# ══════════════════════════════════════════════════════════════════════════════

def write_json_expansion(wb, conn, source_table, json_col,
                          sub_fields, pk_col, sheet_name, tab_colour):
    print(f"  OPENJSON: {sheet_name} ...", end="", flush=True)
    ws = wb.create_sheet(sheet_name[:31])
    set_tab(ws, tab_colour)
    banner(ws, f"OPENJSON Expansion — {source_table}.{json_col}",
           f"Nested array exploded into rows  ·  PK: {pk_col}", ncols=len(sub_fields)+1)

    with_clause = ",\n            ".join(
        f"[{f}] NVARCHAR(200) '$.{f}'" for f in sub_fields
    )
    sql = f"""
        SELECT TOP 2000
            t.[{pk_col}],
            {", ".join(f"j.[{f}]" for f in sub_fields)}
        FROM init.[{source_table}] t
        CROSS APPLY OPENJSON(t.[{json_col}])
            WITH (
                {with_clause}
            ) j
        WHERE t.[{json_col}] IS NOT NULL
          AND t.[{json_col}] <> '[]'
        ORDER BY t.[{pk_col}]
    """
    try:
        all_hdrs = [pk_col] + sub_fields
        _, rows = qry(conn, sql)

        for ci, h in enumerate(all_hdrs, 1):
            hdr(ws, 3, ci, h)

        for ri, row in enumerate(rows, 4):
            bg = GREY_ALT if ri % 2 == 0 else WHITE
            for ci, v in enumerate(row, 1):
                dat(ws, ri, ci, v, bg=bg)

        if rows:
            last_col = get_column_letter(len(all_hdrs))
            tbl = Table(
                displayName=re.sub(r'[^A-Za-z0-9_]','_',f"tbl_{sheet_name}"),
                ref=f"A3:{last_col}{3+len(rows)}"
            )
            tbl.tableStyleInfo = TableStyleInfo(
                name="TableStyleMedium6", showRowStripes=True
            )
            ws.add_table(tbl)

        ws.freeze_panes = ws.cell(row=4, column=1)
        autofit(ws)
        print(f" {len(rows)} rows")
    except Exception as e:
        ws.cell(row=4, column=1, value=f"Error: {e}")
        print(f" ERROR: {e}")

# ══════════════════════════════════════════════════════════════════════════════
#  OVERVIEW SHEET
# ══════════════════════════════════════════════════════════════════════════════

def write_overview(wb, conn):
    print("  Writing: Overview ...", end="", flush=True)
    ws = wb.create_sheet("🗺 Overview", 0)
    set_tab(ws, NAVY)
    banner(ws, "BKD Data Model — Complete Schema Overview",
           f"Fusion_Flow_Birkdale  ·  Schema: init  ·  "
           f"Generated {datetime.utcnow().strftime('%Y-%m-%d %H:%M')} UTC", ncols=9)

    # Table inventory
    sec_title(ws, 4, 1, "  Table Inventory", span=9)
    inv_hdrs = ["Table","Schema","Total Rows","Columns","Primary Key",
                "Stage","Nested JSON Cols","Description","Export Rows"]
    for ci, h in enumerate(inv_hdrs, 1):
        hdr(ws, 5, ci, h)

    inventory = [
        ("ENS_Queue",             "init","ens_reference","Phase 1","0",
         "ENS references seeded from TSS portal CSV export"),
        ("ENS_Headers",           "init","ens_reference","Phase 2","2",
         "Full ENS Declaration Header — 18 API fields + 2 nested"),
        ("Consignment_Header_TSS","init","consignment_reference","Phase 1b","0",
         "Consignment index from TSS portal CSV — ENS link key"),
        ("Consignment_Detail_TSS","init","consignment_reference","Phase 3","2",
         "Full consignment detail — 68 API fields + 2 nested arrays"),
        ("Goods_Lookup_TSS",      "init","goods_id","Phase 4a","0",
         "Goods ID index (lookup step) — line numbers per consignment"),
        ("Goods_Detail_TSS",      "init","goods_id","Phase 4b","7",
         "Full goods line detail — 38 fields + 7 nested arrays"),
        ("SFD_TSS",               "init","sfd_number","Phase 5a","2",
         "Simplified Frontier Declaration — 37 API fields + 2 nested"),
        ("SDI_TSS",               "init","sup_dec_number","Phase 5b","5",
         "Supplementary Declaration — 45 fields + 5 nested incl duty"),
    ]

    for ri, (tbl, sch, pk, stage, nested, desc) in enumerate(inventory, 6):
        bg = GREY_ALT if ri % 2 == 0 else WHITE
        try:
            _, cr = qry(conn, f"SELECT COUNT(*) FROM [{sch}].[{tbl}]")
            rc = cr[0][0]
            _, cc = qry(conn, f"""SELECT COUNT(*) FROM INFORMATION_SCHEMA.COLUMNS
                                  WHERE TABLE_SCHEMA='{sch}' AND TABLE_NAME='{tbl}'""")
            cols = cc[0][0]
        except Exception: rc = 0; cols = 0

        dat(ws, ri, 1, f"init.{tbl}",             bg=bg, bold=True, fg=NAVY_MID)
        dat(ws, ri, 2, sch,                        bg=bg)
        dat(ws, ri, 3, rc,                         bg=bg, h="right")
        dat(ws, ri, 4, cols,                       bg=bg, h="right")
        dat(ws, ri, 5, pk,                         bg=bg, fg="555555")
        dat(ws, ri, 6, stage,                      bg=bg)
        dat(ws, ri, 7, nested,                     bg=AMBER_LT if nested!="0" else bg, h="center")
        dat(ws, ri, 8, desc,                       bg=bg, wrap=True)
        dat(ws, ri, 9, min(rc, MAX_ROWS),          bg=bg, h="right")

    # Relationship map
    row = 6 + len(inventory) + 2
    sec_title(ws, row, 1, "  Entity Relationship Map", span=6, bg=NAVY_MID)
    row += 1
    rel_hdrs = ["Parent","Parent Key","→","Child","Child Key","Cardinality"]
    for ci, h in enumerate(rel_hdrs, 1):
        hdr(ws, row, ci, h)
    row += 1
    rels = [
        ("ENS_Queue",             "ens_reference",           "ENS_Headers",             "ens_reference",           "1:1"),
        ("ENS_Headers",           "ens_reference",           "Consignment_Header_TSS",  "ens_reference",           "1:N"),
        ("Consignment_Header_TSS","consignment_reference",   "Consignment_Detail_TSS",  "consignment_reference",   "1:1"),
        ("Consignment_Detail_TSS","consignment_reference",   "Goods_Lookup_TSS",        "consignment_reference",   "1:N"),
        ("Goods_Lookup_TSS",      "goods_id",                "Goods_Detail_TSS",        "goods_id",                "1:1"),
        ("Consignment_Detail_TSS","consignment_reference",   "SFD_TSS",                 "consignment_reference",   "1:1"),
        ("SFD_TSS",               "sfd_number",              "SDI_TSS",                 "sfd_number",              "1:N"),
    ]
    for ri, (pt, pk, ct, ck, card) in enumerate(rels, row):
        bg = GREY_ALT if ri % 2 == 0 else WHITE
        dat(ws, ri, 1, f"init.{pt}", bg=bg, bold=True, fg=NAVY_MID)
        dat(ws, ri, 2, pk,           bg=bg, fg="555555")
        dat(ws, ri, 3, "→",          bg=AMBER_LT, h="center", bold=True)
        dat(ws, ri, 4, f"init.{ct}", bg=bg, bold=True, fg=NAVY_MID)
        dat(ws, ri, 5, ck,           bg=bg, fg="555555")
        dat(ws, ri, 6, card,         bg=TEAL_LT, h="center", bold=True, fg=NAVY)

    for ci, w in enumerate([32,24,10,32,24,12,8,55,12], 1):
        ws.column_dimensions[get_column_letter(ci)].width = w
    ws.freeze_panes = ws.cell(row=6, column=1)
    print(" done")

# ══════════════════════════════════════════════════════════════════════════════
#  MAIN
# ══════════════════════════════════════════════════════════════════════════════

def main():
    Path(OUTPUT_DIR).mkdir(parents=True, exist_ok=True)
    out_path = os.path.join(OUTPUT_DIR, OUTPUT_FILE)

    print(f"\nConnecting to database...")
    try:
        conn = get_conn()
        print("Connected.\n")
    except Exception as e:
        print(f"ERROR: {e}"); sys.exit(1)

    wb = Workbook()
    wb.remove(wb.active)

    # Overview (inserted at position 0 after creation)
    write_overview(wb, conn)

    # Data + profile sheets per table
    print("\nData tabs:")
    for schema, table, label, tab_col in TABLES:
        try:
            total = table_row_count(conn, schema, table)
            write_data_sheet(wb, conn, schema, table,
                             f"📋 {label}"[:31], tab_col, total)
            write_profile_sheet(wb, conn, schema, table, label, tab_col)
        except Exception as e:
            print(f"  SKIP {table}: {e}")

    # Analysis sheets
    print("\nAnalysis tabs:")
    write_join_health(wb, conn)
    write_deep_analysis(wb, conn)

    # OPENJSON expansion
    print("\nOPENJSON tabs:")
    json_tab_colours = [
        "DC3545","DC3545","DC3545","1E7E34","1E7A34","1A3A6B"
    ]
    for (src_tbl, json_col, sub_fields, pk_col, sname), tc in zip(
            NESTED_EXPANSIONS, json_tab_colours):
        try:
            write_json_expansion(
                wb, conn, src_tbl, json_col,
                sub_fields, pk_col, f"⚙ {sname}"[:31], tc
            )
        except Exception as e:
            print(f"  SKIP {sname}: {e}")

    # Save
    print(f"\nSaving to {out_path} ...")
    wb.save(out_path)
    print(f"\n✓  Done — {len(wb.sheetnames)} sheets")
    for s in wb.sheetnames:
        print(f"   • {s}")
    conn.close()

if __name__ == "__main__":
    main()
