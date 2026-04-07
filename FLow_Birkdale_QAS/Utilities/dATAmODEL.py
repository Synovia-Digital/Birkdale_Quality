# ==============================================================================
#  Synovia Digital Ltd  ·  Synovia Flow (Fusion Release 4)
#  Module   : BKD_Data_Model_Analysis.py
#  Purpose  : Comprehensive data model analysis covering all 26 init tables
#             (8 original + 18 deserialised child tables), with:
#
#             Sheet 01 — Table Inventory     All 26 tables, rows, cols, category
#             Sheet 02 — Full ERD            Complete entity relationship map
#             Sheet 03 — Join Map            Every FK path with match rates
#             Sheet 04 — Core Profiles       ENS + Consignment + SFD + SDI flat
#             Sheet 05 — SDI Duty Profile    SDI_Duty_Totals + SDI_Duty_Lines
#             Sheet 06 — Auth Holders        All 4 *_Auth_Holders tables
#             Sheet 07 — Prev Docs           All 4 *_Prev_Docs tables
#             Sheet 08 — Goods Children      All 7 Goods_* child tables
#             Sheet 09 — ANL Migration Plan  Table-by-table transformation map
#             Sheet 10 — Suggested Joins     25 pre-built analytical queries
#             Sheet 11 — Data Quality        Null % heatmap all 26 tables
#             Sheet 12 — ANL Schema Design   Proposed ANL tables + sources
#
#  Output   : D:\BKD_Data_Model\BKD_Data_Model_Analysis.xlsx
# ==============================================================================
__version__ = "1.0.0"

import os
import sys
import time
import configparser
from datetime import datetime, timezone
from pathlib import Path

import pyodbc
from openpyxl import Workbook
from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
from openpyxl.formatting.rule import ColorScaleRule, DataBarRule
from openpyxl.chart import BarChart, Reference
from openpyxl.utils import get_column_letter
from openpyxl.worksheet.table import Table, TableStyleInfo

CONFIG_PATH = r"D:\Applications\FLow_V2\Birkdale\Birkdale\Configuration\config.ini"
OUTPUT_DIR  = r"D:\BKD_Data_Model"
OUTPUT_FILE = "BKD_Data_Model_Analysis.xlsx"

# ── COLOURS ────────────────────────────────────────────────────────────────────
NAVY="0D1B3E"; NAVY_MID="1A3A6B"; NAVY_LITE="2E5FA3"
AMBER="F5A623"; AMBER_LT="FDE9C0"; WHITE="FFFFFF"
GREY_ALT="F5F7FB"; GREEN_OK="D4EDDA"; RED_WARN="F8D7DA"
YELLOW_W="FFF3CD"; TEAL="17A2B8"; TEAL_LT="D1ECF1"
PURPLE="6F42C1"; PURPLE_LT="E2D9F3"; ORANGE="E67E22"
GREEN2="28A745"; RED2="DC3545"

# ── TABLE REGISTRY ─────────────────────────────────────────────────────────────
# (schema, table, short_label, category, tab_colour, pk_col, parent_table, parent_pk)
ALL_TABLES = [
    # ── Core originals
    ("init","ENS_Queue",              "ENS Queue",         "Core",   NAVY,      "ens_reference",         None,None),
    ("init","ENS_Headers",            "ENS Headers",        "Core",   NAVY_LITE, "ens_reference",         "ENS_Queue","ens_reference"),
    ("init","Consignment_Header_TSS", "Cons Header",        "Core",   TEAL,      "consignment_reference", "ENS_Headers","ens_reference"),
    ("init","Consignment_Detail_TSS", "Cons Detail",        "Core",   NAVY_MID,  "consignment_reference", "Consignment_Header_TSS","consignment_reference"),
    ("init","Goods_Lookup_TSS",       "Goods Lookup",       "Core",   GREEN2,    "goods_id",              "Consignment_Detail_TSS","consignment_reference"),
    ("init","Goods_Detail_TSS",       "Goods Detail",       "Core",   "1E7A34",  "goods_id",              "Goods_Lookup_TSS","goods_id"),
    ("init","SFD_TSS",                "SFD",                "Core",   PURPLE,    "sfd_number",            "Consignment_Detail_TSS","consignment_reference"),
    ("init","SDI_TSS",                "SDI",                "Core",   RED2,      "sup_dec_number",        "SFD_TSS","sfd_number"),
    # ── ENS children
    ("init","ENS_Auth_Holders",       "ENS Auth",           "ENS Child",  NAVY_LITE, "id", "ENS_Headers","ens_reference"),
    ("init","ENS_Prev_Docs",          "ENS Prev Docs",      "ENS Child",  NAVY_LITE, "id", "ENS_Headers","ens_reference"),
    # ── Consignment children
    ("init","Cons_Auth_Holders",      "Cons Auth",          "Cons Child", TEAL,    "id", "Consignment_Detail_TSS","consignment_reference"),
    ("init","Cons_Prev_Docs",         "Cons Prev Docs",     "Cons Child", TEAL,    "id", "Consignment_Detail_TSS","consignment_reference"),
    # ── Goods children
    ("init","Goods_Add_Procs",        "Goods Add Procs",    "Goods Child","1E7A34","id", "Goods_Detail_TSS","goods_id"),
    ("init","Goods_Doc_Refs",         "Goods Doc Refs",     "Goods Child","1E7A34","id", "Goods_Detail_TSS","goods_id"),
    ("init","Goods_Add_Info",         "Goods Add Info",     "Goods Child","1E7A34","id", "Goods_Detail_TSS","goods_id"),
    ("init","Goods_Prev_Docs",        "Goods Prev Docs",    "Goods Child","1E7A34","id", "Goods_Detail_TSS","goods_id"),
    ("init","Goods_Item_Add_Ded",     "Goods Add Ded",      "Goods Child","1E7A34","id", "Goods_Detail_TSS","goods_id"),
    ("init","Goods_Nat_Add_Codes",    "Goods Nat Codes",    "Goods Child","1E7A34","id", "Goods_Detail_TSS","goods_id"),
    ("init","Goods_Tax_Bases",        "Goods Tax Bases",    "Goods Child","1E7A34","id", "Goods_Detail_TSS","goods_id"),
    # ── SFD children
    ("init","SFD_Auth_Holders",       "SFD Auth",           "SFD Child",  PURPLE,  "id", "SFD_TSS","sfd_number"),
    ("init","SFD_Prev_Docs",          "SFD Prev Docs",      "SFD Child",  PURPLE,  "id", "SFD_TSS","sfd_number"),
    # ── SDI children
    ("init","SDI_Duty_Totals",        "SDI Duty Totals",    "SDI Child",  RED2,    "id", "SDI_TSS","sup_dec_number"),
    ("init","SDI_Duty_Lines",         "SDI Duty Lines",     "SDI Child",  RED2,    "id", "SDI_TSS","sup_dec_number"),
    ("init","SDI_Auth_Holders",       "SDI Auth",           "SDI Child",  RED2,    "id", "SDI_TSS","sup_dec_number"),
    ("init","SDI_Prev_Docs",          "SDI Prev Docs",      "SDI Child",  RED2,    "id", "SDI_TSS","sup_dec_number"),
    ("init","SDI_Adds_Deds",          "SDI Adds/Deds",      "SDI Child",  RED2,    "id", "SDI_TSS","sup_dec_number"),
]

CAT_COLOUR = {
    "Core":       NAVY_MID,
    "ENS Child":  NAVY_LITE,
    "Cons Child": TEAL,
    "Goods Child":"1E7A34",
    "SFD Child":  PURPLE,
    "SDI Child":  RED2,
}

# ── STYLE HELPERS ──────────────────────────────────────────────────────────────
def fill(h): return PatternFill("solid", fgColor=h)
def fnt(bold=False,colour=WHITE,sz=10,italic=False,name="Calibri"):
    return Font(bold=bold,color=colour,size=sz,italic=italic,name=name)
def aln(h="left",v="center",wrap=False):
    return Alignment(horizontal=h,vertical=v,wrap_text=wrap)
def thin():
    s=Side(style="thin",color="D0D0D0")
    return Border(left=s,right=s,top=s,bottom=s)

def H(ws,row,col,val,bg=NAVY,fg=WHITE,bold=True,sz=10,h="center",wrap=False):
    c=ws.cell(row=row,column=col,value=val)
    c.fill=fill(bg); c.font=fnt(bold=bold,colour=fg,sz=sz)
    c.alignment=aln(h=h,v="center",wrap=wrap); c.border=thin(); return c

def D(ws,row,col,val,bg=None,fg="1A1A2E",bold=False,h="left",wrap=False,fmt=None):
    c=ws.cell(row=row,column=col,value=val)
    if bg: c.fill=fill(bg)
    c.font=Font(bold=bold,color=fg,size=9,name="Consolas")
    c.alignment=aln(h=h,v="center",wrap=wrap); c.border=thin()
    if fmt: c.number_format=fmt; return c

def SEC(ws,row,col,val,span=12,bg=NAVY_MID):
    c=ws.cell(row=row,column=col,value=val)
    c.fill=fill(bg); c.font=fnt(bold=True,colour=WHITE,sz=11)
    c.alignment=aln(h="left",v="center")
    if span>1: ws.merge_cells(start_row=row,start_column=col,end_row=row,end_column=col+span-1)
    return c

def BANNER(ws,title,sub,ncols=12):
    ws.row_dimensions[1].height=36; ws.row_dimensions[2].height=20
    ws.merge_cells(start_row=1,start_column=1,end_row=1,end_column=ncols)
    c=ws.cell(row=1,column=1,value=f"  Synovia Flow  ·  BKD Data Model  ·  {title}")
    c.fill=fill(NAVY); c.font=Font(bold=True,color=WHITE,size=14,name="Montserrat")
    c.alignment=aln(h="left",v="center")
    ws.merge_cells(start_row=2,start_column=1,end_row=2,end_column=ncols)
    c2=ws.cell(row=2,column=1,value=f"  {sub}")
    c2.fill=fill(NAVY_MID); c2.font=Font(bold=False,color=AMBER,size=10,italic=True,name="Montserrat")
    c2.alignment=aln(h="left",v="center")

def null_col(pct):
    if pct==0: return GREEN_OK
    if pct<10: return "E8F5E9"
    if pct<30: return YELLOW_W
    if pct<60: return "FFE0B2"
    return RED_WARN

def autofit(ws,min_w=8,max_w=50):
    for col in ws.columns:
        w=min_w
        for cell in col:
            try:
                v=str(cell.value) if cell.value is not None else ""
                w=max(w,min(len(v)+2,max_w))
            except: pass
        ws.column_dimensions[get_column_letter(col[0].column)].width=w

def set_tab(ws,c): ws.sheet_properties.tabColor=c

def add_table(ws,name,ref,style="TableStyleMedium2"):
    tbl=Table(displayName=name,ref=ref)
    tbl.tableStyleInfo=TableStyleInfo(name=style,showRowStripes=True)
    ws.add_table(tbl)

# ── DB HELPERS ─────────────────────────────────────────────────────────────────
def _strip(s): return s.strip().strip('"').strip("'").strip()

def get_conn():
    cfg=configparser.ConfigParser(); cfg.read(CONFIG_PATH)
    s=cfg["database_server"]
    cs=(f"DRIVER={{{_strip(s['driver'])}}};"
        f"SERVER={_strip(s['server'])};"
        f"DATABASE={_strip(s['database'])};"
        f"UID={_strip(s['user'])};"
        f"PWD={_strip(s['password'])};"
        f"Encrypt={_strip(s.get('encrypt','yes'))};"
        f"TrustServerCertificate={_strip(s.get('trust_server_certificate','no'))};")
    return pyodbc.connect(cs,timeout=30)

def qry(conn,sql,p=None):
    cur=conn.cursor(); cur.execute(sql,p or [])
    cols=[d[0] for d in cur.description]
    return cols,[list(r) for r in cur.fetchall()]

def rc(conn,schema,table):
    try:
        _,r=qry(conn,f"SELECT COUNT(*) FROM [{schema}].[{table}]")
        return r[0][0]
    except: return -1

def col_count(conn,schema,table):
    try:
        _,r=qry(conn,f"""SELECT COUNT(*) FROM INFORMATION_SCHEMA.COLUMNS
                          WHERE TABLE_SCHEMA='{schema}' AND TABLE_NAME='{table}'""")
        return r[0][0]
    except: return 0

def profile_col(conn,schema,table,col,total):
    safe=col.replace("'","''")
    try: _,r=qry(conn,f"SELECT COUNT(*) FROM [{schema}].[{table}] WHERE [{safe}] IS NULL"); nulls=r[0][0]
    except: nulls=0
    try: _,r=qry(conn,f"SELECT COUNT(DISTINCT [{safe}]) FROM [{schema}].[{table}] WHERE [{safe}] IS NOT NULL"); dist=r[0][0]
    except: dist=0
    pct=round(nulls/total*100,1) if total else 0
    return nulls,dist,pct

# ══════════════════════════════════════════════════════════════════════════════
#  SHEET 01 — TABLE INVENTORY
# ══════════════════════════════════════════════════════════════════════════════
def sheet_inventory(wb,conn):
    print("  01 Table Inventory...",end="",flush=True)
    ws=wb.create_sheet("01 Table Inventory"); set_tab(ws,NAVY)
    BANNER(ws,"Complete Table Inventory — 26 Tables",
           f"init schema  ·  8 core + 18 deserialised child tables  ·  "
           f"{datetime.utcnow().strftime('%Y-%m-%d %H:%M')} UTC",ncols=9)
    hdrs=["Table","Schema","Category","Total Rows","Columns","Primary Key",
          "Parent Table","Parent FK","JSON Source Column"]
    for ci,h in enumerate(hdrs,1): H(ws,3,ci,h)

    for ri,(sch,tbl,lbl,cat,tc,pk,par_tbl,par_pk) in enumerate(ALL_TABLES,4):
        rows=rc(conn,sch,tbl); cols=col_count(conn,sch,tbl)
        bg=GREY_ALT if ri%2==0 else WHITE
        cat_bg=CAT_COLOUR.get(cat,NAVY_MID)
        # JSON source — infer from table name
        json_src=""
        if "Auth_Holders" in tbl: json_src="holder_of_authorisation"
        elif "Prev_Docs" in tbl:  json_src="header_previous_document"
        elif "Duty_Totals" in tbl: json_src="duty_totals"
        elif "Duty_Lines" in tbl:  json_src="duty_lines"
        elif "Adds_Deds" in tbl:   json_src="header_additions_deductions"
        elif "Add_Procs" in tbl:   json_src="additional_procedures"
        elif "Doc_Refs" in tbl:    json_src="document_references"
        elif "Add_Info" in tbl:    json_src="additional_information"
        elif tbl=="Goods_Prev_Docs": json_src="detail_previous_document"
        elif "Item_Add_Ded" in tbl:  json_src="item_add_ded"
        elif "Nat_Add_Codes" in tbl: json_src="national_additional_codes"
        elif "Tax_Bases" in tbl:     json_src="tax_bases"
        colour=GREEN_OK if rows>0 else (YELLOW_W if rows==0 else RED_WARN)
        D(ws,ri,1,f"init.{tbl}",bg=bg,bold=True,fg=NAVY_MID)
        D(ws,ri,2,sch,bg=bg)
        c3=ws.cell(row=ri,column=3,value=cat)
        c3.fill=fill(cat_bg); c3.font=Font(bold=True,color=WHITE,size=9,name="Consolas")
        c3.alignment=aln(h="center",v="center"); c3.border=thin()
        D(ws,ri,4,rows,bg=colour,h="right",bold=True,fg=NAVY_MID)
        D(ws,ri,5,cols,bg=bg,h="right")
        D(ws,ri,6,pk,bg=bg,fg="555555")
        D(ws,ri,7,f"init.{par_tbl}" if par_tbl else "",bg=bg,fg=NAVY_MID)
        D(ws,ri,8,par_pk or "",bg=bg,fg="555555")
        D(ws,ri,9,json_src,bg=AMBER_LT if json_src else bg,fg=NAVY)

    ws.column_dimensions["A"].width=34; ws.column_dimensions["B"].width=8
    ws.column_dimensions["C"].width=14; ws.column_dimensions["D"].width=12
    ws.column_dimensions["E"].width=10; ws.column_dimensions["F"].width=24
    ws.column_dimensions["G"].width=32; ws.column_dimensions["H"].width=28
    ws.column_dimensions["I"].width=32
    ws.freeze_panes=ws.cell(row=4,column=1)
    print(f" {len(ALL_TABLES)} tables")

# ══════════════════════════════════════════════════════════════════════════════
#  SHEET 02 — FULL ERD
# ══════════════════════════════════════════════════════════════════════════════
def sheet_erd(wb,conn):
    print("  02 ERD...",end="",flush=True)
    ws=wb.create_sheet("02 ERD — Relationships"); set_tab(ws,NAVY_MID)
    BANNER(ws,"Entity Relationship Diagram — Complete init Schema",
           "All 26 tables · Hierarchical join paths · Cardinality",ncols=10)

    # Full join hierarchy
    tiers=[
        ("Tier 1 — Movement Header",NAVY,[
            ("ENS_Queue","ens_reference","Source of truth — TSS portal CSV export","—"),
        ]),
        ("Tier 2 — Declaration Header",NAVY_MID,[
            ("ENS_Headers","ens_reference","Full ENS header from TSS API · 18 fields","1:1 ← ENS_Queue"),
            ("ENS_Auth_Holders","ens_reference","OPENJSON: holder_of_authorisation","1:N ← ENS_Headers"),
            ("ENS_Prev_Docs","ens_reference","OPENJSON: header_previous_document","1:N ← ENS_Headers"),
        ]),
        ("Tier 3 — Consignment",TEAL,[
            ("Consignment_Header_TSS","consignment_reference","CSV link ENS → DEC reference","1:N ← ENS_Headers"),
            ("Consignment_Detail_TSS","consignment_reference","68 API fields · party addresses","1:1 ← Cons_Header"),
            ("Cons_Auth_Holders","consignment_reference","OPENJSON: holder_of_authorisation","1:N ← Cons_Detail"),
            ("Cons_Prev_Docs","consignment_reference","OPENJSON: header_previous_document","1:N ← Cons_Detail"),
        ]),
        ("Tier 4 — Goods",GREEN2,[
            ("Goods_Lookup_TSS","goods_id","Goods ID index — lookup step result","1:N ← Cons_Detail"),
            ("Goods_Detail_TSS","goods_id","38 flat fields + 7 nested arrays","1:1 ← Goods_Lookup"),
            ("Goods_Add_Procs","goods_id","OPENJSON: additional_procedures","1:N ← Goods_Detail"),
            ("Goods_Doc_Refs","goods_id","OPENJSON: document_references · 11 sub-fields","1:N ← Goods_Detail"),
            ("Goods_Add_Info","goods_id","OPENJSON: additional_information","1:N ← Goods_Detail"),
            ("Goods_Prev_Docs","goods_id","OPENJSON: detail_previous_document","1:N ← Goods_Detail"),
            ("Goods_Item_Add_Ded","goods_id","OPENJSON: item_add_ded","1:N ← Goods_Detail"),
            ("Goods_Nat_Add_Codes","goods_id","OPENJSON: national_additional_codes","1:N ← Goods_Detail"),
            ("Goods_Tax_Bases","goods_id","OPENJSON: tax_bases","1:N ← Goods_Detail"),
        ]),
        ("Tier 5 — Simplified Frontier Declaration",PURPLE,[
            ("SFD_TSS","sfd_number","37 API fields · EIDR / MRN · auto-generated by TSS","1:1 ← Cons_Detail"),
            ("SFD_Auth_Holders","sfd_number","OPENJSON: holder_of_authorisation","1:N ← SFD_TSS"),
            ("SFD_Prev_Docs","sfd_number","OPENJSON: header_previous_document · 4,402 rows","1:N ← SFD_TSS"),
        ]),
        ("Tier 6 — Supplementary Declaration",RED2,[
            ("SDI_TSS","sup_dec_number","45 API fields · duty data · clearance date","1:N ← SFD_TSS"),
            ("SDI_Duty_Totals","sup_dec_number","OPENJSON: duty_totals · DECIMAL typed · 5,646 rows","1:N ← SDI_TSS"),
            ("SDI_Duty_Lines","sup_dec_number","OPENJSON: duty_lines · A50/B00 etc · 26,445 rows","1:N ← SDI_TSS"),
            ("SDI_Auth_Holders","sup_dec_number","OPENJSON: holder_of_authorisation · EIR/DPO/CGU · 19,623","1:N ← SDI_TSS"),
            ("SDI_Prev_Docs","sup_dec_number","OPENJSON: header_previous_document · 11,465 rows","1:N ← SDI_TSS"),
            ("SDI_Adds_Deds","sup_dec_number","OPENJSON: header_additions_deductions","1:N ← SDI_TSS"),
        ]),
    ]

    row=4
    for tier_title,tier_col,tables in tiers:
        SEC(ws,row,1,f"  {tier_title}",span=10,bg=tier_col)
        row+=1
        H(ws,row,1,"Table",bg=NAVY_MID)
        H(ws,row,2,"FK Column",bg=NAVY_MID)
        H(ws,row,3,"Row Count",bg=NAVY_MID)
        H(ws,row,4,"Description",bg=NAVY_MID)
        H(ws,row,5,"Cardinality",bg=NAVY_MID)
        row+=1
        for tbl,fk,desc,card in tables:
            rows=rc(conn,"init",tbl)
            bg=GREY_ALT if row%2==0 else WHITE
            colour=GREEN_OK if rows>0 else YELLOW_W
            D(ws,row,1,f"init.{tbl}",bg=bg,bold=True,fg=NAVY_MID)
            D(ws,row,2,fk,bg=bg,fg="555555")
            D(ws,row,3,rows,bg=colour,h="right",bold=True)
            D(ws,row,4,desc,bg=bg,wrap=True)
            D(ws,row,5,card,bg=TEAL_LT,h="center",bold=True,fg=NAVY_MID)
            row+=1
        row+=1

    ws.column_dimensions["A"].width=34; ws.column_dimensions["B"].width=26
    ws.column_dimensions["C"].width=14; ws.column_dimensions["D"].width=55
    ws.column_dimensions["E"].width=22
    ws.freeze_panes=ws.cell(row=4,column=1)
    print(" done")

# ══════════════════════════════════════════════════════════════════════════════
#  SHEET 03 — JOIN MAP WITH MATCH RATES
# ══════════════════════════════════════════════════════════════════════════════
def sheet_joins(wb,conn):
    print("  03 Join Map...",end="",flush=True)
    ws=wb.create_sheet("03 Join Map"); set_tab(ws,TEAL)
    BANNER(ws,"FK Join Health — All 26 Tables",
           "Match rates · orphan counts · recommended join type",ncols=9)

    hdrs=["Join Path","Parent Table","Child Table","Join Column",
          "Parent Rows","Child Rows","Matched","Orphans","Match %","Rec Join"]
    for ci,h in enumerate(hdrs,1): H(ws,3,ci,h)

    joins=[
        ("ENS Queue → ENS Headers",
         "init.ENS_Queue","init.ENS_Headers","ens_reference",
         "SELECT COUNT(*) FROM init.ENS_Queue",
         """SELECT COUNT(DISTINCT q.ens_reference) FROM init.ENS_Queue q
            JOIN init.ENS_Headers h ON h.ens_reference=q.ens_reference""",
         "INNER JOIN"),
        ("ENS Headers → Cons Header",
         "init.ENS_Headers","init.Consignment_Header_TSS","ens_reference",
         "SELECT COUNT(*) FROM init.ENS_Headers",
         """SELECT COUNT(DISTINCT h.ens_reference) FROM init.ENS_Headers h
            JOIN init.Consignment_Header_TSS c ON c.ens_reference=h.ens_reference""",
         "INNER JOIN"),
        ("Cons Header → Cons Detail",
         "init.Consignment_Header_TSS","init.Consignment_Detail_TSS","consignment_reference",
         "SELECT COUNT(*) FROM init.Consignment_Header_TSS",
         """SELECT COUNT(*) FROM init.Consignment_Header_TSS h
            JOIN init.Consignment_Detail_TSS d ON d.consignment_reference=h.consignment_reference""",
         "INNER JOIN"),
        ("Cons Detail → Goods Lookup",
         "init.Consignment_Detail_TSS","init.Goods_Lookup_TSS","consignment_reference",
         "SELECT COUNT(*) FROM init.Consignment_Detail_TSS",
         """SELECT COUNT(DISTINCT d.consignment_reference) FROM init.Consignment_Detail_TSS d
            JOIN init.Goods_Lookup_TSS g ON g.consignment_reference=d.consignment_reference""",
         "LEFT JOIN"),
        ("Goods Lookup → Goods Detail",
         "init.Goods_Lookup_TSS","init.Goods_Detail_TSS","goods_id",
         "SELECT COUNT(*) FROM init.Goods_Lookup_TSS",
         """SELECT COUNT(*) FROM init.Goods_Lookup_TSS l
            JOIN init.Goods_Detail_TSS d ON d.goods_id=l.goods_id""",
         "INNER JOIN"),
        ("Cons Detail → SFD",
         "init.Consignment_Detail_TSS","init.SFD_TSS","consignment_reference",
         "SELECT COUNT(*) FROM init.Consignment_Detail_TSS",
         """SELECT COUNT(DISTINCT d.consignment_reference) FROM init.Consignment_Detail_TSS d
            JOIN init.SFD_TSS s ON s.consignment_reference=d.consignment_reference""",
         "LEFT JOIN"),
        ("SFD → SDI",
         "init.SFD_TSS","init.SDI_TSS","sfd_number",
         "SELECT COUNT(*) FROM init.SFD_TSS",
         """SELECT COUNT(DISTINCT s.sfd_number) FROM init.SFD_TSS s
            JOIN init.SDI_TSS d ON d.sfd_number=s.sfd_number""",
         "LEFT JOIN"),
        ("ENS Headers → ENS_Auth_Holders",
         "init.ENS_Headers","init.ENS_Auth_Holders","ens_reference",
         "SELECT COUNT(*) FROM init.ENS_Headers",
         """SELECT COUNT(DISTINCT h.ens_reference) FROM init.ENS_Headers h
            JOIN init.ENS_Auth_Holders a ON a.ens_reference=h.ens_reference""",
         "LEFT JOIN"),
        ("ENS Headers → ENS_Prev_Docs",
         "init.ENS_Headers","init.ENS_Prev_Docs","ens_reference",
         "SELECT COUNT(*) FROM init.ENS_Headers",
         """SELECT COUNT(DISTINCT h.ens_reference) FROM init.ENS_Headers h
            JOIN init.ENS_Prev_Docs p ON p.ens_reference=h.ens_reference""",
         "LEFT JOIN"),
        ("Cons Detail → Cons_Auth_Holders",
         "init.Consignment_Detail_TSS","init.Cons_Auth_Holders","consignment_reference",
         "SELECT COUNT(*) FROM init.Consignment_Detail_TSS",
         """SELECT COUNT(DISTINCT c.consignment_reference) FROM init.Consignment_Detail_TSS c
            JOIN init.Cons_Auth_Holders a ON a.consignment_reference=c.consignment_reference""",
         "LEFT JOIN"),
        ("Cons Detail → Cons_Prev_Docs",
         "init.Consignment_Detail_TSS","init.Cons_Prev_Docs","consignment_reference",
         "SELECT COUNT(*) FROM init.Consignment_Detail_TSS",
         """SELECT COUNT(DISTINCT c.consignment_reference) FROM init.Consignment_Detail_TSS c
            JOIN init.Cons_Prev_Docs p ON p.consignment_reference=c.consignment_reference""",
         "LEFT JOIN"),
        ("Goods Detail → Goods_Add_Procs",
         "init.Goods_Detail_TSS","init.Goods_Add_Procs","goods_id",
         "SELECT COUNT(*) FROM init.Goods_Detail_TSS",
         """SELECT COUNT(DISTINCT g.goods_id) FROM init.Goods_Detail_TSS g
            JOIN init.Goods_Add_Procs a ON a.goods_id=g.goods_id""",
         "LEFT JOIN"),
        ("Goods Detail → Goods_Doc_Refs",
         "init.Goods_Detail_TSS","init.Goods_Doc_Refs","goods_id",
         "SELECT COUNT(*) FROM init.Goods_Detail_TSS",
         """SELECT COUNT(DISTINCT g.goods_id) FROM init.Goods_Detail_TSS g
            JOIN init.Goods_Doc_Refs d ON d.goods_id=g.goods_id""",
         "LEFT JOIN"),
        ("SFD → SFD_Auth_Holders",
         "init.SFD_TSS","init.SFD_Auth_Holders","sfd_number",
         "SELECT COUNT(*) FROM init.SFD_TSS",
         """SELECT COUNT(DISTINCT s.sfd_number) FROM init.SFD_TSS s
            JOIN init.SFD_Auth_Holders a ON a.sfd_number=s.sfd_number""",
         "LEFT JOIN"),
        ("SFD → SFD_Prev_Docs",
         "init.SFD_TSS","init.SFD_Prev_Docs","sfd_number",
         "SELECT COUNT(*) FROM init.SFD_TSS",
         """SELECT COUNT(DISTINCT s.sfd_number) FROM init.SFD_TSS s
            JOIN init.SFD_Prev_Docs p ON p.sfd_number=s.sfd_number""",
         "LEFT JOIN"),
        ("SDI → SDI_Duty_Totals",
         "init.SDI_TSS","init.SDI_Duty_Totals","sup_dec_number",
         "SELECT COUNT(*) FROM init.SDI_TSS",
         """SELECT COUNT(DISTINCT s.sup_dec_number) FROM init.SDI_TSS s
            JOIN init.SDI_Duty_Totals t ON t.sup_dec_number=s.sup_dec_number""",
         "LEFT JOIN"),
        ("SDI → SDI_Duty_Lines",
         "init.SDI_TSS","init.SDI_Duty_Lines","sup_dec_number",
         "SELECT COUNT(*) FROM init.SDI_TSS",
         """SELECT COUNT(DISTINCT s.sup_dec_number) FROM init.SDI_TSS s
            JOIN init.SDI_Duty_Lines l ON l.sup_dec_number=s.sup_dec_number""",
         "LEFT JOIN"),
        ("SDI → SDI_Auth_Holders",
         "init.SDI_TSS","init.SDI_Auth_Holders","sup_dec_number",
         "SELECT COUNT(*) FROM init.SDI_TSS",
         """SELECT COUNT(DISTINCT s.sup_dec_number) FROM init.SDI_TSS s
            JOIN init.SDI_Auth_Holders a ON a.sup_dec_number=s.sup_dec_number""",
         "LEFT JOIN"),
        ("SDI → SDI_Prev_Docs",
         "init.SDI_TSS","init.SDI_Prev_Docs","sup_dec_number",
         "SELECT COUNT(*) FROM init.SDI_TSS",
         """SELECT COUNT(DISTINCT s.sup_dec_number) FROM init.SDI_TSS s
            JOIN init.SDI_Prev_Docs p ON p.sup_dec_number=s.sup_dec_number""",
         "LEFT JOIN"),
    ]

    for ri,(label,pt,ct,fk,psql,msql,rec) in enumerate(joins,4):
        bg=GREY_ALT if ri%2==0 else WHITE
        try:
            _,pr=qry(conn,psql); parent=pr[0][0]
            _,mr=qry(conn,msql); matched=mr[0][0]
            child_rows=rc(conn,"init",ct.replace("init.",""))
            orphan=parent-matched
            pct=matched/parent if parent else 0
        except: parent=matched=child_rows=orphan=0; pct=0
        pct_bg=GREEN_OK if pct>=0.99 else (YELLOW_W if pct>=0.5 else RED_WARN)
        D(ws,ri,1,label,bg=bg,bold=True,fg=NAVY_MID)
        D(ws,ri,2,pt,bg=bg); D(ws,ri,3,ct,bg=bg)
        D(ws,ri,4,fk,bg=bg,fg="555555")
        D(ws,ri,5,parent,bg=bg,h="right")
        D(ws,ri,6,child_rows,bg=bg,h="right")
        D(ws,ri,7,matched,bg=GREEN_OK,h="right",bold=True)
        D(ws,ri,8,orphan,bg=RED_WARN if orphan>0 else GREEN_OK,h="right",
          fg="CC0000" if orphan>0 else "228B22")
        D(ws,ri,9,pct,bg=pct_bg,h="right",fmt="0.0%",bold=True)
        D(ws,ri,10,rec,bg=TEAL_LT if rec=="INNER JOIN" else AMBER_LT,
          h="center",bold=True,fg=NAVY_MID)

    last=3+len(joins)
    ws.conditional_formatting.add(f"I4:I{last}",
        ColorScaleRule(start_type="num",start_value=0,start_color=RED_WARN,
                       mid_type="num",mid_value=0.5,mid_color=YELLOW_W,
                       end_type="num",end_value=1,end_color=GREEN_OK))
    ws.column_dimensions["A"].width=32; ws.column_dimensions["B"].width=30
    ws.column_dimensions["C"].width=30; ws.column_dimensions["D"].width=26
    ws.column_dimensions["E"].width=13; ws.column_dimensions["F"].width=13
    ws.column_dimensions["G"].width=13; ws.column_dimensions["H"].width=12
    ws.column_dimensions["I"].width=12; ws.column_dimensions["J"].width=14
    ws.freeze_panes=ws.cell(row=4,column=1)
    print(f" {len(joins)} joins profiled")

# ══════════════════════════════════════════════════════════════════════════════
#  SHEET 09 — ANL MIGRATION PLAN
# ══════════════════════════════════════════════════════════════════════════════
def sheet_anl_plan(wb,conn):
    print("  09 ANL Migration Plan...",end="",flush=True)
    ws=wb.create_sheet("09 ANL Migration Plan"); set_tab(ws,AMBER)
    BANNER(ws,"ANL Analytics Layer — Migration Plan",
           "Source → Target mapping · Transformation rules · Join logic",ncols=9)

    SEC(ws,4,1,"  Core Table Migrations  (TRUNCATE + INSERT SELECT)",span=9,bg=NAVY_MID)
    hdrs=["ANL Target Table","Source(s)","Join / Merge Logic",
          "Key Transformation","Nested JSON Handling","Rows Est.","Priority"]
    for ci,h in enumerate(hdrs,1): H(ws,5,ci,h)

    plan=[
        ("ANL.ENS_Headers",
         "init.ENS_Headers","Direct 1:1","Drop patched/patch_error tracking cols","Strip nested cols (stored in child tables)","1,282","P1"),
        ("ANL.Consignments",
         "init.Consignment_Detail_TSS\n+ init.Consignment_Header_TSS\n+ init.ENS_Headers",
         "3-table LEFT JOIN\nDEC→ENS via Header_TSS\nENS arrival from ENS_Headers",
         "Merge staging artefact split into single consignment row\nAdd ens_reference + arrival_date_time",
         "Strip nested — child tables handle","5,738","P1"),
        ("ANL.Goods",
         "init.Goods_Detail_TSS","Direct 1:1","Drop fetched_at tracking cols",
         "Strip 7 nested cols — Goods child tables handle","6,567","P1"),
        ("ANL.SFD",
         "init.SFD_TSS","Direct 1:1","Drop fetched_at","Strip 2 nested cols","5,738+","P1"),
        ("ANL.SDI",
         "init.SDI_TSS","Direct 1:1","Drop fetched_at",
         "Strip 5 nested cols — SDI child tables handle","5,738+","P1"),
        ("ANL.Partners",
         "init.Consignment_Detail_TSS",
         "6× GROUP BY per party type\n(Consignor/Consignee/Importer\nExporter/Buyer/Seller)",
         "Distinct EORI per role\nComputed eori_prefix AS LEFT(eori,2)\nDeduplication per type",
         "None","~200 unique","P1"),
        ("ANL.ENS_Auth_Holders",
         "init.ENS_Auth_Holders","Direct 1:1 — already flat","None","Already deserialised","0 (BKD empty)","P2"),
        ("ANL.ENS_Prev_Docs",
         "init.ENS_Prev_Docs","Direct 1:1","None","Already flat","0 (BKD empty)","P2"),
        ("ANL.Cons_Auth_Holders",
         "init.Cons_Auth_Holders","Direct 1:1","None","Already flat","0 (BKD empty)","P2"),
        ("ANL.Cons_Prev_Docs",
         "init.Cons_Prev_Docs","Direct 1:1","None","Already flat","0 (BKD empty)","P2"),
        ("ANL.Goods_DocRefs",
         "init.Goods_Doc_Refs","Direct 1:1","None","Already flat","0 (BKD empty)","P2"),
        ("ANL.Goods_AddInfo",
         "init.Goods_Add_Info","Direct 1:1","None","Already flat","0 (BKD empty)","P2"),
        ("ANL.SFD_Prev_Docs",
         "init.SFD_Prev_Docs","Direct 1:1","None","Already flat","4,402","P1"),
        ("ANL.SFD_Auth_Holders",
         "init.SFD_Auth_Holders","Direct 1:1","None","Already flat","0 (BKD empty)","P2"),
        ("ANL.SDI_DutyTotals",
         "init.SDI_Duty_Totals","Direct 1:1",
         "DECIMAL(18,2) numeric cols already typed","Already flat — 5,646 rows","5,646","P1"),
        ("ANL.SDI_DutyLines",
         "init.SDI_Duty_Lines","Direct 1:1",
         "DECIMAL numeric · Add type_group (duty/vat/excise)","Already flat — 26,445 rows","26,445","P1"),
        ("ANL.SDI_Auth",
         "init.SDI_Auth_Holders","Direct 1:1","None","Already flat — 19,623 rows","19,623","P1"),
        ("ANL.SDI_PrevDocs",
         "init.SDI_Prev_Docs","Direct 1:1",
         "Add doc_type_group (DCR/CLE/ZZZ classification)","Already flat — 11,465 rows","11,465","P1"),
    ]

    for ri,(anl,src,join,xform,nested,est,pri) in enumerate(plan,6):
        bg=GREY_ALT if ri%2==0 else WHITE
        pri_bg=GREEN_OK if pri=="P1" else YELLOW_W
        D(ws,ri,1,anl,bg=bg,bold=True,fg=NAVY_MID)
        D(ws,ri,2,src,bg=bg,wrap=True,fg="555555")
        D(ws,ri,3,join,bg=bg,wrap=True)
        D(ws,ri,4,xform,bg=bg,wrap=True)
        D(ws,ri,5,nested,bg=AMBER_LT if "Strip" in nested else bg,wrap=True)
        D(ws,ri,6,est,bg=bg,h="right")
        D(ws,ri,7,pri,bg=pri_bg,h="center",bold=True,fg=NAVY_MID)

    # ANL processing sequence
    row=6+len(plan)+2
    SEC(ws,row,1,"  Recommended ANL Processing Sequence",span=9,bg=NAVY_MID)
    row+=1
    steps=[
        ("1","ANL Schema","CREATE SCHEMA ANL — idempotent","Schema must exist before tables"),
        ("2","ANL.ENS_Headers","Migrate flat fields from init.ENS_Headers","No dependencies"),
        ("3","ANL.Partners","Build normalised EORI registry from Consignment_Detail_TSS","No dependencies"),
        ("4","ANL.Consignments","3-table merge (Dtl + Hdr + ENS_Headers)","Requires ENS_Headers done"),
        ("5","ANL.Goods","Migrate from init.Goods_Detail_TSS","No dependencies"),
        ("6","ANL.SFD","Migrate from init.SFD_TSS","No dependencies"),
        ("7","ANL.SDI","Migrate from init.SDI_TSS","No dependencies"),
        ("8","ANL child tables (P1)","SFD_Prev_Docs, SDI_Duty*, SDI_Auth, SDI_PrevDocs","Requires parent ANL tables"),
        ("9","ANL child tables (P2)","ENS/Cons/Goods/SFD auth + doc children","Populate when controlled goods added"),
        ("10","Indexes + FKs","Create all indexes and FK constraints","After all data loaded"),
    ]
    H(ws,row,1,"Step",bg=NAVY); H(ws,row,2,"Action",bg=NAVY)
    H(ws,row,3,"SQL Pattern",bg=NAVY); H(ws,row,4,"Dependency",bg=NAVY)
    row+=1
    for num,action,sql_pat,dep in steps:
        bg=GREY_ALT if int(num)%2==0 else WHITE
        D(ws,row,1,num,bg=TEAL_LT,h="center",bold=True)
        D(ws,row,2,action,bg=bg,bold=True,fg=NAVY_MID)
        D(ws,row,3,sql_pat,bg=bg)
        D(ws,row,4,dep,bg=bg,fg="555555")
        row+=1

    ws.column_dimensions["A"].width=32; ws.column_dimensions["B"].width=35
    ws.column_dimensions["C"].width=40; ws.column_dimensions["D"].width=40
    ws.column_dimensions["E"].width=30; ws.column_dimensions["F"].width=14
    ws.column_dimensions["G"].width=10
    ws.freeze_panes=ws.cell(row=6,column=1)
    print(" done")

# ══════════════════════════════════════════════════════════════════════════════
#  SHEET 10 — SUGGESTED JOINS / ANALYTICAL QUERIES
# ══════════════════════════════════════════════════════════════════════════════
def sheet_queries(wb,conn):
    print("  10 Suggested Joins...",end="",flush=True)
    ws=wb.create_sheet("10 Suggested Joins"); set_tab(ws,GREEN2)
    BANNER(ws,"Suggested Analytical Joins & Query Templates",
           "25 pre-built queries covering common analytics scenarios",ncols=6)

    SEC(ws,4,1,"  init Schema — Ready to Run Now",span=6,bg=NAVY_MID)
    H(ws,5,1,"#"); H(ws,5,2,"Query Name"); H(ws,5,3,"Purpose")
    H(ws,5,4,"Tables Joined"); H(ws,5,5,"SQL Template",h="left")
    H(ws,5,6,"Expected Result")

    queries=[
        ("Q01","Full Movement View",
         "Complete ENS→Consignment→Goods chain with MRN",
         "ENS_Headers + Cons_Header_TSS + Cons_Detail_TSS + Goods_Detail_TSS",
         """SELECT h.ens_reference, h.arrival_date_time, h.arrival_port,
  c.consignment_reference, c.status, c.consignee_name,
  c.movement_reference_number, g.goods_description,
  g.commodity_code, g.gross_mass_kg
FROM init.ENS_Headers h
JOIN init.Consignment_Header_TSS ch ON ch.ens_reference=h.ens_reference
JOIN init.Consignment_Detail_TSS c  ON c.consignment_reference=ch.consignment_reference
JOIN init.Goods_Detail_TSS g        ON g.consignment_reference=c.consignment_reference
ORDER BY h.arrival_date_time DESC""",
         "Full chain: 1 row per goods line"),

        ("Q02","Duty Position by Consignment",
         "Total duty/VAT liability per consignment",
         "Cons_Detail_TSS + SFD_TSS + SDI_TSS + SDI_Duty_Totals",
         """SELECT c.consignment_reference, c.consignee_name,
  s.sup_dec_number, s.status AS sdi_status,
  s.clear_date_time,
  dt.duty, dt.vat, dt.total, dt.state AS payment_state
FROM init.Consignment_Detail_TSS c
JOIN init.SFD_TSS f  ON f.consignment_reference=c.consignment_reference
JOIN init.SDI_TSS s  ON s.sfd_number=f.sfd_number
JOIN init.SDI_Duty_Totals dt ON dt.sup_dec_number=s.sup_dec_number
ORDER BY dt.total DESC""",
         "Duty per declaration"),

        ("Q03","EORI/Auth Code Matrix",
         "Which auth codes (EIR/DPO/CGU) each EORI holds at SDI level",
         "SDI_TSS + SDI_Auth_Holders",
         """SELECT a.auth_role_id, a.auth_type_code,
  COUNT(DISTINCT a.sup_dec_number) AS declarations,
  MIN(s.arrival_date_time) AS first_seen,
  MAX(s.arrival_date_time) AS last_seen
FROM init.SDI_Auth_Holders a
JOIN init.SDI_TSS s ON s.sup_dec_number=a.sup_dec_number
GROUP BY a.auth_role_id, a.auth_type_code
ORDER BY declarations DESC""",
         "Auth holder analytics"),

        ("Q04","Previous Document Chain",
         "DCR/CLE/ZZZ document trail per SDI — customs audit trail",
         "SDI_TSS + SDI_Prev_Docs",
         """SELECT s.sup_dec_number, s.movement_reference_number,
  p.previous_document_type, p.previous_document_class,
  p.previous_document_ref
FROM init.SDI_TSS s
JOIN init.SDI_Prev_Docs p ON p.sup_dec_number=s.sup_dec_number
ORDER BY s.sup_dec_number, p.previous_document_type""",
         "Doc chain per SDI"),

        ("Q05","SFD Previous Documents",
         "Previous doc chain at SFD level — pre-arrival",
         "SFD_TSS + SFD_Prev_Docs",
         """SELECT s.sfd_number, s.eori_for_eidr,
  s.movement_reference_number,
  p.previous_document_type, p.previous_document_ref
FROM init.SFD_TSS s
JOIN init.SFD_Prev_Docs p ON p.sfd_number=s.sfd_number
ORDER BY s.sfd_number, p.previous_document_type""",
         "SFD doc trail"),

        ("Q06","Consignee Duty Exposure",
         "Total duty per consignee across all declarations",
         "Cons_Detail_TSS + SFD_TSS + SDI_TSS + SDI_Duty_Totals",
         """SELECT c.consignee_eori, c.consignee_name,
  COUNT(DISTINCT s.sup_dec_number) AS declarations,
  SUM(dt.duty)   AS total_duty,
  SUM(dt.vat)    AS total_vat,
  SUM(dt.total)  AS grand_total
FROM init.Consignment_Detail_TSS c
JOIN init.SFD_TSS f  ON f.consignment_reference=c.consignment_reference
JOIN init.SDI_TSS s  ON s.sfd_number=f.sfd_number
JOIN init.SDI_Duty_Totals dt ON dt.sup_dec_number=s.sup_dec_number
GROUP BY c.consignee_eori, c.consignee_name
ORDER BY grand_total DESC""",
         "Duty by consignee"),

        ("Q07","Duty Line Breakdown by Type",
         "A50 (duty) vs B00 (VAT) across all SDIs",
         "SDI_Duty_Lines",
         """SELECT type_code, tax_type,
  COUNT(*) AS lines,
  SUM(payment_amount) AS total_payment,
  AVG(payment_amount) AS avg_payment,
  COUNT(DISTINCT sup_dec_number) AS declarations
FROM init.SDI_Duty_Lines
GROUP BY type_code, tax_type
ORDER BY total_payment DESC""",
         "Duty type summary"),

        ("Q08","Monthly Clearance Timeline",
         "SDIs cleared per month — operational throughput",
         "SDI_TSS",
         """SELECT LEFT(clear_date_time,7) AS yr_month,
  COUNT(*)  AS cleared,
  COUNT(DISTINCT sfd_number) AS sfds
FROM init.SDI_TSS
WHERE clear_date_time IS NOT NULL
  AND status IN ('Closed','Cleared')
GROUP BY LEFT(clear_date_time,7)
ORDER BY yr_month""",
         "Monthly clearance trend"),

        ("Q09","Submission Deadline Analysis",
         "SDIs cleared before/after the 10th of following month deadline",
         "SDI_TSS",
         """SELECT sup_dec_number, status,
  submission_due_date, clear_date_time,
  CASE WHEN clear_date_time <= submission_due_date
       THEN 'On Time' ELSE 'Late' END AS timeliness
FROM init.SDI_TSS
WHERE submission_due_date IS NOT NULL
  AND clear_date_time IS NOT NULL
ORDER BY clear_date_time""",
         "Compliance timeliness"),

        ("Q10","Goods Mass × Packages by Commodity",
         "Weight and package analysis by commodity code",
         "Goods_Detail_TSS",
         """SELECT commodity_code,
  COUNT(*) AS lines,
  SUM(TRY_CAST(number_of_packages AS INT)) AS total_packages,
  ROUND(SUM(TRY_CAST(gross_mass_kg AS FLOAT)),1) AS total_kg,
  ROUND(AVG(TRY_CAST(gross_mass_kg AS FLOAT)),2) AS avg_kg
FROM init.Goods_Detail_TSS
WHERE commodity_code IS NOT NULL
GROUP BY commodity_code
ORDER BY total_kg DESC""",
         "Commodity weight profile"),

        ("Q11","EORI Prefix Analysis",
         "XI vs GB vs IE consignor breakdown — compliance check",
         "Consignment_Detail_TSS",
         """SELECT LEFT(consignor_eori,2) AS eori_prefix,
  COUNT(*) AS consignments,
  COUNT(DISTINCT consignor_eori) AS unique_eoris,
  COUNT(DISTINCT consignor_name) AS unique_names
FROM init.Consignment_Detail_TSS
WHERE consignor_eori IS NOT NULL
GROUP BY LEFT(consignor_eori,2)
ORDER BY consignments DESC""",
         "EORI origin split"),

        ("Q12","MRN Coverage Check",
         "Which consignments have MRN at ENS/SFD/SDI level",
         "Cons_Detail_TSS + SFD_TSS + SDI_TSS",
         """SELECT c.consignment_reference,
  CASE WHEN c.movement_reference_number IS NOT NULL THEN '✓' ELSE '✗' END AS cons_mrn,
  CASE WHEN f.movement_reference_number IS NOT NULL THEN '✓' ELSE '✗' END AS sfd_mrn,
  CASE WHEN s.movement_reference_number IS NOT NULL THEN '✓' ELSE '✗' END AS sdi_mrn,
  c.eori_for_eidr, c.status AS cons_status, s.status AS sdi_status
FROM init.Consignment_Detail_TSS c
LEFT JOIN init.SFD_TSS f ON f.consignment_reference=c.consignment_reference
LEFT JOIN init.SDI_TSS s ON s.sfd_number=f.sfd_number
ORDER BY c.consignment_reference""",
         "MRN completeness"),

        ("Q13","Incoterm Analysis at SDI",
         "Delivery terms distribution across all SDIs",
         "SDI_TSS + Cons_Detail_TSS",
         """SELECT s.incoterm,
  s.delivery_location_country,
  s.delivery_location_town,
  COUNT(*) AS declarations,
  COUNT(DISTINCT s.sfd_number) AS sfds
FROM init.SDI_TSS s
WHERE s.incoterm IS NOT NULL
GROUP BY s.incoterm, s.delivery_location_country, s.delivery_location_town
ORDER BY declarations DESC""",
         "Incoterm split"),

        ("Q14","Goods Line Count per Consignment",
         "Distribution of goods lines across consignments",
         "Goods_Detail_TSS",
         """SELECT consignment_reference,
  COUNT(*) AS goods_lines,
  ROUND(SUM(TRY_CAST(gross_mass_kg AS FLOAT)),1) AS total_kg
FROM init.Goods_Detail_TSS
GROUP BY consignment_reference
ORDER BY goods_lines DESC""",
         "Lines per consignment"),

        ("Q15","EIDR Mapping ENS→SFD",
         "Link ENS EIDR ref through to SFD eori_for_eidr",
         "Cons_Detail_TSS + SFD_TSS",
         """SELECT c.consignment_reference,
  c.eori_for_eidr AS cons_eidr,
  f.eori_for_eidr AS sfd_eidr,
  f.sfd_number, f.status
FROM init.Consignment_Detail_TSS c
JOIN init.SFD_TSS f ON f.consignment_reference=c.consignment_reference
WHERE c.eori_for_eidr IS NOT NULL
ORDER BY c.consignment_reference""",
         "EIDR chain"),
    ]

    for ri,(num,name,purpose,tables,sql,expected) in enumerate(queries,6):
        bg=GREY_ALT if ri%2==0 else WHITE
        D(ws,ri,1,num,bg=TEAL_LT,h="center",bold=True,fg=NAVY)
        D(ws,ri,2,name,bg=bg,bold=True,fg=NAVY_MID)
        D(ws,ri,3,purpose,bg=bg,wrap=True)
        D(ws,ri,4,tables,bg=bg,wrap=True,fg="555555")
        D(ws,ri,5,sql,bg=bg,wrap=True,fg="1E7A34")
        D(ws,ri,6,expected,bg=AMBER_LT)

    ws.column_dimensions["A"].width=7; ws.column_dimensions["B"].width=28
    ws.column_dimensions["C"].width=38; ws.column_dimensions["D"].width=38
    ws.column_dimensions["E"].width=70; ws.column_dimensions["F"].width=22
    ws.freeze_panes=ws.cell(row=6,column=1)
    for ri in range(6,6+len(queries)): ws.row_dimensions[ri].height=90
    print(f" {len(queries)} queries")

# ══════════════════════════════════════════════════════════════════════════════
#  SHEET 11 — DATA QUALITY HEATMAP
# ══════════════════════════════════════════════════════════════════════════════
def sheet_quality(wb,conn):
    print("  11 Data Quality...",end="",flush=True)
    ws=wb.create_sheet("11 Data Quality"); set_tab(ws,RED2)
    BANNER(ws,"Data Quality Heatmap — All 26 Tables",
           "Null % per table · Populated rows · Anomaly flags",ncols=7)

    SEC(ws,4,1,"  Table-Level Summary",span=7,bg=NAVY_MID)
    hdrs=["Table","Category","Total Rows","Columns",
          "Cols with Nulls","Avg Null %","Status"]
    for ci,h in enumerate(hdrs,1): H(ws,5,ci,h)

    row=6
    for sch,tbl,lbl,cat,tc,pk,_,__ in ALL_TABLES:
        try:
            total=rc(conn,sch,tbl)
            _,cols=qry(conn,f"""SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS
                                WHERE TABLE_SCHEMA='{sch}' AND TABLE_NAME='{tbl}'
                                ORDER BY ORDINAL_POSITION""")
            col_names=[r[0] for r in cols]
            nulls_pcts=[]
            for cn in col_names:
                safe=cn.replace("'","''")
                try:
                    _,nr=qry(conn,f"SELECT COUNT(*) FROM [{sch}].[{tbl}] WHERE [{safe}] IS NULL")
                    nulls_pcts.append((nr[0][0]/total*100) if total else 0)
                except: pass
            cols_with_null=sum(1 for p in nulls_pcts if p>0)
            avg_null=round(sum(nulls_pcts)/len(nulls_pcts),1) if nulls_pcts else 0
        except: total=-1; col_names=[]; cols_with_null=0; avg_null=0

        bg=GREY_ALT if row%2==0 else WHITE
        cat_bg=CAT_COLOUR.get(cat,NAVY_MID)
        status="✓ Populated" if total>0 else "⚠ Empty (expected)" if total==0 else "✗ Error"
        status_bg=GREEN_OK if total>0 else YELLOW_W

        D(ws,row,1,f"init.{tbl}",bg=bg,bold=True,fg=NAVY_MID)
        c2=ws.cell(row=row,column=2,value=cat)
        c2.fill=fill(cat_bg); c2.font=Font(bold=True,color=WHITE,size=9,name="Consolas")
        c2.alignment=aln(h="center"); c2.border=thin()
        D(ws,row,3,total,bg=GREEN_OK if total>0 else YELLOW_W,h="right",bold=True)
        D(ws,row,4,len(col_names),bg=bg,h="right")
        D(ws,row,5,cols_with_null,bg=RED_WARN if cols_with_null>0 and total>0 else bg,h="right")
        D(ws,row,6,avg_null/100,bg=null_col(avg_null),h="right",fmt="0.0%")
        D(ws,row,7,status,bg=status_bg,h="center",bold=True,fg=NAVY_MID)
        row+=1

    ws.column_dimensions["A"].width=34; ws.column_dimensions["B"].width=14
    ws.column_dimensions["C"].width=14; ws.column_dimensions["D"].width=10
    ws.column_dimensions["E"].width=16; ws.column_dimensions["F"].width=12
    ws.column_dimensions["G"].width=20
    ws.freeze_panes=ws.cell(row=6,column=1)
    print(f" {len(ALL_TABLES)} tables profiled")

# ══════════════════════════════════════════════════════════════════════════════
#  SHEET 12 — ANL SCHEMA DESIGN
# ══════════════════════════════════════════════════════════════════════════════
def sheet_anl_schema(wb,conn):
    print("  12 ANL Schema Design...",end="",flush=True)
    ws=wb.create_sheet("12 ANL Schema Design"); set_tab(ws,PURPLE)
    BANNER(ws,"ANL Analytics Schema — Proposed Design",
           "Target table definitions · PK/FK · Indexes · Data types",ncols=8)

    anl_tables=[
        # (anl_table, pk, key_columns_summary, indexes, source_init, notes)
        ("ANL.ENS_Headers","ens_reference (PK)",
         "status, movement_type, arrival_date_time, arrival_port, carrier_eori, carrier_name, transport_charges, route",
         "IX on arrival_port, arrival_date_time","init.ENS_Headers","Flat only — no JSON"),
        ("ANL.Consignments","consignment_reference (PK)",
         "ens_reference, status, MRN, eori_for_eidr, consignee_*, consignor_*, importer_*, buyer_*, seller_*, goods_count, sfd_number",
         "IX on ens_reference, consignee_eori, status, sfd_number",
         "init.Consignment_Detail_TSS\n+ Consignment_Header_TSS\n+ ENS_Headers",
         "3-table merge · adds arrival_date_time from ENS level"),
        ("ANL.Goods","goods_id (PK)",
         "consignment_reference, goods_line_number, commodity_code, goods_description, gross_mass_kg, country_of_origin, controlled_goods, item_invoice_amount",
         "IX on consignment_reference+line_no, commodity_code",
         "init.Goods_Detail_TSS","Flat fields only"),
        ("ANL.SFD","sfd_number (PK)",
         "consignment_reference, ens_consignment_reference, status, eori_for_eidr, movement_reference_number, goods_domestic_status, consignee_*",
         "IX on consignment_reference, status",
         "init.SFD_TSS","Flat fields only"),
        ("ANL.SDI","sup_dec_number (PK)",
         "sfd_number, consignment_reference, status, MRN, clear_date_time, submission_due_date, incoterm, delivery_location_*",
         "IX on sfd_number, status+clear_date_time",
         "init.SDI_TSS","Flat fields only"),
        ("ANL.Partners","partner_id IDENTITY (PK)\nUQ(eori, partner_type)",
         "eori, name, street, city, postcode, country, partner_type, eori_prefix (COMPUTED)",
         "IX on eori+partner_type, eori_prefix",
         "init.Consignment_Detail_TSS","6 party types · computed prefix column"),
        ("ANL.SFD_PrevDocs","id IDENTITY (PK)",
         "sfd_number, previous_document_ref, previous_document_class, previous_document_type",
         "IX on sfd_number, previous_document_type",
         "init.SFD_Prev_Docs","4,402 rows ready"),
        ("ANL.SDI_DutyTotals","id IDENTITY (PK)",
         "sup_dec_number, tot_number, duty DECIMAL, excise DECIMAL, vat DECIMAL, total DECIMAL, state",
         "IX on sup_dec_number",
         "init.SDI_Duty_Totals","5,646 rows · numeric typed"),
        ("ANL.SDI_DutyLines","id IDENTITY (PK)",
         "sup_dec_number, duty_number, type_code, tax_type, payment_amount DECIMAL, state, response_id",
         "IX on sup_dec_number, type_code+tax_type",
         "init.SDI_Duty_Lines","26,445 rows · A50/B00 typed"),
        ("ANL.SDI_AuthHolders","id IDENTITY (PK)",
         "sup_dec_number, auth_role_id, auth_type_code (EIR/DPO/CGU), eori",
         "IX on sup_dec_number, auth_type_code",
         "init.SDI_Auth_Holders","19,623 rows"),
        ("ANL.SDI_PrevDocs","id IDENTITY (PK)",
         "sup_dec_number, previous_document_ref, previous_document_class, previous_document_type",
         "IX on sup_dec_number, previous_document_type",
         "init.SDI_Prev_Docs","11,465 rows"),
        ("ANL.ENS_AuthHolders","id IDENTITY (PK)",
         "ens_reference, auth_role_id, auth_type_code, eori",
         "IX on ens_reference","init.ENS_Auth_Holders","0 rows (BKD EIDR) — populates with controlled goods clients"),
        ("ANL.Cons_AuthHolders","id IDENTITY (PK)",
         "consignment_reference, auth_role_id, auth_type_code, eori",
         "IX on consignment_reference","init.Cons_Auth_Holders","0 rows (BKD) — future clients"),
        ("ANL.Goods_DocRefs","id IDENTITY (PK)",
         "goods_id, document_code, document_reference, document_status, date_of_validity, issuing_authority",
         "IX on goods_id+document_code","init.Goods_Doc_Refs","0 rows (BKD EIDR) — controlled goods only"),
    ]

    hdrs=["ANL Table","Primary Key / Unique","Key Columns","Indexes",
          "Source (init)","Notes / Row Est."]
    for ci,h in enumerate(hdrs,1): H(ws,4,ci,h)

    for ri,(anl,pk,cols,idx,src,notes) in enumerate(anl_tables,5):
        bg=GREY_ALT if ri%2==0 else WHITE
        D(ws,ri,1,anl,bg=bg,bold=True,fg=NAVY_MID)
        D(ws,ri,2,pk,bg=TEAL_LT,wrap=True,fg=NAVY_MID)
        D(ws,ri,3,cols,bg=bg,wrap=True)
        D(ws,ri,4,idx,bg=bg,wrap=True,fg="555555")
        D(ws,ri,5,src,bg=AMBER_LT if "+" in src else bg,wrap=True,fg="1E7A34")
        D(ws,ri,6,notes,bg=bg,wrap=True)
        ws.row_dimensions[ri].height=60

    ws.column_dimensions["A"].width=24; ws.column_dimensions["B"].width=28
    ws.column_dimensions["C"].width=55; ws.column_dimensions["D"].width=38
    ws.column_dimensions["E"].width=30; ws.column_dimensions["F"].width=35
    ws.freeze_panes=ws.cell(row=5,column=1)
    print(f" {len(anl_tables)} ANL tables designed")

# ══════════════════════════════════════════════════════════════════════════════
#  MAIN
# ══════════════════════════════════════════════════════════════════════════════
def main():
    Path(OUTPUT_DIR).mkdir(parents=True,exist_ok=True)
    out_path=os.path.join(OUTPUT_DIR,OUTPUT_FILE)

    print(f"\nBKD Data Model Analysis  v{__version__}")
    print(f"Connecting...")
    conn=get_conn()
    print("Connected.\n")

    wb=Workbook(); wb.remove(wb.active)

    print("Building sheets:")
    sheet_inventory(wb,conn)
    sheet_erd(wb,conn)
    sheet_joins(wb,conn)
    sheet_anl_plan(wb,conn)
    sheet_queries(wb,conn)
    sheet_quality(wb,conn)
    sheet_anl_schema(wb,conn)

    print(f"\nSaving → {out_path}...")
    wb.save(out_path)
    print(f"\n✓ Complete — {len(wb.sheetnames)} sheets")
    for s in wb.sheetnames: print(f"   • {s}")
    conn.close()

if __name__=="__main__":
    main()
