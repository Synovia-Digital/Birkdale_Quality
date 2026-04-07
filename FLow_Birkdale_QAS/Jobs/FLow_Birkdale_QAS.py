"""
BKD_DataModel_Analyser.py
==========================
Connects to Fusion_Flow_Birkdale, profiles every schema / table / column,
maps FK relationships, and writes two outputs to D:\\BKD_Data_Model\\

  BKD_DataModel_YYYYMMDD_HHMM.json    — full structural model
  BKD_DataModel_YYYYMMDD_HHMM.xlsx    — 8-tab analysis workbook

    Tab 1  · Overview          table inventory, row/col counts, schema map
    Tab 2  · Relationships     every FK link, parent→child, column level
    Tab 3  · Column Profile    all columns: type, nulls, distinct, min, max
    Tab 4  · Null Analysis     sorted by null %, RAG-flagged, filterable
    Tab 5  · Cardinality       distinct-value analysis, key candidates
    Tab 6  · Data Quality      per-table quality score (completeness, etc.)
    Tab 7  · Top Values        top-5 most-frequent values per column
    Tab 8  · TSS Reference     CV_ table catalogue with full code listings

Usage
-----
    python BKD_DataModel_Analyser.py
"""

import os, sys, json, time, pyodbc
from datetime import datetime
from collections import defaultdict
from openpyxl import Workbook
from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
from openpyxl.utils import get_column_letter
from openpyxl.formatting.rule import ColorScaleRule, CellIsRule
from openpyxl.styles import PatternFill as PF

# ── Connection ────────────────────────────────────────────────────────────────
SERVER   = "futureworks-sdi-db.database.windows.net"
USER     = "SynFW_DB"
PASSWORD = "Futur3w0rks"
DRIVER   = "ODBC Driver 17 for SQL Server"
DATABASE = "Fusion_Flow_Birkdale"

OUTPUT_DIR = r"D:\BKD_Data_Model"
TS         = datetime.now().strftime("%Y%m%d_%H%M")

# ── Synovia brand ─────────────────────────────────────────────────────────────
NAVY     = "0D1B2A"
BLUE     = "1E88E5"
L_BLUE   = "E3F2FD"
M_BLUE   = "BBDEFB"
WHITE    = "FFFFFF"
GREY_L   = "F5F7FA"
GREY_D   = "607D8B"
GREEN    = "1B5E20"
GREEN_L  = "E8F5E9"
AMBER    = "E65100"
AMBER_L  = "FFF3E0"
RED_D    = "B71C1C"
RED_L    = "FFEBEE"
FONT     = "Calibri"

# xml / sql_variant types that pyodbc can't stream — cast on read
ODBC_UNSUPPORTED = {"xml", "sql_variant"}

# ── Helpers ───────────────────────────────────────────────────────────────────
def ts():
    return datetime.now().strftime("%H:%M:%S")

def log(level, msg, ctx=""):
    icons = {"·": "·", "✓": "✓", "⚠": "⚠", "✗": "✗"}
    tag = f"[{ctx}] " if ctx else ""
    print(f"  {level} [{ts()}] {tag}{msg}", flush=True)

def sep(title=""):
    w = 70
    if title:
        p = (w - len(title) - 2) // 2
        print(f"\n{'═'*p} {title} {'═'*p}")
    else:
        print("═" * w)

def make_conn():
    cs = (f"DRIVER={{{DRIVER}}};SERVER={SERVER};DATABASE={DATABASE};"
          f"UID={USER};PWD={PASSWORD};Encrypt=yes;"
          f"TrustServerCertificate=no;ConnectRetryCount=3;")
    c = pyodbc.connect(cs, autocommit=True)
    c.timeout = 0
    c.execute("SET NOCOUNT ON;")
    return c

# ── Excel style helpers ───────────────────────────────────────────────────────
def _border(color="CCCCCC"):
    s = Side(style="thin", color=color)
    return Border(left=s, right=s, top=s, bottom=s)

def _fill(hex_color):
    return PatternFill("solid", fgColor=hex_color)

def _font(bold=False, color="000000", size=9, italic=False):
    return Font(name=FONT, bold=bold, color=color, size=size, italic=italic)

def _align(h="left", v="center", wrap=False):
    return Alignment(horizontal=h, vertical=v, wrap_text=wrap)

def style_cell(cell, bg=None, bold=False, color="000000", size=9,
               align="left", wrap=False, italic=False, num_fmt=None):
    cell.font      = _font(bold=bold, color=color, size=size, italic=italic)
    cell.alignment = _align(h=align, wrap=wrap)
    cell.border    = _border()
    if bg:
        cell.fill  = _fill(bg)
    if num_fmt:
        cell.number_format = num_fmt

def header_row(ws, headers, row=1, bg=NAVY, fg=WHITE, height=22, sizes=None):
    ws.row_dimensions[row].height = height
    for col, h in enumerate(headers, 1):
        c = ws.cell(row=row, column=col, value=h)
        sz = sizes[col-1] if sizes and col-1 < len(sizes) else 9
        style_cell(c, bg=bg, bold=True, color=fg, size=sz, align="center")

def data_row(ws, row_i, values, bgs=None, alt=True):
    row_bg = GREY_L if (alt and row_i % 2 == 0) else None
    for col, val in enumerate(values, 1):
        c = ws.cell(row=row_i, column=col, value=val)
        bg = (bgs[col-1] if bgs and col-1 < len(bgs) else None) or row_bg
        align = "right" if isinstance(val, (int, float)) else "left"
        style_cell(c, bg=bg, align=align)
        if isinstance(val, int):
            c.number_format = "#,##0"
        elif isinstance(val, float):
            c.number_format = "0.00%"

def freeze(ws, row=1, col=1):
    ws.freeze_panes = ws.cell(row=row+1, column=col+1)

def autofit(ws, min_w=8, max_w=45):
    for col in ws.columns:
        best = min_w
        for cell in col:
            if cell.value:
                best = min(max(best, len(str(cell.value)) + 2), max_w)
        ws.column_dimensions[get_column_letter(col[0].column)].width = best

def add_filter(ws):
    if ws.max_row > 1 and ws.max_column > 0:
        ws.auto_filter.ref = (
            f"A1:{get_column_letter(ws.max_column)}{ws.max_row}"
        )

def banner(ws, title, subtitle="", bg=NAVY):
    ws.insert_rows(1)
    ws.insert_rows(1)
    ws.merge_cells(start_row=1, start_column=1,
                   end_row=1, end_column=ws.max_column or 12)
    c = ws.cell(row=1, column=1, value=f"  {title}")
    c.font      = Font(name=FONT, bold=True, color=WHITE, size=13)
    c.fill      = _fill(bg)
    c.alignment = _align(h="left", v="center")
    ws.row_dimensions[1].height = 32
    if subtitle:
        ws.merge_cells(start_row=2, start_column=1,
                       end_row=2, end_column=ws.max_column or 12)
        c2 = ws.cell(row=2, column=1, value=f"  {subtitle}")
        c2.font      = Font(name=FONT, italic=True, color="BBBBBB", size=9)
        c2.fill      = _fill(NAVY)
        c2.alignment = _align(h="left", v="center")
        ws.row_dimensions[2].height = 16

# ═══════════════════════════════════════════════════════════════════════════════
#  CATALOGUE QUERIES  (all sql_variant columns CAST to avoid ODBC type -16)
# ═══════════════════════════════════════════════════════════════════════════════

SQL_SCHEMAS = """
SELECT s.name AS schema_name,
       COUNT(t.object_id) AS table_count
FROM   sys.schemas s
LEFT   JOIN sys.tables t ON t.schema_id = s.schema_id
WHERE  s.name NOT IN ('sys','guest','INFORMATION_SCHEMA',
                       'db_owner','db_accessadmin','db_securityadmin',
                       'db_ddladmin','db_backupoperator','db_datareader',
                       'db_datawriter','db_denydatareader','db_denydatawriter')
GROUP  BY s.name
HAVING COUNT(t.object_id) > 0
ORDER  BY s.name;
"""

SQL_TABLES = """
SELECT s.name  AS schema_name,
       t.name  AS table_name,
       t.object_id,
       p.rows  AS row_count
FROM   sys.tables        t
JOIN   sys.schemas       s ON s.schema_id = t.schema_id
JOIN   sys.partitions    p ON p.object_id = t.object_id
                           AND p.index_id IN (0,1)
WHERE  s.name NOT IN ('sys','guest','INFORMATION_SCHEMA')
ORDER  BY s.name, t.name;
"""

SQL_COLUMNS = """
SELECT
    c.name                                        AS col_name,
    tp.name                                       AS type_name,
    c.max_length,
    c.precision,
    c.scale,
    c.is_nullable,
    c.is_identity,
    OBJECT_DEFINITION(c.default_object_id)        AS col_default,
    CAST(ic.seed_value      AS BIGINT)            AS seed_value,
    CAST(ic.increment_value AS BIGINT)            AS increment_value,
    c.column_id
FROM   sys.columns c
JOIN   sys.types   tp ON tp.user_type_id = c.user_type_id
LEFT   JOIN sys.identity_columns ic
       ON  ic.object_id = c.object_id
       AND ic.column_id = c.column_id
WHERE  c.object_id = ?
ORDER  BY c.column_id;
"""

SQL_FOREIGN_KEYS = """
SELECT
    fk.name                                 AS fk_name,
    ps.name                                 AS parent_schema,
    pt.name                                 AS parent_table,
    pc.name                                 AS parent_column,
    rs.name                                 AS ref_schema,
    rt.name                                 AS ref_table,
    rc.name                                 AS ref_column,
    fk.delete_referential_action_desc       AS on_delete,
    fk.update_referential_action_desc       AS on_update
FROM   sys.foreign_keys              fk
JOIN   sys.foreign_key_columns       fkc ON fkc.constraint_object_id = fk.object_id
JOIN   sys.tables                    pt  ON pt.object_id  = fk.parent_object_id
JOIN   sys.schemas                   ps  ON ps.schema_id  = pt.schema_id
JOIN   sys.columns                   pc  ON pc.object_id  = fk.parent_object_id
                                        AND pc.column_id  = fkc.parent_column_id
JOIN   sys.tables                    rt  ON rt.object_id  = fk.referenced_object_id
JOIN   sys.schemas                   rs  ON rs.schema_id  = rt.schema_id
JOIN   sys.columns                   rc  ON rc.object_id  = fk.referenced_object_id
                                        AND rc.column_id  = fkc.referenced_column_id
ORDER  BY ps.name, pt.name, fk.name;
"""

SQL_INDEXES = """
SELECT
    i.name      AS idx_name,
    i.type_desc,
    i.is_unique,
    i.is_primary_key,
    STRING_AGG(c.name, ', ') WITHIN GROUP (ORDER BY ic.key_ordinal) AS columns
FROM   sys.indexes       i
JOIN   sys.index_columns ic ON ic.object_id = i.object_id
                             AND ic.index_id  = i.index_id
JOIN   sys.columns       c  ON c.object_id   = ic.object_id
                             AND c.column_id  = ic.column_id
WHERE  i.object_id = ?
AND    i.type_desc <> 'HEAP'
GROUP  BY i.name, i.type_desc, i.is_unique, i.is_primary_key
ORDER  BY i.is_primary_key DESC, i.name;
"""

# ═══════════════════════════════════════════════════════════════════════════════
#  COLUMN PROFILER  — one SQL per table, all stats in a single pass
# ═══════════════════════════════════════════════════════════════════════════════

def build_profile_sql(qualified, cols):
    """
    Single-pass SELECT that returns null count + distinct count for every column.
    XML / sql_variant columns get null count only (can't DISTINCT xml).
    Returns (sql, col_names_in_order)
    """
    parts = ["COUNT(*) AS __total_rows__"]
    for c in cols:
        n = c["col_name"]
        t = c["type_name"].lower()
        safe = f"[{n}]"
        parts.append(
            f"SUM(CASE WHEN {safe} IS NULL THEN 1 ELSE 0 END) AS [{n}__nulls]"
        )
        if t in ODBC_UNSUPPORTED:
            parts.append(f"CAST(NULL AS BIGINT) AS [{n}__distinct]")
        else:
            parts.append(f"COUNT(DISTINCT {safe}) AS [{n}__distinct]")
    sql = "SELECT\n    " + ",\n    ".join(parts) + f"\nFROM {qualified} WITH (NOLOCK);"
    return sql


def get_min_max(cur, qualified, col_name, type_name):
    t = type_name.lower()
    if t in ODBC_UNSUPPORTED | {"image", "text", "ntext", "geography", "geometry"}:
        return None, None
    try:
        cur.execute(
            f"SELECT CAST(MIN([{col_name}]) AS NVARCHAR(200)), "
            f"       CAST(MAX([{col_name}]) AS NVARCHAR(200)) "
            f"FROM {qualified} WITH (NOLOCK);"
        )
        row = cur.fetchone()
        return (row[0], row[1]) if row else (None, None)
    except Exception:
        return None, None


def get_top_values(cur, qualified, col_name, type_name, n=5):
    t = type_name.lower()
    if t in ODBC_UNSUPPORTED | {"image", "text", "ntext", "geography", "geometry"}:
        return []
    try:
        cur.execute(
            f"SELECT TOP {n} CAST([{col_name}] AS NVARCHAR(200)) AS val, "
            f"COUNT(*) AS cnt "
            f"FROM {qualified} WITH (NOLOCK) "
            f"WHERE [{col_name}] IS NOT NULL "
            f"GROUP BY [{col_name}] ORDER BY COUNT(*) DESC;"
        )
        return [(r[0], r[1]) for r in cur.fetchall()]
    except Exception:
        return []


# ═══════════════════════════════════════════════════════════════════════════════
#  MAIN DATA COLLECTION
# ═══════════════════════════════════════════════════════════════════════════════

def col_type_display(c):
    t = c["type_name"].lower()
    if t in ("char","varchar","binary","varbinary"):
        ml = c["max_length"]
        return f"{t}({'MAX' if ml==-1 else ml})"
    if t in ("nchar","nvarchar"):
        ml = c["max_length"]
        return f"{t}({'MAX' if ml==-1 else ml//2})"
    if t in ("decimal","numeric"):
        return f"{t}({c['precision']},{c['scale']})"
    if t in ("datetime2","datetimeoffset","time"):
        return f"{t}({c['scale']})"
    return t


def collect(conn):
    cur = conn.cursor()
    model = {
        "generated":  datetime.now().isoformat(),
        "database":   DATABASE,
        "server":     SERVER,
        "schemas":    [],
        "relationships": [],
        "summary": {}
    }

    sep("Discovering schemas & tables")
    cur.execute(SQL_SCHEMAS)
    schemas_meta = cur.fetchall()

    cur.execute(SQL_TABLES)
    all_tables = cur.fetchall()

    # Build schema → tables map
    schema_tables = defaultdict(list)
    for t in all_tables:
        schema_tables[t.schema_name].append(t)

    # Foreign keys
    cur.execute(SQL_FOREIGN_KEYS)
    fk_rows = cur.fetchall()
    fk_list = []
    for r in fk_rows:
        fk_list.append({
            "fk_name":      r.fk_name,
            "parent_schema": r.parent_schema,
            "parent_table":  r.parent_table,
            "parent_column": r.parent_column,
            "ref_schema":    r.ref_schema,
            "ref_table":     r.ref_table,
            "ref_column":    r.ref_column,
            "on_delete":     r.on_delete,
            "on_update":     r.on_update,
        })
    model["relationships"] = fk_list
    log("✓", f"{len(fk_list)} foreign key relationships discovered")

    total_tables = 0
    total_cols   = 0
    all_col_profiles = []    # flat list for Excel tabs
    top_values_flat  = []
    table_quality    = []

    for sm in schemas_meta:
        schema_name = sm.schema_name
        tables_in   = schema_tables.get(schema_name, [])
        sep(f"Schema: {schema_name}  ({len(tables_in)} tables)")

        schema_entry = {"name": schema_name, "tables": []}

        for tbl in tables_in:
            qualified = f"[{schema_name}].[{tbl.table_name}]"
            log("·", f"Profiling {qualified}  ({tbl.row_count:,} rows)")

            # Columns
            cur.execute(SQL_COLUMNS, tbl.object_id)
            col_rows = cur.fetchall()
            cols = []
            for c in col_rows:
                cols.append({
                    "col_name":    c.col_name,
                    "type_name":   c.type_name,
                    "type_display": col_type_display({
                        "type_name": c.type_name,
                        "max_length": c.max_length,
                        "precision":  c.precision,
                        "scale":      c.scale,
                    }),
                    "max_length":  c.max_length,
                    "precision":   c.precision,
                    "scale":       c.scale,
                    "is_nullable": bool(c.is_nullable),
                    "is_identity": bool(c.is_identity),
                    "col_default": c.col_default,
                    "seed_value":  c.seed_value,
                    "increment_value": c.increment_value,
                })

            # Indexes
            cur.execute(SQL_INDEXES, tbl.object_id)
            indexes = []
            for ix in cur.fetchall():
                indexes.append({
                    "name":           ix.idx_name,
                    "type":           ix.type_desc,
                    "is_unique":      bool(ix.is_unique),
                    "is_primary_key": bool(ix.is_primary_key),
                    "columns":        ix.columns,
                })

            # Profile (single-pass stats)
            profile_sql = build_profile_sql(qualified, cols)
            try:
                cur.execute(profile_sql)
                prow = cur.fetchone()
                pdata = dict(zip([d[0] for d in cur.description], prow))
                total_rows = pdata.get("__total_rows__", 0) or 0
            except Exception as e:
                log("⚠", f"Profile query failed: {e}", tbl.table_name)
                pdata = {}
                total_rows = tbl.row_count or 0

            # Per-column stats + min/max + top values
            null_count_total = 0
            col_profiles = []
            for c in cols:
                n = c["col_name"]
                nulls    = pdata.get(f"{n}__nulls",    0) or 0
                distinct = pdata.get(f"{n}__distinct", 0) or 0
                null_pct = (nulls / total_rows) if total_rows > 0 else 0.0
                c_min, c_max = get_min_max(cur, qualified, n, c["type_name"])

                top_vals = []
                if total_rows > 0 and total_rows <= 500_000:
                    top_vals = get_top_values(cur, qualified, n, c["type_name"])

                cp = {
                    "schema":    schema_name,
                    "table":     tbl.table_name,
                    "col_name":  n,
                    "type":      c["type_display"],
                    "nullable":  c["is_nullable"],
                    "identity":  c["is_identity"],
                    "default":   c["col_default"],
                    "total_rows": total_rows,
                    "null_count": nulls,
                    "null_pct":  null_pct,
                    "distinct":  distinct,
                    "min_val":   str(c_min) if c_min is not None else "",
                    "max_val":   str(c_max) if c_max is not None else "",
                    "top_values": top_vals,
                }
                col_profiles.append(cp)
                all_col_profiles.append(cp)
                null_count_total += nulls

                # Top values flat list
                for val, cnt in top_vals:
                    top_values_flat.append({
                        "schema": schema_name, "table": tbl.table_name,
                        "column": n, "value": val, "frequency": cnt,
                        "freq_pct": cnt / total_rows if total_rows else 0,
                    })

            # Table quality score (completeness = 1 - avg null%)
            if col_profiles and total_rows > 0:
                avg_null = sum(cp["null_pct"] for cp in col_profiles) / len(col_profiles)
                quality  = round((1 - avg_null) * 100, 1)
            else:
                quality = 100.0

            table_quality.append({
                "schema":        schema_name,
                "table":         tbl.table_name,
                "rows":          total_rows,
                "columns":       len(cols),
                "null_cols":     sum(1 for cp in col_profiles if cp["null_count"] > 0),
                "full_null_cols":sum(1 for cp in col_profiles if cp["null_pct"] == 1.0),
                "quality_score": quality,
                "indexes":       len(indexes),
            })

            schema_entry["tables"].append({
                "name":     tbl.table_name,
                "row_count": total_rows,
                "columns":  cols,
                "column_profiles": col_profiles,
                "indexes":  indexes,
            })

            total_tables += 1
            total_cols   += len(cols)
            log("✓", f"Done — {len(cols)} cols  quality={quality}%", tbl.table_name)

        model["schemas"].append(schema_entry)

    model["summary"] = {
        "total_schemas": len(schemas_meta),
        "total_tables":  total_tables,
        "total_columns": total_cols,
        "total_fks":     len(fk_list),
        "generated":     datetime.now().isoformat(),
    }

    return model, all_col_profiles, top_values_flat, table_quality


# ═══════════════════════════════════════════════════════════════════════════════
#  EXCEL BUILDER
# ═══════════════════════════════════════════════════════════════════════════════

def build_excel(model, all_cols, top_vals, table_quality, path):
    wb = Workbook()
    wb.remove(wb.active)   # remove default blank sheet

    # ── Tab 1: Overview ───────────────────────────────────────────────────────
    ws = wb.create_sheet("Overview")
    ws.sheet_properties.tabColor = NAVY

    hdrs = ["Schema","Table","Row Count","Columns","Nullable Cols",
            "Has Identity","Indexes","Quality %","FK (out)","FK (in)"]
    header_row(ws, hdrs, row=1)

    # Build FK counts per table
    fk_out = defaultdict(int)
    fk_in  = defaultdict(int)
    for fk in model["relationships"]:
        fk_out[f"{fk['parent_schema']}.{fk['parent_table']}"] += 1
        fk_in[f"{fk['ref_schema']}.{fk['ref_table']}"]        += 1

    r = 2
    for sq in table_quality:
        key  = f"{sq['schema']}.{sq['table']}"
        q    = sq["quality_score"]
        bg   = GREEN_L if q >= 95 else (AMBER_L if q >= 75 else RED_L)
        # nullable col count from all_cols
        tbl_cols = [c for c in all_cols
                    if c["schema"]==sq["schema"] and c["table"]==sq["table"]]
        nullable = sum(1 for c in tbl_cols if c["nullable"])
        has_id   = "Yes" if any(c["identity"] for c in tbl_cols) else "No"
        vals = [sq["schema"], sq["table"], sq["rows"], sq["columns"],
                nullable, has_id, sq["indexes"],
                round(q/100, 4), fk_out[key], fk_in[key]]
        bgs = [None]*7 + [bg] + [None]*2
        data_row(ws, r, vals, bgs=bgs)
        ws.cell(row=r, column=8).number_format = "0.00%"
        r += 1

    freeze(ws); add_filter(ws); autofit(ws)
    banner(ws, f"BKD Data Model — Overview  ·  {DATABASE}",
           f"Generated {datetime.now().strftime('%d %b %Y %H:%M')}  ·  "
           f"{model['summary']['total_tables']} tables  ·  "
           f"{model['summary']['total_columns']} columns  ·  "
           f"{model['summary']['total_fks']} FK relationships")

    # ── Tab 2: Relationships ──────────────────────────────────────────────────
    ws2 = wb.create_sheet("Relationships")
    ws2.sheet_properties.tabColor = BLUE

    hdrs2 = ["FK Name","Parent Schema","Parent Table","Parent Column",
              "→","Ref Schema","Ref Table","Ref Column","On Delete","On Update"]
    header_row(ws2, hdrs2, row=1, bg=BLUE)

    if model["relationships"]:
        for i, fk in enumerate(model["relationships"], 2):
            vals = [fk["fk_name"], fk["parent_schema"], fk["parent_table"],
                    fk["parent_column"], "→",
                    fk["ref_schema"], fk["ref_table"], fk["ref_column"],
                    fk["on_delete"], fk["on_update"]]
            data_row(ws2, i, vals)
            ws2.cell(row=i, column=5).alignment = _align(h="center")
    else:
        ws2.cell(row=2, column=1).value = "No foreign key relationships defined in this database."
        style_cell(ws2.cell(row=2,column=1), italic=True, color=GREY_D)

    freeze(ws2); add_filter(ws2); autofit(ws2)
    banner(ws2, "Relationships  ·  Foreign Key Map",
           f"{len(model['relationships'])} FK constraints across all schemas")

    # ── Tab 3: Column Profile ─────────────────────────────────────────────────
    ws3 = wb.create_sheet("Column Profile")
    ws3.sheet_properties.tabColor = "4CAF50"

    hdrs3 = ["Schema","Table","Column","Data Type","Nullable","Identity",
             "Default","Total Rows","Null Count","Null %",
             "Distinct Count","Distinct %","Min Value","Max Value"]
    header_row(ws3, hdrs3, row=1)

    for i, cp in enumerate(all_cols, 2):
        total = cp["total_rows"]
        dist_pct = (cp["distinct"] / total) if total > 0 and cp["distinct"] else 0
        vals = [cp["schema"], cp["table"], cp["col_name"], cp["type"],
                "Y" if cp["nullable"] else "N",
                "Y" if cp["identity"] else "N",
                cp["default"] or "",
                total, cp["null_count"],
                round(cp["null_pct"], 4),
                cp["distinct"], round(dist_pct, 4),
                cp["min_val"], cp["max_val"]]
        # null % colour
        np = cp["null_pct"]
        null_bg = GREEN_L if np == 0 else (AMBER_L if np < 0.5 else RED_L)
        bgs = [None]*9 + [null_bg] + [None]*4
        data_row(ws3, i, vals, bgs=bgs)
        ws3.cell(row=i, column=10).number_format = "0.00%"
        ws3.cell(row=i, column=12).number_format = "0.00%"

    freeze(ws3); add_filter(ws3); autofit(ws3)
    banner(ws3, "Column Profile  ·  Full Statistical Summary",
           "Null %, Distinct Count and Min/Max for every column across all schemas")

    # ── Tab 4: Null Analysis ──────────────────────────────────────────────────
    ws4 = wb.create_sheet("Null Analysis")
    ws4.sheet_properties.tabColor = "FF5722"

    hdrs4 = ["Schema","Table","Column","Data Type","Total Rows",
             "Null Count","Null %","Flag"]
    header_row(ws4, hdrs4, row=1, bg="B71C1C", fg=WHITE)

    # Sort by null % descending
    null_sorted = sorted(
        [c for c in all_cols if c["null_count"] > 0 or c["total_rows"] > 0],
        key=lambda x: x["null_pct"], reverse=True
    )

    for i, cp in enumerate(null_sorted, 2):
        np = cp["null_pct"]
        if np == 1.0:
            flag, bg = "🔴 ALL NULL", RED_L
        elif np >= 0.75:
            flag, bg = "🟠 >75%", AMBER_L
        elif np >= 0.5:
            flag, bg = "🟡 >50%", "FFFDE7"
        elif np > 0:
            flag, bg = "🟢 Partial", GREEN_L
        else:
            flag, bg = "✓ None", None
        vals = [cp["schema"], cp["table"], cp["col_name"], cp["type"],
                cp["total_rows"], cp["null_count"], round(np, 4), flag]
        bgs = [None]*6 + [bg, bg]
        data_row(ws4, i, vals, bgs=bgs)
        ws4.cell(row=i, column=7).number_format = "0.00%"

    freeze(ws4); add_filter(ws4); autofit(ws4)
    banner(ws4, "Null Analysis  ·  Sorted by Null % Descending",
           "RAG flagged: 🔴 All Null  🟠 >75%  🟡 >50%  🟢 Partial  ✓ Complete")

    # ── Tab 5: Cardinality ────────────────────────────────────────────────────
    ws5 = wb.create_sheet("Cardinality")
    ws5.sheet_properties.tabColor = "9C27B0"

    hdrs5 = ["Schema","Table","Column","Data Type","Total Rows",
             "Distinct Values","Distinct %","Cardinality","Key Candidate"]
    header_row(ws5, hdrs5, row=1, bg="6A1B9A", fg=WHITE)

    card_sorted = sorted(all_cols, key=lambda x: x["distinct"], reverse=True)
    for i, cp in enumerate(card_sorted, 2):
        total = cp["total_rows"]
        dist  = cp["distinct"]
        dp    = (dist / total) if total > 0 and dist else 0
        if dp == 1.0 and total > 0:
            card, key_cand = "Unique", "✓ Yes"
        elif dp >= 0.9:
            card, key_cand = "Very High", "Maybe"
        elif dp >= 0.5:
            card, key_cand = "High", "—"
        elif dp >= 0.1:
            card, key_cand = "Medium", "—"
        elif dist <= 1:
            card, key_cand = "Constant", "✗ No"
        else:
            card, key_cand = "Low", "—"
        bg = L_BLUE if dp == 1.0 else (M_BLUE if dp >= 0.9 else None)
        bgs = [None]*7 + [bg, bg]
        vals = [cp["schema"], cp["table"], cp["col_name"], cp["type"],
                total, dist, round(dp, 4), card, key_cand]
        data_row(ws5, i, vals, bgs=bgs)
        ws5.cell(row=i, column=7).number_format = "0.00%"

    freeze(ws5); add_filter(ws5); autofit(ws5)
    banner(ws5, "Cardinality  ·  Distinct Value Analysis",
           "✓ Unique = potential key column  ·  Sorted by distinct count desc")

    # ── Tab 6: Data Quality ───────────────────────────────────────────────────
    ws6 = wb.create_sheet("Data Quality")
    ws6.sheet_properties.tabColor = "009688"

    hdrs6 = ["Schema","Table","Row Count","Column Count","Cols with Nulls",
             "100% Null Cols","Indexes","Quality Score","Grade"]
    header_row(ws6, hdrs6, row=1, bg="00695C", fg=WHITE)

    tq_sorted = sorted(table_quality, key=lambda x: x["quality_score"])
    for i, tq in enumerate(tq_sorted, 2):
        q = tq["quality_score"]
        if   q >= 99: grade, bg = "A+", GREEN_L
        elif q >= 95: grade, bg = "A",  GREEN_L
        elif q >= 85: grade, bg = "B",  L_BLUE
        elif q >= 70: grade, bg = "C",  AMBER_L
        elif q >= 50: grade, bg = "D",  "FFE0B2"
        else:         grade, bg = "F",  RED_L
        vals = [tq["schema"], tq["table"], tq["rows"], tq["columns"],
                tq["null_cols"], tq["full_null_cols"],
                tq["indexes"], round(q/100, 4), grade]
        bgs = [None]*7 + [bg, bg]
        data_row(ws6, i, vals, bgs=bgs)
        ws6.cell(row=i, column=8).number_format = "0.00%"

    freeze(ws6); add_filter(ws6); autofit(ws6)
    banner(ws6, "Data Quality  ·  Per-Table Completeness Score",
           "Quality = 1 − avg(null %)  across all columns  ·  A+ ≥ 99%  F < 50%")

    # ── Tab 7: Top Values ─────────────────────────────────────────────────────
    ws7 = wb.create_sheet("Top Values")
    ws7.sheet_properties.tabColor = "FF9800"

    hdrs7 = ["Schema","Table","Column","Value","Frequency","Freq %"]
    header_row(ws7, hdrs7, row=1, bg=AMBER, fg=WHITE)

    for i, tv in enumerate(top_vals, 2):
        vals = [tv["schema"], tv["table"], tv["column"],
                tv["value"], tv["frequency"], round(tv["freq_pct"], 4)]
        data_row(ws7, i, vals)
        ws7.cell(row=i, column=6).number_format = "0.00%"

    freeze(ws7); add_filter(ws7); autofit(ws7)
    banner(ws7, "Top Values  ·  Most Frequent Values per Column",
           "Top 5 most common non-null values for every profilable column")

    # ── Tab 8: TSS Reference ─────────────────────────────────────────────────
    ws8 = wb.create_sheet("TSS Reference")
    ws8.sheet_properties.tabColor = GREY_D

    tss_tables = [
        tbl for s in model["schemas"] for tbl in s["tables"]
        if s["name"] == "TSS" and tbl["name"].startswith("CV_")
    ]
    hdrs8 = ["Table Name","Row Count","Columns","Column Names","Notes"]
    header_row(ws8, hdrs8, row=1, bg=GREY_D, fg=WHITE)

    for i, t in enumerate(sorted(tss_tables, key=lambda x: x["name"]), 2):
        col_names = ", ".join(c["col_name"] for c in t["columns"])
        note = "TSS code/value lookup table"
        vals = [t["name"], t["row_count"], len(t["columns"]), col_names, note]
        data_row(ws8, i, vals)

    freeze(ws8); add_filter(ws8); autofit(ws8)
    banner(ws8, "TSS Reference Tables  ·  CV_ Code Value Catalogue",
           f"{len(tss_tables)} reference tables sourced from Fusion_TSS · TSS schema")

    # ── Sheet tab order & save ────────────────────────────────────────────────
    for ws in wb.worksheets:
        ws.sheet_view.showGridLines = True

    wb.save(path)
    log("✓", f"Excel saved → {path}")


# ═══════════════════════════════════════════════════════════════════════════════
#  JSON WRITER
# ═══════════════════════════════════════════════════════════════════════════════

def write_json(model, path):
    with open(path, "w", encoding="utf-8") as f:
        json.dump(model, f, indent=2, ensure_ascii=False, default=str)
    size_kb = os.path.getsize(path) // 1024
    log("✓", f"JSON saved → {path}  ({size_kb:,} KB)")


# ═══════════════════════════════════════════════════════════════════════════════
#  ENTRY POINT
# ═══════════════════════════════════════════════════════════════════════════════

def main():
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    json_path  = os.path.join(OUTPUT_DIR, f"BKD_DataModel_{TS}.json")
    xlsx_path  = os.path.join(OUTPUT_DIR, f"BKD_DataModel_{TS}.xlsx")

    sep("BKD Data Model Analyser")
    print(f"  Database : {DATABASE}")
    print(f"  Server   : {SERVER}")
    print(f"  Output   : {OUTPUT_DIR}")
    sep()

    t0 = time.perf_counter()

    log("·", "Connecting …")
    conn = make_conn()
    log("✓", f"Connected → {DATABASE}")

    model, all_cols, top_vals, table_quality = collect(conn)
    conn.close()

    sep("Writing outputs")
    write_json(model, json_path)
    build_excel(model, all_cols, top_vals, table_quality, xlsx_path)

    elapsed = time.perf_counter() - t0
    sep("Complete")
    log("✓", f"Schemas   : {model['summary']['total_schemas']}")
    log("✓", f"Tables    : {model['summary']['total_tables']}")
    log("✓", f"Columns   : {model['summary']['total_columns']}")
    log("✓", f"FK Links  : {model['summary']['total_fks']}")
    log("✓", f"Elapsed   : {elapsed:.1f}s")
    log("✓", f"JSON      : {json_path}")
    log("✓", f"Excel     : {xlsx_path}")
    sep()


if __name__ == "__main__":
    main()
