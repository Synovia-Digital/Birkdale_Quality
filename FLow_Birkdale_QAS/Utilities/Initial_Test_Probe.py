"""
TSS_SchemaCopy.py  ·  TURBO EDITION  (v3 — sql_variant fix)
=============================================================
Copies all [TSS] schema tables — structure AND data —
from Fusion_TSS  →  Fusion_Flow_Birkdale

Fix in v3  (root cause identified)
-----------------------------------
  The error was NOT in the table data columns.  It was in SQL_COLUMNS
  itself:  sys.identity_columns.seed_value / increment_value are typed
  sql_variant, which ODBC Driver 17 also maps to type -16 and refuses
  to stream.  Fixed by CAST(... AS BIGINT) in the catalogue query.

  Additionally, any xml-typed data column is still CAST to NVARCHAR(MAX)
  in the SELECT so pyodbc can read it (SQL Server coerces it back on
  INSERT into the xml-typed destination column).

Speed stack
-----------
  • Parallel workers      — N tables simultaneously (default 4)
  • 50 000-row batches    — single executemany per batch
  • fast_executemany      — pyodbc C-level bulk binding
  • TABLOCK hint          — minimal logging on destination inserts
  • SET NOCOUNT ON        — suppress row-count ACKs
  • Indexes rebuilt AFTER — post-load, not during
  • Per-worker conns      — zero lock contention between threads

Usage
-----
  python TSS_SchemaCopy.py                    # all TSS tables, 4 workers
  python TSS_SchemaCopy.py --workers 8        # more parallelism
  python TSS_SchemaCopy.py Orders Items       # specific tables only
"""

import sys
import pyodbc
import time
import threading
import argparse
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed

# ── Connection ────────────────────────────────────────────────────────────────
SERVER    = "futureworks-sdi-db.database.windows.net"
USER      = "SynFW_DB"
PASSWORD  = "Futur3w0rks"
DRIVER    = "ODBC Driver 17 for SQL Server"

SOURCE_DB = "Fusion_TSS"
DEST_DB   = "Fusion_Flow_Birkdale"
SCHEMA    = "TSS"

# ── Tuning ────────────────────────────────────────────────────────────────────
BATCH_SIZE      = 50_000
FETCH_SIZE      = 50_000
DEFAULT_WORKERS = 4

# ODBC types that need casting to NVARCHAR(MAX) when reading table data
# xml → -16 (also affected by sql_variant but that's handled in catalogue queries)
CAST_AS_NVARCHAR = {"xml"}

# ── Console (thread-safe) ─────────────────────────────────────────────────────
_print_lock = threading.Lock()

def log(level: str, msg: str, table: str = ""):
    ts    = datetime.now().strftime("%H:%M:%S")
    icons = {"INFO": "·", "OK": "✓", "WARN": "⚠", "ERR": "✗"}
    tag   = f"[{table}] " if table else ""
    with _print_lock:
        print(f"  {icons.get(level,'?')} [{ts}] {tag}{msg}", flush=True)

def separator(title: str = ""):
    w = 72
    if title:
        pad = (w - len(title) - 2) // 2
        with _print_lock:
            print("\n" + "═" * pad + f" {title} " + "═" * pad, flush=True)
    else:
        with _print_lock:
            print("═" * w, flush=True)

# ── Connection factory ────────────────────────────────────────────────────────
def make_conn(database: str) -> pyodbc.Connection:
    cs = (
        f"DRIVER={{{DRIVER}}};"
        f"SERVER={SERVER};"
        f"DATABASE={database};"
        f"UID={USER};"
        f"PWD={PASSWORD};"
        f"Encrypt=yes;"
        f"TrustServerCertificate=no;"
        f"ApplicationIntent=ReadWrite;"
        f"ConnectRetryCount=3;"
        f"ConnectRetryInterval=5;"
    )
    conn = pyodbc.connect(cs, autocommit=False)
    conn.timeout = 0
    cur = conn.cursor()
    cur.execute("SET NOCOUNT ON; SET ANSI_WARNINGS OFF;")
    conn.commit()
    return conn

# ── Catalogue queries ─────────────────────────────────────────────────────────
SQL_LIST_TABLES = f"""
SELECT t.name
FROM   sys.tables  t
JOIN   sys.schemas s ON s.schema_id = t.schema_id
WHERE  s.name = '{SCHEMA}'
ORDER  BY t.name;
"""

# FIX v3: seed_value and increment_value are sql_variant (ODBC type -16).
#         CAST them to BIGINT so pyodbc can read the catalogue without error.
SQL_COLUMNS = """
SELECT
    c.name                                               AS col_name,
    tp.name                                              AS type_name,
    c.max_length,
    c.precision,
    c.scale,
    c.is_nullable,
    c.is_identity,
    OBJECT_DEFINITION(c.default_object_id)              AS col_default,
    CAST(ic.seed_value      AS BIGINT)                  AS seed_value,
    CAST(ic.increment_value AS BIGINT)                  AS increment_value
FROM   sys.columns c
JOIN   sys.types   tp ON tp.user_type_id = c.user_type_id
LEFT   JOIN sys.identity_columns ic
       ON  ic.object_id = c.object_id
       AND ic.column_id = c.column_id
WHERE  c.object_id = OBJECT_ID(?)
ORDER  BY c.column_id;
"""

SQL_PKS = """
SELECT kc.name AS constraint_name,
       c.name  AS col_name,
       ic.key_ordinal
FROM   sys.key_constraints   kc
JOIN   sys.index_columns     ic ON ic.object_id = kc.parent_object_id
                                AND ic.index_id  = kc.unique_index_id
JOIN   sys.columns           c  ON c.object_id  = ic.object_id
                                AND c.column_id  = ic.column_id
WHERE  kc.parent_object_id = OBJECT_ID(?)
AND    kc.type = 'PK'
ORDER  BY ic.key_ordinal;
"""

SQL_INDEXES = """
SELECT
    i.name      AS idx_name,
    i.is_unique,
    STRING_AGG(c.name, ',')
        WITHIN GROUP (ORDER BY ic.key_ordinal) AS cols
FROM   sys.indexes       i
JOIN   sys.index_columns ic ON ic.object_id = i.object_id
                             AND ic.index_id  = i.index_id
JOIN   sys.columns       c  ON c.object_id   = ic.object_id
                             AND c.column_id  = ic.column_id
WHERE  i.object_id = OBJECT_ID(?)
AND    i.is_primary_key = 0
AND    i.type_desc     <> 'HEAP'
GROUP  BY i.name, i.is_unique;
"""

# ── DDL builder ───────────────────────────────────────────────────────────────
def col_type_str(row) -> str:
    t = row.type_name.lower()
    if t in ("char", "varchar", "binary", "varbinary"):
        ml = row.max_length
        return f"{t}({'MAX' if ml == -1 else ml})"
    if t in ("nchar", "nvarchar"):
        ml = row.max_length
        return f"{t}({'MAX' if ml == -1 else ml // 2})"
    if t in ("decimal", "numeric"):
        return f"{t}({row.precision},{row.scale})"
    if t in ("datetime2", "datetimeoffset", "time"):
        return f"{t}({row.scale})"
    return t


def build_create_ddl(src_cur, qualified: str, table_name: str):
    """Returns (ddl_string, has_identity, col_rows)."""
    src_cur.execute(SQL_COLUMNS, qualified)
    cols = src_cur.fetchall()
    has_identity = any(c.is_identity for c in cols)

    col_defs = []
    for c in cols:
        identity_str = ""
        if c.is_identity:
            seed = c.seed_value if c.seed_value is not None else 1
            inc  = c.increment_value if c.increment_value is not None else 1
            identity_str = f" IDENTITY({seed},{inc})"
        default_str = f" DEFAULT {c.col_default}" if c.col_default else ""
        col_defs.append(
            f"    [{c.col_name}] {col_type_str(c)}{identity_str} "
            f"{'NULL' if c.is_nullable else 'NOT NULL'}{default_str}"
        )

    src_cur.execute(SQL_PKS, qualified)
    pk_rows = src_cur.fetchall()
    if pk_rows:
        pk_name = pk_rows[0].constraint_name
        pk_cols = ", ".join(f"[{r.col_name}]" for r in pk_rows)
        col_defs.append(f"    CONSTRAINT [{pk_name}] PRIMARY KEY ({pk_cols})")

    ddl = (
        f"CREATE TABLE [{SCHEMA}].[{table_name}] (\n"
        + ",\n".join(col_defs)
        + "\n);"
    )
    return ddl, has_identity, cols


def build_select(qualified: str, cols) -> str:
    """
    Build SELECT casting any xml (or other ODBC-unsupported) typed columns
    to NVARCHAR(MAX) so pyodbc can stream them.
    """
    parts = []
    for c in cols:
        if c.type_name.lower() in CAST_AS_NVARCHAR:
            parts.append(
                f"CAST([{c.col_name}] AS NVARCHAR(MAX)) AS [{c.col_name}]"
            )
        else:
            parts.append(f"[{c.col_name}]")
    return f"SELECT {', '.join(parts)} FROM {qualified} WITH (NOLOCK);"


def build_index_stmts(src_cur, qualified: str, table_name: str) -> list[str]:
    src_cur.execute(SQL_INDEXES, qualified)
    stmts = []
    for r in src_cur.fetchall():
        unique = "UNIQUE " if r.is_unique else ""
        cols   = ", ".join(f"[{c}]" for c in r.cols.split(","))
        stmts.append(
            f"CREATE {unique}INDEX [{r.idx_name}] "
            f"ON [{SCHEMA}].[{table_name}] ({cols});"
        )
    return stmts

# ── Worker: copy one table ────────────────────────────────────────────────────
def copy_table(table_name: str) -> dict:
    qualified = f"[{SCHEMA}].[{table_name}]"
    result    = {"table": table_name, "rows": 0, "elapsed": 0.0, "error": None}
    t0        = time.perf_counter()
    src_conn  = None
    dst_conn  = None

    try:
        src_conn = make_conn(SOURCE_DB)
        dst_conn = make_conn(DEST_DB)
        src_cur  = src_conn.cursor()
        dst_cur  = dst_conn.cursor()

        # ── DDL ──────────────────────────────────────────────────────────────
        ddl, has_identity, cols = build_create_ddl(src_cur, qualified, table_name)
        index_stmts             = build_index_stmts(src_cur, qualified, table_name)

        xml_cols = [c.col_name for c in cols if c.type_name.lower() in CAST_AS_NVARCHAR]
        if xml_cols:
            log("INFO", f"XML→NVARCHAR cast: {', '.join(xml_cols)}", table_name)

        # ── Drop → Create ─────────────────────────────────────────────────────
        dst_cur.execute(
            f"IF OBJECT_ID(N'{qualified}', N'U') IS NOT NULL "
            f"DROP TABLE {qualified};"
        )
        dst_conn.commit()
        dst_cur.execute(ddl)
        dst_conn.commit()

        # ── Row count ─────────────────────────────────────────────────────────
        src_cur.execute(f"SELECT COUNT(*) FROM {qualified};")
        total_rows = src_cur.fetchone()[0]
        log("INFO", f"Starting — {total_rows:,} rows", table_name)

        if total_rows == 0:
            log("OK", "Empty — structure copied.", table_name)
            result["elapsed"] = time.perf_counter() - t0
            return result

        # ── Stream + bulk insert ──────────────────────────────────────────────
        select_sql = build_select(qualified, cols)
        src_cur.execute(select_sql)

        col_names    = [d[0] for d in src_cur.description]
        placeholders = ", ".join("?" * len(col_names))
        col_list     = ", ".join(f"[{c}]" for c in col_names)
        insert_sql   = (
            f"INSERT INTO {qualified} WITH (TABLOCK) ({col_list}) "
            f"VALUES ({placeholders});"
        )

        dst_cur.fast_executemany = True

        if has_identity:
            dst_cur.execute(f"SET IDENTITY_INSERT {qualified} ON;")
            dst_conn.commit()

        copied = 0
        try:
            while True:
                rows = src_cur.fetchmany(FETCH_SIZE)
                if not rows:
                    break
                chunk = [tuple(r) for r in rows]
                for i in range(0, len(chunk), BATCH_SIZE):
                    dst_cur.executemany(insert_sql, chunk[i : i + BATCH_SIZE])
                    dst_conn.commit()
                copied += len(chunk)
                elapsed = time.perf_counter() - t0
                rps     = copied / elapsed if elapsed else 0
                pct     = copied / total_rows * 100
                log("INFO",
                    f"{copied:>8,} / {total_rows:,}  "
                    f"({pct:5.1f}%)  {rps:>9,.0f} rows/s",
                    table_name)
        finally:
            if has_identity:
                try:
                    dst_cur.execute(f"SET IDENTITY_INSERT {qualified} OFF;")
                    dst_conn.commit()
                except Exception:
                    pass

        result["rows"] = copied

        # ── Rebuild indexes post-load ─────────────────────────────────────────
        for stmt in index_stmts:
            try:
                dst_cur.execute(stmt)
                dst_conn.commit()
            except Exception as ie:
                log("WARN", f"Index skipped: {ie}", table_name)

        result["elapsed"] = time.perf_counter() - t0
        log("OK",
            f"Done — {copied:,} rows in {result['elapsed']:.1f}s  "
            f"({copied / result['elapsed']:,.0f} rows/s)",
            table_name)

    except Exception as e:
        result["error"]   = str(e)
        result["elapsed"] = time.perf_counter() - t0
        log("ERR", f"FAILED: {e}", table_name)

    finally:
        for conn in (src_conn, dst_conn):
            if conn:
                try:
                    conn.close()
                except Exception:
                    pass

    return result

# ── Main ──────────────────────────────────────────────────────────────────────
def main():
    parser = argparse.ArgumentParser(description="TSS Schema Copy — Turbo v3")
    parser.add_argument("tables", nargs="*",
                        help="Optional table names to copy (default: all)")
    parser.add_argument("--workers", type=int, default=DEFAULT_WORKERS,
                        help=f"Parallel workers (default {DEFAULT_WORKERS})")
    args = parser.parse_args()

    separator("TSS Schema Copy  ·  TURBO  v3")
    print(f"  Source  : {SOURCE_DB}  →  Destination : {DEST_DB}")
    print(f"  Schema  : [{SCHEMA}]   Server: {SERVER}")
    print(f"  Workers : {args.workers}   Batch: {BATCH_SIZE:,}   Fetch: {FETCH_SIZE:,}")
    print(f"  Fixes   : sql_variant CAST→BIGINT  |  xml CAST→NVARCHAR(MAX)")
    separator()

    ctrl_conn = make_conn(SOURCE_DB)
    ctrl_cur  = ctrl_conn.cursor()
    ctrl_cur.execute(SQL_LIST_TABLES)
    all_tables = [r[0] for r in ctrl_cur.fetchall()]
    ctrl_conn.close()

    if args.tables:
        tables  = [t for t in all_tables if t in args.tables]
        missing = [t for t in args.tables if t not in all_tables]
        if missing:
            log("WARN", f"Not found in [{SCHEMA}]: {', '.join(missing)}")
    else:
        tables = all_tables

    if not tables:
        log("ERR", "No tables to copy.  Exiting.")
        sys.exit(1)

    log("INFO", f"{len(tables)} table(s) queued across {args.workers} worker(s):")
    for t in tables:
        log("INFO", f"  · {t}")

    dst_ctrl = make_conn(DEST_DB)
    dcc      = dst_ctrl.cursor()
    dcc.execute(
        f"IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = '{SCHEMA}') "
        f"EXEC('CREATE SCHEMA [{SCHEMA}]');"
    )
    dst_ctrl.commit()
    dst_ctrl.close()

    separator("Copying")
    overall_start = time.perf_counter()
    results: list[dict] = []

    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = {pool.submit(copy_table, t): t for t in tables}
        for future in as_completed(futures):
            results.append(future.result())

    overall_elapsed = time.perf_counter() - overall_start
    separator("Summary")

    ok_results   = sorted([r for r in results if not r["error"]],
                          key=lambda x: x["table"])
    fail_results = sorted([r for r in results if r["error"]],
                          key=lambda x: x["table"])
    total_rows   = sum(r["rows"] for r in ok_results)

    for r in ok_results:
        rps = r["rows"] / r["elapsed"] if r["elapsed"] else 0
        log("OK",
            f"{r['table']:<48} {r['rows']:>8,} rows  "
            f"{r['elapsed']:>5.1f}s  {rps:>10,.0f} rows/s")

    for r in fail_results:
        log("ERR", f"{r['table']:<48} FAILED: {r['error']}")

    separator()
    log("OK",   f"Tables copied : {len(ok_results)} / {len(tables)}")
    log("INFO", f"Total rows    : {total_rows:,}")
    log("INFO", f"Wall time     : {overall_elapsed:.1f}s")
    if overall_elapsed > 0 and total_rows > 0:
        log("INFO", f"Effective rate: {total_rows / overall_elapsed:,.0f} rows/s "
                    f"({args.workers} workers)")
    if fail_results:
        log("ERR", f"Failed        : {len(fail_results)} table(s)")
    separator()


if __name__ == "__main__":
    main()