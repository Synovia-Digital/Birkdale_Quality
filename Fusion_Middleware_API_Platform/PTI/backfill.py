"""
================================================================================
PTI GAP-FILL SCRIPT  —  Fusion Integration Platform
================================================================================
Version : 1.0.0
Created : 2026-04-09

WHAT IT DOES
------------
1. Inspects Raw.PTI_Jobs for missing days in the last 6 weeks
2. For each gap day, calls POST /Job/JobSearchParameters (1-day window)
3. Writes parent job fields → Raw.PTI_Jobs
4. Writes child entities separately into their own tables:
       Raw.PTI_Jobs_jobBarcodes
       Raw.PTI_Jobs_jobGoods
       Raw.PTI_Jobs_jobStages
       Raw.PTI_Jobs_jobCharge
       Raw.PTI_Jobs_extensiblePropertyCollection
5. Also upserts into PTI.RAW_Job  and  PTI.Inbound_Job_Processed
6. 1-second pause between each day batch
7. Console progress on every step

CHILD ENTITY LINK
-----------------
All child tables carry:  _raw_id, jobNumber, _list_index
Child tables for jobGoods also carry goods-level sub-arrays
(goodsBarcodes, jobPalletDetail) as JSON strings.

USAGE
-----
    python pti_gap_fill.py              # dry-run: shows gaps, does NOT fix
    python pti_gap_fill.py --fix        # finds gaps and fills them
    python pti_gap_fill.py --days 14    # look back 14 days instead of 42
    python pti_gap_fill.py --fix --days 14
================================================================================
"""

import argparse
import json
import os
import sys
import time
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import pyodbc
import requests
from requests.exceptions import ReadTimeout

# ─────────────────────────────────────────────────────────────────────────────
# CONFIG
# ─────────────────────────────────────────────────────────────────────────────
SCRIPT_VERSION  = "1.0.0"
JOB_CODE        = "PTI_GAP_FILL"
PRINCIPAL_CODE  = "PLE"
APP_CODE        = "PTI"
ENV_CODE        = "PROD"

BASE_URL        = "https://as17.mandata.co.uk/Mandata.ImportExport.Engine.Core"
API_USERNAME    = "Primeline"
API_PASSWORD    = "Primeline$10"

PAGE_SIZE       = 200
CONNECT_TIMEOUT = 10
READ_TIMEOUT    = 300
DAY_PAUSE_SECS  = 1       # pause between day batches
PAGE_PAUSE_SECS = 2       # pause between pages within a day
MAX_RETRY       = 3

CONN_STR = (
    "DRIVER={ODBC Driver 17 for SQL Server};"
    "SERVER=tcp:futureworks-sdi-db.database.windows.net,1433;"
    "DATABASE=Fusion_Integration_Platform;"
    "UID=SynFW_DB;"
    "PWD=Futur3w0rks;"
    "Encrypt=yes;"
    "TrustServerCertificate=no;"
    "Connection Timeout=30;"
)

RAW_SCHEMA  = "Raw"
RAW_PARENT  = "PTI_Jobs"

# Child list keys and their target tables
CHILD_KEYS = [
    "jobBarcodes",
    "jobGoods",
    "jobStages",
    "jobCharge",
    "extensiblePropertyCollection",
]

# ─────────────────────────────────────────────────────────────────────────────
# HELPERS
# ─────────────────────────────────────────────────────────────────────────────

def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def banner(text: str, char: str = "─"):
    width = 68
    print(f"\n{char * width}")
    print(f"  {text}")
    print(f"{char * width}")


def progress(msg: str):
    ts = utcnow().strftime("%H:%M:%S")
    print(f"  [{ts}] {msg}")


# ─────────────────────────────────────────────────────────────────────────────
# DATABASE
# ─────────────────────────────────────────────────────────────────────────────

def connect_db() -> pyodbc.Connection:
    for attempt in range(3):
        try:
            return pyodbc.connect(CONN_STR)
        except pyodbc.OperationalError as e:
            if attempt == 2:
                raise
            print(f"  DB connect failed (attempt {attempt+1}) — retrying...")
            time.sleep(5)


def _sql_type(value: Any) -> str:
    if isinstance(value, bool):  return "BIT"
    if isinstance(value, int):   return "BIGINT"
    if isinstance(value, float): return "FLOAT"
    return "NVARCHAR(MAX)"


def ensure_column(conn, schema: str, table: str, col: str, sql_type: str):
    cur = conn.cursor()
    cur.execute(
        """
        SELECT 1
        FROM   sys.columns c
        JOIN   sys.tables  t ON c.object_id = t.object_id
        JOIN   sys.schemas s ON t.schema_id = s.schema_id
        WHERE  s.name = ? AND t.name = ? AND c.name = ?
        """,
        schema, table, col
    )
    if cur.fetchone() is None:
        cur.execute(
            f"ALTER TABLE [{schema}].[{table}] ADD [{col}] {sql_type} NULL"
        )
        conn.commit()
    cur.close()


def table_exists(conn, schema: str, table: str) -> bool:
    cur = conn.cursor()
    cur.execute(
        """
        SELECT 1 FROM sys.tables t
        JOIN sys.schemas s ON t.schema_id = s.schema_id
        WHERE s.name = ? AND t.name = ?
        """,
        schema, table
    )
    exists = cur.fetchone() is not None
    cur.close()
    return exists


def ensure_parent_table(conn):
    if table_exists(conn, RAW_SCHEMA, RAW_PARENT):
        return
    cur = conn.cursor()
    cur.execute(
        f"""
        CREATE TABLE [{RAW_SCHEMA}].[{RAW_PARENT}] (
            [_raw_id]      BIGINT IDENTITY(1,1) PRIMARY KEY,
            [_run_id]      BIGINT       NULL,
            [_ingested_at] DATETIME2    NOT NULL DEFAULT GETUTCDATE(),
            [_window_date] DATE         NULL,
            [jobNumber]    NVARCHAR(50) NULL
        )
        """
    )
    conn.commit()
    cur.close()
    progress(f"Created {RAW_SCHEMA}.{RAW_PARENT}")


def ensure_child_table(conn, child_key: str):
    table = f"{RAW_PARENT}_{child_key}"
    if table_exists(conn, RAW_SCHEMA, table):
        return
    cur = conn.cursor()
    cur.execute(
        f"""
        CREATE TABLE [{RAW_SCHEMA}].[{table}] (
            [_child_id]    BIGINT IDENTITY(1,1) PRIMARY KEY,
            [_raw_id]      BIGINT       NULL,
            [_ingested_at] DATETIME2    NOT NULL DEFAULT GETUTCDATE(),
            [jobNumber]    NVARCHAR(50) NULL,
            [_list_index]  INT          NULL
        )
        """
    )
    conn.commit()
    cur.close()
    progress(f"Created {RAW_SCHEMA}.{table}")


# ─────────────────────────────────────────────────────────────────────────────
# GAP DETECTION  —  last N weeks in Raw.PTI_Jobs._window_date
# ─────────────────────────────────────────────────────────────────────────────

def inspect_raw_table(conn) -> Dict:
    """
    Return summary stats from both Raw.PTI_Jobs (_window_date) and
    PTI.RAW_Job (__lastModifiedDate).  PTI.RAW_Job is the authoritative
    source — the main pipeline writes there even when Raw.PTI_Jobs is
    empty/not yet seeded.
    """
    stats = {
        "raw_exists":       False,
        "raw_row_count":    0,
        "raw_min_date":     None,
        "raw_max_date":     None,
        "pti_row_count":    0,
        "pti_min_modified": None,
        "pti_max_modified": None,
    }

    # Raw.PTI_Jobs
    if table_exists(conn, RAW_SCHEMA, RAW_PARENT):
        stats["raw_exists"] = True
        cur = conn.cursor()
        cur.execute(
            """
            SELECT COUNT(*),
                   MIN(CAST(_window_date AS DATE)),
                   MAX(CAST(_window_date AS DATE))
            FROM   Raw.PTI_Jobs
            WHERE  _window_date IS NOT NULL
            """
        )
        row = cur.fetchone()
        cur.close()
        if row and row[0]:
            stats["raw_row_count"] = row[0]
            stats["raw_min_date"]  = row[1]
            stats["raw_max_date"]  = row[2]

    # PTI.RAW_Job — always check this, it is the authoritative source
    try:
        cur = conn.cursor()
        cur.execute(
            """
            SELECT COUNT(*),
                   MIN(CAST(__lastModifiedDate AS DATE)),
                   MAX(CAST(__lastModifiedDate AS DATE))
            FROM   PTI.RAW_Job
            WHERE  __lastModifiedDate IS NOT NULL
            """
        )
        row = cur.fetchone()
        cur.close()
        if row and row[0]:
            stats["pti_row_count"]    = row[0]
            stats["pti_min_modified"] = row[1]
            stats["pti_max_modified"] = row[2]
    except Exception:
        pass

    return stats


def find_gaps(conn, lookback_days: int) -> List[date]:
    """
    Returns sorted list of dates in the lookback window that have no rows
    in PTI.RAW_Job.__lastModifiedDate, excluding today (incomplete day).

    PTI.RAW_Job is the authoritative source — the main pipeline always
    writes there.  Raw.PTI_Jobs may be empty if the gap-fill has not run yet.

    Spine anchored on the LATER of:
      - lookback start  (today minus lookback_days)
      - earliest __lastModifiedDate in PTI.RAW_Job
    """
    today          = utcnow().date()
    lookback_start = today - timedelta(days=lookback_days)

    # Anchor on the earliest date present in PTI.RAW_Job
    cur = conn.cursor()
    try:
        cur.execute(
            """
            SELECT MIN(CAST(__lastModifiedDate AS DATE))
            FROM   PTI.RAW_Job
            WHERE  __lastModifiedDate IS NOT NULL
            """
        )
        row = cur.fetchone()
        earliest_pti = row[0] if (row and row[0]) else None
    except Exception:
        earliest_pti = None
    finally:
        cur.close()

    if earliest_pti is None:
        progress("  PTI.RAW_Job has no __lastModifiedDate data yet — nothing to scan.")
        return []

    spine_start = max(lookback_start, earliest_pti)

    cur = conn.cursor()
    cur.execute(
        """
        WITH spine AS (
            SELECT CAST(? AS DATE) AS d
            UNION ALL
            SELECT DATEADD(DAY, 1, d)
            FROM   spine
            WHERE  d < CAST(? AS DATE)
        ),
        present AS (
            SELECT DISTINCT CAST(__lastModifiedDate AS DATE) AS present_date
            FROM   PTI.RAW_Job
            WHERE  __lastModifiedDate >= ?
              AND  __lastModifiedDate <  ?
        )
        SELECT s.d
        FROM   spine   s
        LEFT   JOIN present p ON p.present_date = s.d
        WHERE  p.present_date IS NULL
        ORDER  BY s.d
        OPTION (MAXRECURSION 500)
        """,
        spine_start, today,
        spine_start, today
    )
    gaps = [r[0] for r in cur.fetchall()]
    cur.close()
    return gaps


# ─────────────────────────────────────────────────────────────────────────────
# API
# ─────────────────────────────────────────────────────────────────────────────

def authenticate() -> str:
    progress("Authenticating with Mandata API...")
    r = requests.post(
        f"{BASE_URL}/Authentication/login",
        json={"username": API_USERNAME, "password": API_PASSWORD},
        timeout=(CONNECT_TIMEOUT, READ_TIMEOUT)
    )
    r.raise_for_status()
    progress("  ✓ Authenticated")
    return r.json()["token"]


def api_post(url: str, payload: Dict, headers: Dict) -> Optional[requests.Response]:
    """POST with retry; returns None on final timeout."""
    for attempt in range(MAX_RETRY + 1):
        try:
            r = requests.post(
                url, headers=headers, json=payload,
                timeout=(CONNECT_TIMEOUT, READ_TIMEOUT)
            )
            if r.status_code in (401, 403):
                progress("  Token expired — re-authenticating...")
                headers["Authorization"] = f"Bearer {authenticate()}"
                continue
            r.raise_for_status()
            return r
        except ReadTimeout:
            if attempt == MAX_RETRY:
                return None
            wait = 15 * (attempt + 1)
            progress(f"  ⏳ Timeout (attempt {attempt+1}/{MAX_RETRY}) — waiting {wait}s...")
            time.sleep(wait)
    return None


def fetch_jobs_for_day(day: date, headers: Dict) -> Tuple[List[Dict], int]:
    """
    Fetch all jobs modified on <day> via paginated POST.
    Returns (jobs_list, api_call_count).
    """
    start_dt = datetime(day.year, day.month, day.day, 0, 0, 0)
    end_dt   = start_dt + timedelta(days=1)
    page     = 1
    all_jobs = []
    calls    = 0

    while True:
        payload = {
            "lastModifiedDateFrom": start_dt.strftime("%Y-%m-%dT%H:%M:%S"),
            "lastModifiedDateTo":   end_dt.strftime("%Y-%m-%dT%H:%M:%S"),
            "pageNumber": page,
            "pageSize":   PAGE_SIZE,
        }

        r = api_post(f"{BASE_URL}/Job/JobSearchParameters", payload, headers)
        calls += 1

        if r is None:
            progress(f"  ✗ Timed out fetching {day} page {page} — skipping day")
            return [], calls

        data  = r.json()
        items = data.get("items", []) if isinstance(data, dict) else (data or [])

        if not items:
            break

        all_jobs.extend(items)

        if len(items) < PAGE_SIZE:
            break

        page += 1
        time.sleep(PAGE_PAUSE_SECS)

    return all_jobs, calls


# ─────────────────────────────────────────────────────────────────────────────
# FLATTEN / COERCE
# ─────────────────────────────────────────────────────────────────────────────

def flatten_dict(d: Dict, parent: str = "", sep: str = "__") -> Dict:
    out = {}
    for k, v in d.items():
        key = f"{parent}{sep}{k}" if parent else k
        if isinstance(v, dict):
            out.update(flatten_dict(v, key, sep))
        else:
            out[key] = v
    return out


def split_job(job: Dict) -> Tuple[Dict, Dict[str, List]]:
    """Split into flat scalar/dict fields vs named child lists."""
    flat: Dict             = {}
    children: Dict[str, List] = {}

    for k, v in flatten_dict(job).items():
        if isinstance(v, list):
            children[k] = v
        else:
            flat[k] = v

    return flat, children


def coerce(v: Any) -> Any:
    if isinstance(v, (dict, list)):
        return json.dumps(v, default=str)
    return v


# ─────────────────────────────────────────────────────────────────────────────
# WRITE — PARENT
# ─────────────────────────────────────────────────────────────────────────────

def write_parent(conn, flat: Dict, job_number: str, window_date: date) -> int:
    """
    Insert one row into Raw.PTI_Jobs.
    Ensures columns exist, returns _raw_id.
    """
    flat["_ingested_at"] = utcnow()
    flat["_window_date"] = window_date
    flat["jobNumber"]    = job_number

    for col, val in flat.items():
        ensure_column(conn, RAW_SCHEMA, RAW_PARENT, col, _sql_type(val))

    cols    = list(flat.keys())
    col_sql = ", ".join(f"[{c}]" for c in cols)
    params  = ", ".join("?" for _ in cols)
    vals    = tuple(coerce(flat[c]) for c in cols)

    cur = conn.cursor()
    cur.execute(
        f"INSERT INTO [{RAW_SCHEMA}].[{RAW_PARENT}] ({col_sql}) "
        f"OUTPUT INSERTED._raw_id VALUES ({params})",
        vals
    )
    raw_id = cur.fetchone()[0]
    conn.commit()
    cur.close()
    return raw_id


# ─────────────────────────────────────────────────────────────────────────────
# WRITE — CHILD TABLES  (jobBarcodes, jobGoods, jobStages, jobCharge, etc.)
# ─────────────────────────────────────────────────────────────────────────────

def write_children(conn, children: Dict[str, List],
                   raw_id: int, job_number: str):
    """
    Write each child list into its own Raw.PTI_Jobs_<key> table.
    Any sub-arrays inside a child element are JSON-stringified.
    """
    for list_key, items in children.items():
        if not isinstance(items, list) or not items:
            continue

        child_table = f"{RAW_PARENT}_{list_key}"
        ensure_child_table(conn, list_key)

        cur = conn.cursor()
        for idx, child in enumerate(items):
            # Normalise to flat dict
            if isinstance(child, dict):
                child_flat = flatten_dict(child)
                # Any nested arrays inside child → JSON string
                child_flat = {
                    k: json.dumps(v, default=str) if isinstance(v, list) else v
                    for k, v in child_flat.items()
                }
            elif isinstance(child, (str, int, float, bool)):
                child_flat = {"value": child}
            else:
                child_flat = {"value": json.dumps(child, default=str)}

            # Ensure columns
            for col, val in child_flat.items():
                ensure_column(conn, RAW_SCHEMA, child_table, col, _sql_type(val))

            # Link back to parent
            child_flat["_raw_id"]      = raw_id
            child_flat["_ingested_at"] = utcnow()
            child_flat["jobNumber"]    = job_number
            child_flat["_list_index"]  = idx

            c_cols   = list(child_flat.keys())
            c_sql    = ", ".join(f"[{c}]" for c in c_cols)
            c_params = ", ".join("?" for _ in c_cols)
            c_vals   = tuple(coerce(child_flat[c]) for c in c_cols)

            cur.execute(
                f"INSERT INTO [{RAW_SCHEMA}].[{child_table}] ({c_sql}) "
                f"VALUES ({c_params})",
                c_vals
            )

        conn.commit()
        cur.close()


# ─────────────────────────────────────────────────────────────────────────────
# WRITE — PTI.RAW_Job  (curate)
# ─────────────────────────────────────────────────────────────────────────────

def write_pti_raw(conn, job: Dict):
    job_number = job.get("jobNumber")
    if not job_number:
        return

    flat: Dict = {}
    for k, v in job.items():
        if isinstance(v, dict):
            for fk, fv in flatten_dict(v, k).items():
                flat[fk] = fv if not isinstance(fv, (dict, list)) \
                           else json.dumps(fv, default=str)
        elif isinstance(v, list):
            flat[k] = json.dumps(v, default=str)
        else:
            flat[k] = v

    flat["__extractionDate"]   = utcnow().date()
    flat["__lastModifiedDate"] = job.get("lastModifiedDate")
    flat["synProcessed"]       = False

    for col, val in flat.items():
        ensure_column(conn, "PTI", "RAW_Job", col, _sql_type(val))

    cur = conn.cursor()
    cur.execute("DELETE FROM PTI.RAW_Job WHERE jobNumber = ?", job_number)

    cols    = list(flat.keys())
    col_sql = ", ".join(f"[{c}]" for c in cols)
    params  = ", ".join("?" for _ in cols)
    cur.execute(
        f"INSERT INTO PTI.RAW_Job ({col_sql}) VALUES ({params})",
        tuple(coerce(flat[c]) for c in cols)
    )
    conn.commit()
    cur.close()


# ─────────────────────────────────────────────────────────────────────────────
# WRITE — PTI.Inbound_Job_Processed  (enrich)
# ─────────────────────────────────────────────────────────────────────────────

def write_pti_enriched(conn, job: Dict):
    job_number = job.get("jobNumber")
    if not job_number:
        return

    row = {
        "id":                         job.get("id"),
        "jobNumber":                  job_number,
        "customerId":                 job.get("customerId"),
        "invoiceToCustomerId":        job.get("invoiceToCustomerId"),
        "customerContactId":          job.get("customerContactId"),
        "depotId":                    job.get("depotId"),
        "jobTypeId":                  job.get("jobTypeId"),
        "deliveryTypeId":             job.get("deliveryTypeId"),
        "workTypeId":                 job.get("workTypeId"),
        "orderNumber":                job.get("orderNumber"),
        "ref2":                       job.get("ref2"),
        "ref3":                       job.get("ref3"),
        "diaryNote":                  job.get("diaryNote"),
        "collectionLocationId":       job.get("collectionLocationId"),
        "collectionAddress1":         job.get("collectionAddress1"),
        "collectionAddress2":         job.get("collectionAddress2"),
        "collectionAddress3":         job.get("collectionAddress3"),
        "collectionAddress4":         job.get("collectionAddress4"),
        "collectionAddress5":         job.get("collectionAddress5"),
        "collectionPostcode":         job.get("collectionPostcode"),
        "collectionCountryId":        job.get("collectionCountryId"),
        "collectionAreaCodeId":       job.get("collectionAreaCodeId"),
        "collectionDate":             job.get("collectionDate"),
        "collectionTimeType":         str(job.get("collectionTimeType") or ""),
        "collectionInstructions":     job.get("collectionInstructions"),
        "collectionAddressContactId": job.get("collectionAddressContactId"),
        "deliveryAddress1":           job.get("deliveryAddress1"),
        "deliveryAddress2":           job.get("deliveryAddress2"),
        "deliveryAddress3":           job.get("deliveryAddress3"),
        "deliveryAddress5":           job.get("deliveryAddress5"),
        "deliveryPostcode":           job.get("deliveryPostcode"),
        "deliveryCountryId":          job.get("deliveryCountryId"),
        "deliveryDate":               job.get("deliveryDate"),
        "deliveryTimeType":           str(job.get("deliveryTimeType") or ""),
        "deliveryTime1":              job.get("deliveryTime1"),
        "deliveryInstructions":       job.get("deliveryInstructions"),
        "distanceInMiles":            job.get("distanceInMiles"),
        "distanceInKilometres":       job.get("distanceInKilometres"),
        "totalExtraCharges":          job.get("totalExtraCharges"),
        "jobNotes":                   job.get("jobNotes"),
        "cancelledReason":            job.get("cancelledReason"),
        "__extractionDate":           utcnow().date(),
        "loadedAt":                   utcnow(),
    }

    for col, val in row.items():
        ensure_column(conn, "PTI", "Inbound_Job_Processed", col, _sql_type(val))

    cur = conn.cursor()
    cur.execute(
        "DELETE FROM PTI.Inbound_Job_Processed WHERE jobNumber = ?", job_number
    )
    cols    = list(row.keys())
    col_sql = ", ".join(f"[{c}]" for c in cols)
    params  = ", ".join("?" for _ in cols)
    cur.execute(
        f"INSERT INTO PTI.Inbound_Job_Processed ({col_sql}) VALUES ({params})",
        tuple(coerce(row[c]) for c in cols)
    )
    conn.commit()
    cur.close()


# ─────────────────────────────────────────────────────────────────────────────
# PROCESS ONE DAY
# ─────────────────────────────────────────────────────────────────────────────

def process_day(conn, day: date, headers: Dict, dry_run: bool) -> Dict:
    """
    Fetch and write all jobs for one day.
    Returns a stats dict.
    """
    stats = {
        "date":        day,
        "api_calls":   0,
        "jobs_found":  0,
        "raw_written": 0,
        "barcodes":    0,
        "goods":       0,
        "stages":      0,
        "charges":     0,
        "props":       0,
        "skipped":     False,
        "error":       None,
    }

    jobs, calls = fetch_jobs_for_day(day, headers)
    stats["api_calls"] = calls

    if jobs is None or (isinstance(jobs, list) and len(jobs) == 0 and calls > 0):
        # Timed out or empty
        if calls > 0 and not jobs:
            stats["skipped"] = True
        return stats

    stats["jobs_found"] = len(jobs)

    if dry_run:
        return stats

    for job in jobs:
        job_number = str(job.get("jobNumber", "") or "")
        if not job_number:
            continue

        # Split flat fields from child lists
        flat, children = split_job(job)

        # 1. Raw.PTI_Jobs parent
        try:
            raw_id = write_parent(conn, flat, job_number, day)
            stats["raw_written"] += 1
        except Exception as e:
            stats["error"] = f"parent write failed for {job_number}: {e}"
            continue

        # 2. Child tables — tracked separately per entity type
        child_counts = {
            "jobBarcodes":                  0,
            "jobGoods":                     0,
            "jobStages":                    0,
            "jobCharge":                    0,
            "extensiblePropertyCollection": 0,
        }

        for list_key, items in children.items():
            if isinstance(items, list):
                child_counts[list_key] = len(items)

        write_children(conn, children, raw_id, job_number)

        stats["barcodes"] += child_counts.get("jobBarcodes", 0)
        stats["goods"]    += child_counts.get("jobGoods", 0)
        stats["stages"]   += child_counts.get("jobStages", 0)
        stats["charges"]  += child_counts.get("jobCharge", 0)
        stats["props"]    += child_counts.get("extensiblePropertyCollection", 0)

        # 3. PTI.RAW_Job curate
        try:
            write_pti_raw(conn, job)
        except Exception as e:
            stats["error"] = f"PTI.RAW_Job write failed for {job_number}: {e}"

        # 4. PTI.Inbound_Job_Processed enrich
        try:
            write_pti_enriched(conn, job)
        except Exception as e:
            stats["error"] = f"PTI.Inbound_Job_Processed write failed for {job_number}: {e}"

    return stats


# ─────────────────────────────────────────────────────────────────────────────
# MAIN
# ─────────────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(
        description="PTI gap-fill: check last N days and back-fill missing ones"
    )
    parser.add_argument(
        "--fix",  action="store_true",
        help="Actually fetch and write data (default is dry-run / report only)"
    )
    parser.add_argument(
        "--days", type=int, default=42,
        help="How many days back to check (default: 42 = 6 weeks)"
    )
    args = parser.parse_args()

    dry_run      = not args.fix
    lookback     = args.days
    mode_label   = "DRY-RUN (report only)" if dry_run else "FIX MODE (writing to DB)"

    print("=" * 68)
    print(f"  PTI GAP-FILL SCRIPT  v{SCRIPT_VERSION}")
    print(f"  {utcnow().strftime('%Y-%m-%d %H:%M:%S')} UTC  |  {mode_label}")
    print(f"  Lookback: {lookback} days  ({utcnow().date() - timedelta(days=lookback)} → {utcnow().date() - timedelta(days=1)})")
    print("=" * 68)

    # ── Connect ────────────────────────────────────────────────────────
    progress("Connecting to database...")
    conn = connect_db()
    progress("  ✓ Connected")

    # ── Ensure tables ──────────────────────────────────────────────────
    if not dry_run:
        ensure_parent_table(conn)
        for key in CHILD_KEYS:
            ensure_child_table(conn, key)

    # ── Inspect what is actually in both tables ────────────────────────
    banner("DATA STATUS")
    info = inspect_raw_table(conn)

    progress("  Raw.PTI_Jobs (landing):")
    if not info["raw_exists"]:
        progress("    Table does not exist yet (will be created on --fix)")
    elif info["raw_row_count"] == 0:
        progress("    Exists but EMPTY — gap-fill has not run yet")
    else:
        progress(f"    Rows     : {info['raw_row_count']:,}")
        progress(f"    Earliest : {info['raw_min_date']}")
        progress(f"    Latest   : {info['raw_max_date']}")

    print()
    progress("  PTI.RAW_Job (curated — authoritative source for gap detection):")
    if info["pti_row_count"] == 0:
        progress("    No rows with __lastModifiedDate — cannot determine gaps.")
        progress("    Run pti_job_pipeline.py first to seed PTI.RAW_Job.")
        conn.close()
        return

    progress(f"    Rows     : {info['pti_row_count']:,}")
    progress(f"    Earliest : {info['pti_min_modified']}")
    progress(f"    Latest   : {info['pti_max_modified']}")

    # ── Find gaps ──────────────────────────────────────────────────────
    banner("GAP DETECTION  —  PTI.RAW_Job.__lastModifiedDate")
    progress(f"Scanning last {lookback} days, anchored on earliest data in PTI.RAW_Job...")

    gaps = find_gaps(conn, lookback)

    if not gaps:
        progress("✅  No gaps found — PTI.RAW_Job is complete for this window.")
        conn.close()
        return

    progress(f"  Found {len(gaps)} missing day(s) between {gaps[0]} and {gaps[-1]}:")
    for g in gaps:
        print(f"       ⚠  {g}")

    if dry_run:
        banner("DRY-RUN COMPLETE")
        print(f"  {len(gaps)} gap(s) found.")
        print("  Run with --fix to back-fill them.\n")
        conn.close()
        return

    # ── Back-fill gaps ─────────────────────────────────────────────────
    banner("BACK-FILL  —  fetching & writing gap days")

    token   = authenticate()
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept":        "application/json",
        "Content-Type":  "application/json",
    }

    total_jobs     = 0
    total_barcodes = 0
    total_goods    = 0
    total_stages   = 0
    skipped        = []
    errors         = []

    for i, day in enumerate(gaps, 1):
        print()
        progress(f"Day {i}/{len(gaps)}  {day}  ──────────────────────────")

        stats = process_day(conn, day, headers, dry_run=False)

        if stats["skipped"]:
            progress(f"  ⏭  Timed out — skipped")
            skipped.append(day)
            time.sleep(DAY_PAUSE_SECS)
            continue

        if stats["error"]:
            progress(f"  ⚠  Error: {stats['error']}")
            errors.append((day, stats["error"]))

        progress(
            f"  API calls : {stats['api_calls']}  |  "
            f"Jobs found: {stats['jobs_found']}"
        )
        progress(
            f"  Written   : {stats['raw_written']} parent rows"
        )
        progress(
            f"  Children  : "
            f"barcodes={stats['barcodes']}  "
            f"goods={stats['goods']}  "
            f"stages={stats['stages']}  "
            f"charges={stats['charges']}  "
            f"props={stats['props']}"
        )

        total_jobs     += stats["jobs_found"]
        total_barcodes += stats["barcodes"]
        total_goods    += stats["goods"]
        total_stages   += stats["stages"]

        # Pause between days
        if i < len(gaps):
            time.sleep(DAY_PAUSE_SECS)

    # ── Summary ────────────────────────────────────────────────────────
    banner("SUMMARY", char="═")
    print(f"  Gap days found     : {len(gaps)}")
    print(f"  Days filled        : {len(gaps) - len(skipped) - len(errors)}")
    print(f"  Days skipped (TO)  : {len(skipped)}")
    print(f"  Days with errors   : {len(errors)}")
    print()
    print(f"  Total jobs written : {total_jobs:,}")
    print(f"  Total barcodes     : {total_barcodes:,}")
    print(f"  Total goods rows   : {total_goods:,}")
    print(f"  Total stages rows  : {total_stages:,}")

    if skipped:
        print(f"\n  Timed-out days (re-run to retry):")
        for d in skipped:
            print(f"    {d}")

    if errors:
        print(f"\n  Error days:")
        for d, e in errors:
            print(f"    {d}  →  {e[:80]}")

    print()

    conn.close()


if __name__ == "__main__":
    main()
