#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# =============================================================================
# Fusion Integration Platform — SmartRoutes Data Enrichment
# -----------------------------------------------------------------------------
# Product      : Fusion Integration Platform
# Module       : SmartRoutes Step 3 — API Enrichment & Asset Harvest
# Version      : 1.1.0
# Copyright    : © Synovia Digital
#
# Description
# -----------
# Step 3 of the SmartRoutes integration pipeline.
#
# Reads unprocessed events from SMR.Events (Fusion_Integration_Platform),
# calls the SmartRoutes API to enrich each event with the full object graph
# (order, stops, route, plan, customer, vehicle, questionnaires, assets),
# writes enriched data to SMF.* tables (Fusion_Express_Production), and
# produces a detailed Excel analysis workbook capturing every API call,
# asset, and status change made during the run.
#
# Pipeline position
# -----------------
#   Step 1 — Sync_SmartRoutes_Incremental.py
#             SmartRoutes API → RAW.SMR_Orders / RAW.SMR_OrderStops
#
#   Step 2 — SMR_Curate.py
#             RAW → SMR.Events / SMR.OrderStatus / SMR.OrderStatusLog
#
#   Step 3 — SMR_Enrich.py  (THIS SCRIPT)
#             SMR.Events → full API enrichment → SMF.* tables
#             All API calls logged → API.CallLog
#             Run logged          → API.JobRuns
#             Analysis output     → Excel workbook
#
# Data sources
# ------------
#   Platform DB (Fusion_Integration_Platform)
#     READ : SMR.Events            — curated events to process
#     READ : CFG.Credentials       — API keys per region/principal
#     READ : CFG.Environments      — base URLs
#     WRITE: API.JobRuns           — run lifecycle
#     WRITE: API.CallLog           — every HTTP request
#     WRITE: LOG.Events            — info / error narrative
#
#   SMF DB (Fusion_Integration_Platform)
#     WRITE: SMR.*                 — enrichment tables
#             Orders, Stops, Routes, Plans, Customers, Vehicles,
#             Questionnaire_Submissions, Binary_Assets, Status_Changes,
#             Sync_Batches, Sync_API_Log, Zone_Lookups, Ref_* (6 tables)
#             + all child tables
#
# Credentials
# -----------
#   API keys read from CFG.Credentials (AppCode='SMR', Active=1)
#   No JSON config file required — SMR_config.json is retired.
#
# Config
# ------
#   D:\Configuration\Fusion.ini    [database]  → Fusion_Integration_Platform
#   D:\Configuration\Fusion_Express_Production.ini  [database] → SMF DB
#                                               [paths]    → log_dir, asset_dir
#
# Excel output
# ------------
#   D:\SMR_APR\Analysis\SMR_Enrich_YYYYMMDD_HHMMSS.xlsx
#   Sheets: Summary | Events | API Calls | Assets | Status Changes | Errors
#   Built in real-time during the run; saved on completion or error.
#
# Run flags
# ---------
#   --region ROI|NI       Process one region only (default: all active)
#   --reprocess           Re-process events already enriched
#   --order 13192081      Single order number
#   --no-assets           Skip binary asset downloads
#   --no-excel            Skip Excel workbook generation
#
# Exit codes
# ----------
#   0  Success
#   1  Failure
# =============================================================================

from __future__ import annotations

import argparse
import configparser
import json
import logging
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

import pyodbc
from openpyxl import Workbook
from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
from openpyxl.utils import get_column_letter

# =============================================================================
#  CONSTANTS
# =============================================================================

PLATFORM_INI  = r"D:\Configuration\Fusion.ini"
SMF_INI       = r"D:\Configuration\Fusion_Express_Production.ini"
PLATFORM_DB   = "Fusion_Integration_Platform"

JOB_CODE      = "SMR_ENRICH"
APP_CODE      = "SMR"
APP_VERSION   = "1.0.0"

SCHEMA        = "SMR"

# When True: on first write to any table the script fetches its current
# column list from INFORMATION_SCHEMA and AUTO-ALTERs to add missing columns.
# Also auto-creates tables and child tables for nested entities.
# Set False once schema is stable.
AUTO_ALTER_SCHEMA = True

# =============================================================================
#  AZYRA EVENT MAPPING  (from Smartroutes_Specification.xlsx — "Smartroutes" tab)
#
#  Maps SmartRoutes Order_Status + failed_reason.reason → Azyra event code
#  with evidence requirements.
#
#  Status model:
#    DELIVERED  → "Completed Delivery"  — sig=REQUIRED, photo=REQUIRED, scan=REQUIRED
#    UNDELIVERED → check failed_reason.reason to get specific Azyra event
#    For unmatched reasons → "Failed Delivery" (generic)
# =============================================================================

AZYRA_EVENT_MAP: dict[str, dict] = {
    # Routine — successful outcomes
    "Delivered": {
        "smr_status":   "DELIVERED",
        "smr_reason":   None,
        "azyra_event":  "Delivered",
        "azyra_effect": "Completed Delivery",
        "type":         "Routine",
        "exceptional":  False,
        "sig":          "Required",
        "photo":        "Required",
        "scan":         "Required",
    },
    "Collected": {
        "smr_status":   "DELIVERED",
        "smr_reason":   "Collected",
        "azyra_event":  "Collected",
        "azyra_effect": "Completed Collection",
        "type":         "Routine",
        "exceptional":  False,
        "sig":          "Required",
        "photo":        "Optional",
        "scan":         "Required",
    },
    # Exceptions — failed delivery reasons
    "Carded": {
        "smr_status":   "UNDELIVERED",
        "smr_reason":   "Carded",
        "azyra_event":  "Carded",
        "azyra_effect": "Failed Delivery",
        "type":         "Exception",
        "exceptional":  True,
        "sig":          None,
        "photo":        "Required",
        "scan":         "Required",
    },
    "Closed": {
        "smr_status":   "UNDELIVERED",
        "smr_reason":   "Closed",
        "azyra_event":  "Closed",
        "azyra_effect": "Failed Delivery",
        "type":         "Exception",
        "exceptional":  True,
        "sig":          None,
        "photo":        "Required",
        "scan":         "Required",
    },
    "Refused": {
        "smr_status":   "UNDELIVERED",
        "smr_reason":   "Refused",
        "azyra_event":  "Refused",
        "azyra_effect": "Failed Delivery",
        "type":         "Exception",
        "exceptional":  True,
        "sig":          "Required",
        "photo":        "Required",
        "scan":         None,
    },
    "Driver Out of Hours": {
        "smr_status":   "UNDELIVERED",
        "smr_reason":   "Driver Out of Hours",
        "azyra_event":  "Driver Out of Hours",
        "azyra_effect": "Failed Delivery",
        "type":         "Exception",
        "exceptional":  True,
        "sig":          None,
        "photo":        None,
        "scan":         "Required",
    },
    "Ferry Delays": {
        "smr_status":   "UNDELIVERED",
        "smr_reason":   "Ferry Delays",
        "azyra_event":  "Ferry Delays",
        "azyra_effect": "Failed Delivery",
        "type":         "Exception",
        "exceptional":  True,
        "sig":          None,
        "photo":        None,
        "scan":         "Required",
    },
    "Force Majeure": {
        "smr_status":   "UNDELIVERED",
        "smr_reason":   "Force Majeure",
        "azyra_event":  "Force Majeure",
        "azyra_effect": "Failed Delivery",
        "type":         "Exception",
        "exceptional":  True,
        "sig":          None,
        "photo":        None,
        "scan":         "Required",
    },
    "Vehicle breakdown": {
        "smr_status":   "UNDELIVERED",
        "smr_reason":   "Vehicle breakdown",
        "azyra_event":  "Vehicle breakdown",
        "azyra_effect": "Failed Delivery",
        "type":         "Exception",
        "exceptional":  True,
        "sig":          None,
        "photo":        None,
        "scan":         "Required",
    },
    # Failed collection
    "Collection Not Ready": {
        "smr_status":   "UNDELIVERED",
        "smr_reason":   "Collection Not Ready",
        "azyra_event":  "Collection Not Ready",
        "azyra_effect": "Failed Collection",
        "type":         "Exception",
        "exceptional":  True,
        "sig":          "Required",
        "photo":        None,
        "scan":         None,
    },
    "Nothing to collect": {
        "smr_status":   "UNDELIVERED",
        "smr_reason":   "Nothing to collect",
        "azyra_event":  "Nothing to collect",
        "azyra_effect": "Failed Collection",
        "type":         "Exception",
        "exceptional":  True,
        "sig":          "Required",
        "photo":        None,
        "scan":         None,
    },
}


def classify_event(order_status: str, failed_reason: str = None) -> dict:
    """
    Classify a SmartRoutes event into its Azyra event definition.

    Returns the matching AZYRA_EVENT_MAP entry, or a generic fallback.
    Case-insensitive reason matching.
    """
    status = (order_status or "").strip().upper()

    if status == "DELIVERED":
        return AZYRA_EVENT_MAP.get("Delivered", {})

    # UNDELIVERED — match by reason text
    if failed_reason:
        reason_clean = failed_reason.strip()
        for key, mapping in AZYRA_EVENT_MAP.items():
            if (mapping.get("smr_reason") and
                    reason_clean.lower() == mapping["smr_reason"].lower()):
                return mapping

    # Generic fallback for unmatched UNDELIVERED
    return {
        "smr_status":   status,
        "smr_reason":   failed_reason,
        "azyra_event":  "Other",
        "azyra_effect": "Failed Delivery" if status == "UNDELIVERED" else status,
        "type":         "Exception",
        "exceptional":  True,
        "sig":          None,
        "photo":        None,
        "scan":         None,
    }




SLEEP_MS      = 150
MAX_RETRIES   = 4
DOWNLOAD_ASSETS = True
GENERATE_EXCEL  = True

EXCEL_OUT_DIR = Path(r"D:\SMR_APR\Analysis")
ASSET_BASE_DIR = Path(r"D:\Fusion_Hub\Express_Integration_Manager\Smart_Routes\Assets")
LOG_DIR       = Path(r"D:\Logs\SMR_Enrich")

# Fusion brand colours for Excel
C_NAVY    = "0D1B2A"
C_SLATE   = "1B3A5C"
C_PRIMARY = "1E88E5"
C_SKY     = "7EB8E8"
C_WHITE   = "FFFFFF"
C_LIGHT   = "EFF4FB"
C_GREEN   = "2E7D32"
C_AMBER   = "F57F17"
C_RED     = "B71C1C"

# =============================================================================
#  LOGGING SETUP
# =============================================================================

def setup_logging() -> str:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    lf = LOG_DIR / f"SMR_Enrich_{datetime.now():%Y%m%d_%H%M%S}.log"
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-7s | %(message)s",
        handlers=[
            logging.FileHandler(str(lf), encoding="utf-8"),
            logging.StreamHandler(sys.stdout)
        ])
    logging.info("SMR Data Enrichment v%s  [Step 3 of 3]", APP_VERSION)
    return str(lf)

# =============================================================================
#  DATABASE — two connections
# =============================================================================

class DbLayer:
    """Holds two connections: platform (logging/control) and SMF (enrichment)."""

    def __init__(self):
        self.platform = self._connect_ini(PLATFORM_INI, PLATFORM_DB)
        self.smf      = self._connect_smf()
        logging.info("DB: platform=%s  smf=%s",
                     PLATFORM_DB, self._smf_db_name())

    @staticmethod
    def _connect_ini(ini_path: str, db_override: str = None) -> pyodbc.Connection:
        ini = configparser.ConfigParser()
        ini.read(ini_path, encoding="utf-8")
        d = ini["database"]
        g = lambda k, v="": d.get(k, v).strip().strip('"').strip("'").strip("{}")
        db = db_override or g("database")
        conn_str = (
            f"DRIVER={{{g('driver','ODBC Driver 17 for SQL Server')}}};"
            f"SERVER={g('server')};DATABASE={db};"
            f"UID={g('user')};PWD={g('password')};"
            "Encrypt=yes;TrustServerCertificate=no;Connection Timeout=30;")
        conn = pyodbc.connect(conn_str, autocommit=False)
        return conn

    def _connect_smf(self) -> pyodbc.Connection:
        # SMR enrichment tables are in Fusion_Integration_Platform
        return self._connect_ini(PLATFORM_INI, PLATFORM_DB)

    def _smf_db_name(self) -> str:
        return PLATFORM_DB

    def get_credentials(self, region: str = None) -> list[dict]:
        """
        Return active SMR credentials from CFG.Credentials.
        If region is None, return all active credentials.
        Uses ActAs column to identify region label (ROI/NI).
        """
        cur = self.platform.cursor()
        sql = """
            SELECT c.PrincipalCode, c.EnvCode,
                   ISNULL(c.ActAs, 'ROI') AS Region,
                   c.ApiKey,
                   e.BaseUrl
            FROM   CFG.Credentials  c
            JOIN   CFG.Environments e
                   ON e.AppCode = c.AppCode AND e.EnvCode = c.EnvCode
            WHERE  c.AppCode = ? AND c.Active = 1
        """
        params = [APP_CODE]
        if region:
            sql += " AND ISNULL(c.ActAs, 'ROI') = ?"
            params.append(region)
        sql += " ORDER BY c.PrincipalCode"
        cur.execute(sql, params)
        rows = cur.fetchall()
        return [{"principal": r[0], "env": r[1],
                 "region": r[2], "api_key": r[3],
                 "base_url": r[4].rstrip("/")} for r in rows]

    def load_events(self, region: str, reprocess: bool,
                    order_filter: str = None) -> list[dict]:
        """
        Load unprocessed events from SMR.Events for the given region.
        Event_Processed = 0 means curated but not yet API-enriched.
        """
        cur = self.platform.cursor()
        where = ["e.Region = ?"]
        params: list = [region]
        # Only enrich terminal statuses — ROUTED/OPEN/PENDING have no POD data yet.
        # When status later changes (e.g. ROUTED → DELIVERED), Step 2 writes a
        # new SMR.Events row with Event_Processed=0 and Step 3 picks it up next run.
        where.append("e.Order_Status NOT IN ('ROUTED','OPEN','PENDING','CREATED')")

        if not reprocess:
            where.append("e.Event_Processed = 0")
        if order_filter:
            where.append("e.Order_Number = ?")
            params.append(order_filter)

        cur.execute(f"""
            SELECT e.EventId, e.Region,
                   e.Order_Id, e.Order_Number, e.Order_Status,
                   e.Customer_Id, e.Order_Created, e.Order_Updated,
                   e.Stop_Id, e.Stop_Order_Id,
                   e.Address, e.Postcode, e.Phone, e.Lat, e.Lng,
                   e.ActualCompletedTs, e.SignatureUrl,
                   e.Route_Id, e.RouteDate, e.TrackingLink, e.FailedReason
            FROM   SMR.Events e
            WHERE  {' AND '.join(where)}
            ORDER  BY e.Order_Id, e.EventId
        """, params)
        cols = [d[0] for d in cur.description]
        # Deduplicate by Order_Id — one API enrichment per order
        rows = {}
        for r in cur.fetchall():
            row = dict(zip(cols, r))
            oid = str(row["Order_Id"])
            if oid not in rows:
                rows[oid] = row
        result = list(rows.values())
        mode = "ALL" if reprocess else "unprocessed"
        logging.info("  [%s] %d orders to enrich (%s)", region, len(result), mode)
        return result

    def mark_events_processed(self, region: str, order_id: str) -> None:
        """Mark all events for this order+region as processed."""
        self.platform.cursor().execute(
            "UPDATE SMR.Events SET Event_Processed = 1 "
            "WHERE Region=? AND Order_Id=?",
            (region, int(order_id)))

    def commit_platform(self): self.platform.commit()
    def commit_smf(self):      self.smf.commit()
    def rollback_smf(self):
        try: self.smf.rollback()
        except Exception: pass

# =============================================================================
#  JOB RUN MANAGEMENT  (API.JobRuns)
# =============================================================================

class JobRun:
    def __init__(self, db: DbLayer, region: str, env: str):
        self.db     = db
        self.region = region
        self.run_id = self._start(env)
        logging.info("  [%s] JobRun started: run_id=%d", region, self.run_id)

    def _start(self, env: str) -> int:
        cur = self.db.platform.cursor()
        cur.execute(
            "INSERT INTO API.JobRuns "
            "(JobCode,PrincipalCode,AppCode,EnvCode,TriggerType,StartedAt,PythonScript) "
            "OUTPUT INSERTED.RunId "
            "VALUES (?,?,?,?,'SCHEDULED',SYSUTCDATETIME(),?)",
            (JOB_CODE, f"SMR_{self.region}", APP_CODE, env,
             f"SMR_Enrich.py v{APP_VERSION}"))
        run_id = cur.fetchone()[0]
        self.db.commit_platform()
        return run_id

    def complete(self, records_in: int, records_out: int,
                 error: str = None) -> None:
        status = "SUCCESS" if not error else "FAILED"
        self.db.platform.cursor().execute(
            "UPDATE API.JobRuns "
            "SET EndedAt=SYSUTCDATETIME(),Status=?,RecordsIn=?,RecordsOut=?,"
            "ErrorSummary=? WHERE RunId=?",
            (status, records_in, records_out,
             error[:2000] if error else None,
             self.run_id))
        self.db.commit_platform()
        logging.info("  [%s] JobRun %s: run_id=%d  in=%d  out=%d",
                     self.region, status, self.run_id, records_in, records_out)

# =============================================================================
#  API CALL LOGGING  (API.CallLog)
# =============================================================================

class CallLogger:
    def __init__(self, db: DbLayer, run_id: int, region: str, env: str):
        self.db      = db
        self.run_id  = run_id
        self.region  = region
        self.env     = env
        self.records: list[dict] = []    # for Excel sheet

    def log(self, endpoint_code: str, method: str, url: str,
            http_status: int, response_status: str,
            response_json: Any, duration_ms: int,
            order_ref: str = None, error: str = None,
            request_params: str = None) -> None:
        resp_str = (json.dumps(response_json)[:4000]
                    if response_json else None)
        self.db.platform.cursor().execute(
            "INSERT INTO API.CallLog "
            "(RunId,PrincipalCode,AppCode,EnvCode,EndpointCode,"
            "ExternalRef,HttpMethod,Url,RequestParams,"
            "HttpStatus,ResponseStatus,ResponseJson,"
            "DurationMs,ErrorDetail,CalledAt) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,SYSUTCDATETIME())",
            (self.run_id, f"SMR_{self.region}",
             APP_CODE, self.env, endpoint_code,
             order_ref, method, url[:2000], request_params,
             http_status, response_status, resp_str,
             duration_ms, (error or "")[:2000] or None))
        self.db.commit_platform()

        self.records.append({
            "RunId":     self.run_id,
            "Region":    self.region,
            "Endpoint":  endpoint_code,
            "Method":    method,
            "Url":       url,
            "Status":    http_status,
            "Response":  response_status,
            "Duration":  duration_ms,
            "OrderRef":  order_ref or "",
            "Error":     error or "",
            "CalledAt":  datetime.now(timezone.utc).isoformat(),
        })

# =============================================================================
#  HTTP CLIENT
# =============================================================================

class SmartRoutesClient:
    def __init__(self, base_url: str, api_key: str,
                 call_logger: CallLogger):
        self.base_url = base_url
        self.api_key  = api_key
        self.logger   = call_logger

    def _headers(self, binary: bool = False) -> dict:
        return {
            "x-access-key": self.api_key,
            "Accept": "image/*,*/*" if binary else "application/json",
            "User-Agent": f"FusionPlatform/{APP_VERSION}",
        }

    def get(self, path: str, params: dict = None,
            binary: bool = False, order_ref: str = None) -> Tuple[int, Any]:
        """Make a GET request, log to API.CallLog, return (status, data)."""
        qs  = ("?" + urllib.parse.urlencode(params)) if params else ""
        url = f"{self.base_url}/{path.lstrip('/')}{qs}"
        ep  = self._endpoint_code(path)

        logging.info("    → GET  %s", url)
        time.sleep(SLEEP_MS / 1000.0)

        for attempt in range(1, MAX_RETRIES + 1):
            t0 = time.monotonic()
            try:
                req = urllib.request.Request(
                    url, method="GET", headers=self._headers(binary))
                with urllib.request.urlopen(req, timeout=30) as r:
                    raw  = r.read()
                    st   = getattr(r, "status", 200)
                    dur  = int((time.monotonic() - t0) * 1000)
                    ct   = r.headers.get("Content-Type", "")

                    if binary or "image" in ct or "octet" in ct:
                        logging.info("    ← %s  %d bytes [binary]", st, len(raw))
                        self.logger.log(ep, "GET", url, st, "binary",
                                        None, dur, order_ref)
                        return st, raw

                    data = json.loads(raw.decode("utf-8"))
                    resp_status = (data.get("status") or "ok"
                                   if isinstance(data, dict) else "ok")
                    logging.info("    ← %s  %s", st,
                                 str(data)[:100] if not isinstance(data, dict)
                                 else f"keys={list(data.keys())[:6]}")
                    self.logger.log(ep, "GET", url, st, resp_status,
                                    data, dur, order_ref)
                    return st, data

            except urllib.error.HTTPError as e:
                dur = int((time.monotonic() - t0) * 1000)
                code = getattr(e, "code", 0)
                logging.warning("    ← HTTP %s (attempt %d/%d)", code, attempt, MAX_RETRIES)
                self.logger.log(ep, "GET", url, code, "error",
                                None, dur, order_ref, f"HTTP {code}")
                if code in (429, 500, 502, 503, 504) and attempt < MAX_RETRIES:
                    time.sleep(min(60, 2 ** attempt)); continue
                return code, {"_error": f"HTTP {code}"}

            except Exception as exc:
                dur = int((time.monotonic() - t0) * 1000)
                logging.warning("    ← ERROR %s (attempt %d/%d)", exc, attempt, MAX_RETRIES)
                self.logger.log(ep, "GET", url, 0, "error",
                                None, dur, order_ref, str(exc))
                if attempt < MAX_RETRIES:
                    time.sleep(min(30, 2 ** attempt)); continue
                return 0, {"_error": str(exc)}

        return 0, {"_error": "max retries"}

    def post(self, path: str, body: dict,
             order_ref: str = None) -> Tuple[int, Any]:
        url = f"{self.base_url}/{path.lstrip('/')}"
        ep  = self._endpoint_code(path)
        logging.info("    → POST %s", url)
        t0  = time.monotonic()
        try:
            req = urllib.request.Request(
                url, method="POST",
                data=json.dumps(body).encode("utf-8"),
                headers={**self._headers(),
                         "Content-Type": "application/json"})
            with urllib.request.urlopen(req, timeout=30) as r:
                data = json.loads(r.read().decode("utf-8"))
                st   = getattr(r, "status", 200)
                dur  = int((time.monotonic() - t0) * 1000)
                self.logger.log(ep, "POST", url, st, "ok",
                                data, dur, order_ref,
                                request_params=json.dumps(body)[:500])
                return st, data
        except Exception as exc:
            dur = int((time.monotonic() - t0) * 1000)
            self.logger.log(ep, "POST", url, 0, "error",
                            None, dur, order_ref, str(exc))
            return 0, {}

    @staticmethod
    def _endpoint_code(path: str) -> str:
        """Derive a short endpoint code from the path for CallLog."""
        clean = re.sub(r'/\d+', '/{id}', path.split("?")[0]).lstrip("/")
        return clean.upper().replace("/", "_").replace("{ID}", "BY_ID")[:50]

    @staticmethod
    def unwrap(path: str, data: Any) -> Any:
        """Unwrap SmartRoutes envelope (e.g. {"order": {...}})."""
        if not isinstance(data, dict) or "_error" in data:
            return data
        for pat, key in [("/orders/","order"), ("/routes/","route"),
                         ("/customers/","customer"), ("/vehicles/","vehicle"),
                         ("/plans/","plan"), ("/stops/","stop")]:
            if pat in path and key in data and isinstance(data[key], dict):
                return data[key]
        return data

# =============================================================================
#  SMF WRITER  (unchanged core logic, now receives calls from enricher)
# =============================================================================

# =============================================================================
#  SCHEMA ADAPTOR
#  Dynamically adds missing columns to existing tables and creates new
#  child tables for nested list/dict fields encountered during enrichment.
# =============================================================================

# SQL type mapping from Python value → SQL Server type
def _sql_type(val) -> str:
    if isinstance(val, bool):   return "BIT"
    if isinstance(val, int):    return "BIGINT"
    if isinstance(val, float):  return "FLOAT"
    if isinstance(val, str):
        if len(val) > 200:      return "NVARCHAR(MAX)"
        return "NVARCHAR(500)"
    return "NVARCHAR(MAX)"


class SchemaAdaptor:
    """
    Reads the live table schema on first access per table and auto-ALTERs
    to add any missing columns.  Caches column sets so INFORMATION_SCHEMA
    is only queried once per table per run.

    Auto-create strategy for nested data
    -------------------------------------
    When write_stop / write_order encounter a field whose value is a list
    or dict, the field is serialised to JSON and stored in a _JSON fallback
    column rather than being silently dropped.  This guarantees no data is
    lost even if a child table hasn't been created yet.

    Set AUTO_ALTER_SCHEMA = True (default) to enable.
    Set AUTO_ALTER_SCHEMA = False to skip all schema checks (faster, for
    production once the schema is known-good).
    """

    def __init__(self, conn: pyodbc.Connection, schema: str = "SMR"):
        self._conn   = conn
        self._schema = schema
        self._cache: dict[str, set[str]] = {}   # table_name → set of known columns

    def known_columns(self, table: str) -> set[str]:
        """Return current column names for table, fetching from DB if not cached."""
        if table not in self._cache:
            cur = self._conn.cursor()
            cur.execute(
                "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS "
                "WHERE TABLE_SCHEMA=? AND TABLE_NAME=?",
                (self._schema, table))
            self._cache[table] = {r[0] for r in cur.fetchall()}
        return self._cache[table]

    def ensure_table(self, table: str, pk_col: str,
                     cols: list[tuple[str, str]]) -> None:
        """Create table if it doesn't exist."""
        if not AUTO_ALTER_SCHEMA:
            return
        if self.known_columns(table):
            return   # already exists
        col_defs = f"{pk_col} NVARCHAR(50) NOT NULL PRIMARY KEY, "
        col_defs += ", ".join(f"{c} {t} NULL" for c, t in cols)
        col_defs += ", SyncBatchId INT NULL"
        sql = (f"IF OBJECT_ID('{self._schema}.{table}','U') IS NULL "
               f"CREATE TABLE [{self._schema}].[{table}] ({col_defs})")
        self._conn.cursor().execute(sql)
        self._conn.commit()
        self._cache.pop(table, None)   # invalidate cache
        logging.info("  [Schema] Created table %s.%s", self._schema, table)

    def _table_exists(self, table: str) -> bool:
        """Check if the table exists in the database."""
        cur = self._conn.cursor()
        cur.execute(
            "SELECT 1 FROM INFORMATION_SCHEMA.TABLES "
            "WHERE TABLE_SCHEMA=? AND TABLE_NAME=?",
            (self._schema, table))
        return cur.fetchone() is not None

    def _create_table(self, table: str,
                      wanted: list[tuple[str, Any]]) -> None:
        """
        Auto-CREATE a missing table with an IDENTITY PK plus all wanted columns.
        Called when ensure_columns finds an entirely absent table.
        Column types are inferred from the Python values being written.
        """
        col_defs = []
        for col, val in wanted:
            if isinstance(val, (list, dict)):
                col_defs.append(f"[{col}_JSON] NVARCHAR(MAX) NULL")
            else:
                col_defs.append(f"[{col}] {_sql_type(val)} NULL")
        # SyncBatchId always present — used in every insert
        if not any(c == "[SyncBatchId] INT NULL" for c in col_defs):
            col_defs.append("[SyncBatchId] INT NULL")
        # CreatedAt audit timestamp
        col_defs.append("[CreatedAt] DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()")
        all_defs = ", ".join(col_defs)

        sql = (
            f"IF OBJECT_ID('{self._schema}.{table}','U') IS NULL "
            f"CREATE TABLE [{self._schema}].[{table}] ("
            f"[Id] INT NOT NULL IDENTITY(1,1) PRIMARY KEY, "
            f"{all_defs})"
        )
        try:
            self._conn.cursor().execute(sql)
            self._conn.commit()
            self._cache.pop(table, None)  # force re-fetch
            logging.info("  [Schema] CREATE TABLE %s.%s (%d cols)",
                         self._schema, table, len(col_defs))
        except Exception as e:
            logging.warning("  [Schema] CREATE TABLE %s.%s failed: %s",
                            self._schema, table, e)

    def ensure_columns(self, table: str,
                       wanted: list[tuple[str, Any]]) -> list[tuple[str, Any]]:
        """
        Ensures every column in `wanted` exists on the table.

        Behaviour
        ---------
        1. If the table does not exist → auto-CREATE it with all wanted columns.
        2. If a column is missing      → ALTER TABLE to add it.
        3. If a value is list/dict     → serialise to a _JSON fallback column.
        4. Returns a safe (col, val) list referencing only columns that exist.

        Controlled by AUTO_ALTER_SCHEMA flag — set False to skip all checks.
        """
        if not AUTO_ALTER_SCHEMA:
            return wanted

        # ── Auto-create table if it doesn't exist ─────────────────────────
        if not self._table_exists(table):
            self._create_table(table, wanted)

        known  = self.known_columns(table)
        safe   = []
        to_add = []   # (col_name, sql_type)

        for col, val in wanted:
            if isinstance(val, (list, dict)):
                # Serialise complex values to a _JSON fallback column
                json_col = f"{col}_JSON"
                json_val = json.dumps(val, ensure_ascii=False)[:4000] if val else None
                if json_col not in known:
                    to_add.append((json_col, "NVARCHAR(MAX)"))
                safe.append((json_col, json_val))
            else:
                if col not in known:
                    to_add.append((col, _sql_type(val)))
                safe.append((col, val))

        if to_add:
            cur = self._conn.cursor()
            for col_name, sql_type in to_add:
                # Re-check after possible concurrent alter
                if col_name in self.known_columns(table):
                    continue
                try:
                    cur.execute(
                        f"ALTER TABLE [{self._schema}].[{table}] "
                        f"ADD [{col_name}] {sql_type} NULL")
                    self._conn.commit()
                    logging.info("  [Schema] ALTER %s.%s ADD %s %s",
                                 self._schema, table, col_name, sql_type)
                except Exception as e:
                    # Always swallow ALTER errors — log but never raise.
                    # The column may have been added concurrently or the
                    # auto-CREATE may have included it already.
                    logging.debug("  [Schema] ALTER note %s.%s.%s: %s",
                                  self._schema, table, col_name, e)
            self._cache.pop(table, None)

        return safe


class SmfWriter:
    """
    Writes enriched data to SMF.* tables in Fusion_Express_Production.
    Uses natural keys (SMR IDs) as primary and merge keys wherever possible.
    """

    def __init__(self, db: DbLayer, bid: int):
        self.db      = db
        self.bid     = bid
        self.adaptor = SchemaAdaptor(db.smf, SCHEMA)

    def T(self, name: str) -> str:
        return f"[{SCHEMA}].[{name}]"

    def _x(self, sql: str, p: tuple = ()) -> None:
        self.db.smf.cursor().execute(sql, p)

    def _xi(self, sql: str, p: tuple = ()) -> int:
        cur = self.db.smf.cursor()
        cur.execute(sql, p)
        cur.execute("SELECT SCOPE_IDENTITY()")
        r = cur.fetchone()
        return int(r[0]) if r and r[0] else 0

    def _merge(self, table: str, pk_col: str, pk_val: tuple,
               cols_vals: list[tuple]) -> None:
        # Pass pk_col to adaptor so auto-CREATE includes it as a key column
        pk_hint = [(pk_col, str(pk_val[0]) if pk_val else "")]
        all_cols = self.adaptor.ensure_columns(
            table, pk_hint + list(cols_vals))
        # Strip pk_hint back off — it's handled separately in the MERGE
        cols_vals = all_cols[len(pk_hint):]
        cols = [c for c, _ in cols_vals]
        vals = [v for _, v in cols_vals]
        # Ensure SyncBatchId column exists (auto-CREATE may have missed it)
        self.adaptor.ensure_columns(table, [("SyncBatchId", self.bid)])
        upd  = ", ".join(f"{c}=?" for c in cols) + ", SyncBatchId=?"
        ins_cols = ", ".join([pk_col] + cols + ["SyncBatchId"])
        ins_ph   = ", ".join(["?"] * (len(cols) + 2))
        self._x(
            f"MERGE {self.T(table)} AS t "
            f"USING (SELECT ? AS {pk_col}) AS s ON t.{pk_col}=s.{pk_col} "
            f"WHEN MATCHED THEN UPDATE SET {upd} "
            f"WHEN NOT MATCHED THEN INSERT ({ins_cols}) VALUES ({ins_ph});",
            tuple(pk_val) + tuple(vals) + (self.bid,) +
            tuple(pk_val) + tuple(vals) + (self.bid,))

    def _ins_if_new(self, table: str, key_cols: list, key_vals: list,
                    extra_cols: list, extra_vals: list) -> None:
        # Pass ALL columns (key + extra) to adaptor so auto-CREATE builds
        # the complete table including the natural key columns.
        all_input = (list(zip(key_cols, key_vals)) +
                     list(zip(extra_cols, extra_vals)))
        all_safe  = self.adaptor.ensure_columns(table, all_input)
        n_keys    = len(key_cols)
        key_pairs   = all_safe[:n_keys]
        extra_pairs = all_safe[n_keys:]
        key_cols    = [c for c, _ in key_pairs]
        key_vals    = [v for _, v in key_pairs]
        extra_cols  = [c for c, _ in extra_pairs]
        extra_vals  = [v for _, v in extra_pairs]
        # Include SyncBatchId in the adaptor call so auto-CREATE gets it
        sync_pair  = [("SyncBatchId", self.bid)]
        sync_safe  = self.adaptor.ensure_columns(table, sync_pair)
        all_cols   = key_cols + extra_cols + [c for c, _ in sync_safe]
        all_vals   = list(key_vals) + list(extra_vals) + [v for _, v in sync_safe]
        where      = " AND ".join(f"{c}=?" for c in key_cols)
        ph         = ", ".join(["?"] * len(all_cols))
        self._x(
            f"INSERT INTO {self.T(table)} ({', '.join(all_cols)}) "
            f"SELECT {ph} WHERE NOT EXISTS "
            f"(SELECT 1 FROM {self.T(table)} WHERE {where})",
            tuple(all_vals) + tuple(key_vals))

    # ── Helpers ───────────────────────────────────────────────────────────────

    @staticmethod
    def _s(obj: Any, *keys) -> Optional[str]:
        cur = obj
        for k in keys:
            if not isinstance(cur, dict): return None
            cur = cur.get(k)
        if cur is None: return None
        s = str(cur).strip()
        return None if s in ("", "None", "NULL", "—") else s

    @staticmethod
    def _f(val: Any) -> Optional[float]:
        if val is None: return None
        try: return float(val)
        except (ValueError, TypeError): return None

    @staticmethod
    def _id_from_url(url: str, pattern: str) -> str:
        m = re.search(pattern, str(url or ""))
        return m.group(1) if m else ""

    # ── Entity writers ────────────────────────────────────────────────────────

    def write_order(self, o: dict, region: str) -> None:
        """
        Write all 39 order-level fields including delivery, pickup, contact,
        third-party, and vehicle assignment.  Then write all child tables:
        line_items → custom_fields + capacities
        order-level: custom_fields, capacities, time_windows,
                     skills, tags, emails, attachments, available_days.
        """
        oid = self._s(o, "id")
        if not oid: return

        tp = o.get("third_party") or {}
        va = o.get("vehicle_assignment") or {}

        self._merge("Orders", "SMR_OrderId", (oid,), [
            # Core
            ("OrderNumber",              self._s(o, "order_number")),
            ("Status",                   self._s(o, "status")),
            ("OrderType",                self._s(o, "type")),
            ("Priority",                 self._s(o, "priority")),
            ("Parts",                    self._f(o.get("parts"))),
            # Customer
            ("CustomerId",               self._s(o, "customer", "id")),
            ("CustomerAccount",          self._s(o, "customer", "account")),
            # Delivery
            ("DeliveryAddress",          self._s(o, "delivery_address")),
            ("DeliveryPostcode",         self._s(o, "delivery_postcode")),
            ("DeliveryLat",              self._f(o.get("delivery_lat"))),
            ("DeliveryLng",              self._f(o.get("delivery_lng"))),
            ("DeliveryDate",             self._s(o, "delivery_date")),
            ("DeliveryDuration",         self._f(o.get("delivery_duration"))),
            ("DeliveryNotes",            self._s(o, "delivery_notes")),
            ("DeliveryContactName",      self._s(o, "delivery_contact_name")),
            ("DeliveryContactNumber",    self._s(o, "delivery_contact_number")),
            ("DeliveryContactEmail",     self._s(o, "delivery_contact_email")),
            # Pickup
            ("PickupAddress",            self._s(o, "pickup_address")),
            ("PickupLat",                self._f(o.get("pickup_lat"))),
            ("PickupLng",                self._f(o.get("pickup_lng"))),
            ("PickupDuration",           self._f(o.get("pickup_duration"))),
            ("PickupNotes",              self._s(o, "pickup_notes")),
            ("PickupContactName",        self._s(o, "pickup_contact_name")),
            ("PickupContactNumber",      self._s(o, "pickup_contact_number")),
            ("PickupContactEmail",       self._s(o, "pickup_contact_email")),
            # Third-party / vehicle
            ("ThirdPartyId",             self._s(tp, "id")),
            ("ThirdPartyName",           self._s(tp, "name")),
            ("VehicleAssignmentId",      self._s(va, "vehicle_id")),
            # Timestamps
            ("SMR_Created",              self._s(o, "created")),
            ("SMR_Updated",              self._s(o, "updated")),
            ("Region",                   region),
        ])

        # ── Line items (with capacities + custom fields) ──────────────────────
        for seq, li in enumerate(o.get("line_items") or []):
            if not isinstance(li, dict): continue
            # custom_field nested object gives us the field definition
            # Insert or update — natural key is (SMR_OrderId, Sequence)
            # First try update existing row
            cur_li = self.db.smf.cursor()
            cur_li.execute(
                f"SELECT OrderLineItemId FROM {self.T('Order_LineItems')} "
                "WHERE SMR_OrderId=? AND Sequence=?", (oid, seq))
            existing_li = cur_li.fetchone()
            if existing_li:
                li_id = int(existing_li[0])
                self._x(
                    f"UPDATE {self.T('Order_LineItems')} SET "
                    "ProductName=?,ProductCode=?,ProductQuantity=?,"
                    "Status=?,ItemDate=?,SyncBatchId=? "
                    "WHERE OrderLineItemId=?",
                    (self._s(li,"product_name"), self._s(li,"product_code"),
                     self._f(li.get("product_quantity")), self._s(li,"status"),
                     self._s(li,"date"), self.bid, li_id))
            else:
                li_id = self._xi(
                    f"INSERT INTO {self.T('Order_LineItems')} "
                    "(SMR_OrderId,Sequence,ProductName,ProductCode,ProductQuantity,"
                    "Status,ItemDate,SyncBatchId) VALUES (?,?,?,?,?,?,?,?)",
                    (oid, seq, self._s(li,"product_name"), self._s(li,"product_code"),
                     self._f(li.get("product_quantity")), self._s(li,"status"),
                     self._s(li,"date"), self.bid))
            for cap in (li.get("capacities") or []):
                if isinstance(cap, dict) and li_id:
                    self._x(
                        f"INSERT INTO {self.T('LineItem_Capacities')} "
                        "(OrderLineItemId,SMR_CapacityId,CapacityType,CapacityValue,SyncBatchId)"
                        " VALUES (?,?,?,?,?)",
                        (li_id, self._s(cap,"id"), self._s(cap,"type"),
                         self._f(cap.get("capacity")), self.bid))
            for cf in (li.get("custom_fields") or []):
                if not isinstance(cf, dict) or not li_id: continue
                cft  = cf.get("custom_field") or {}
                cfid = self._s(cft,"id") or self._s(cf,"custom_field_id")
                self._x(
                    f"INSERT INTO {self.T('LineItem_CustomFields')} "
                    "(OrderLineItemId,SMR_CustomFieldId,FieldName,FieldType,FieldValue,SyncBatchId)"
                    " VALUES (?,?,?,?,?,?)",
                    (li_id, cfid, self._s(cft,"name"), self._s(cft,"type"),
                     self._s(cf,"value"), self.bid))

        # ── Order-level capacities ─────────────────────────────────────────────
        for cap in (o.get("capacities") or []):
            if isinstance(cap, dict):
                self._ins_if_new(
                    "Order_Capacities",
                    ["SMR_OrderId","SMR_CapacityId"], [oid, self._s(cap,"id")],
                    ["CapacityType","CapacityValue"],
                    [self._s(cap,"type"), self._f(cap.get("capacity"))])

        # ── Custom fields ──────────────────────────────────────────────────────
        for cf in (o.get("custom_fields") or []):
            if not isinstance(cf, dict): continue
            cft  = cf.get("custom_field") or {}
            cfid = self._s(cft,"id") or self._s(cf,"custom_field_id")
            self._ins_if_new(
                "Order_CustomFields",
                ["SMR_OrderId","SMR_CustomFieldId"], [oid, cfid],
                ["FieldName","FieldType","FieldValue"],
                [self._s(cft,"name"), self._s(cft,"type"), self._s(cf,"value")])

        # ── Time windows ───────────────────────────────────────────────────────
        for tw in (o.get("time_windows") or []):
            if isinstance(tw, dict):
                self._x(
                    f"INSERT INTO {self.T('Order_TimeWindows')} "
                    "(SMR_OrderId,WindowFrom,WindowTo,WindowType,SyncBatchId) VALUES (?,?,?,?,?)",
                    (oid, self._s(tw,"from"), self._s(tw,"to"),
                     self._s(tw,"type"), self.bid))

        # ── Skills, tags, emails, attachments, available days ─────────────────
        for sk in (o.get("skills") or []):
            if sk: self._ins_if_new("Order_Skills",["SMR_OrderId","Skill"],[oid,str(sk)],[],[])
        for tg in (o.get("tags") or []):
            if tg: self._ins_if_new("Order_Tags",["SMR_OrderId","Tag"],[oid,str(tg)],[],[])
        for em in (o.get("emails") or []):
            if isinstance(em, dict) and em.get("email"):
                self._ins_if_new("Order_Emails",["SMR_OrderId","Email"],
                                 [oid, str(em["email"])],[],[])
        for att in (o.get("attachments") or []):
            if isinstance(att, dict):
                self._ins_if_new("Order_Attachments",["SMR_OrderId","SMR_AttachmentId"],
                                 [oid, self._s(att,"id")],
                                 ["AttachmentName"],[self._s(att,"name")])
        for dy in (o.get("delivery_available_days") or []):
            if dy: self._ins_if_new("Order_AvailableDays",["SMR_OrderId","DayName","DayType"],
                                    [oid, str(dy), "delivery"],[],[])
        for dy in (o.get("pickup_available_days") or []):
            if dy: self._ins_if_new("Order_AvailableDays",["SMR_OrderId","DayName","DayType"],
                                    [oid, str(dy), "pickup"],[],[])

    def write_stop(self, stop: dict, route_id: str, order_id: str,
                   api: "SmartRoutesClient") -> list[str]:
        """
        Write all 37 stop fields.

        Second-level data strategy
        --------------------------
        The embedded stop object (inside GET /orders/{id}) is missing:
          - Full photo list (truncated to 1 even when photo_count=4+)
          - stop_number    (position in route)
          - customer       (full customer object)
          - notes          (stop-level notes, separate from delivery_notes)

        This method always makes a direct GET /stops/{id} call to get the
        authoritative, complete stop record.  The embedded object is used
        as a fallback only if the direct call fails.

        Returns list of photo URLs written to Stop_Photos.
        """
        sid = self._s(stop, "id")
        if not sid: return []

        # ── Fetch full stop directly for complete field set ──────────────────
        # GET /stops/{id} returns extra fields not in the embedded object:
        # stop_number, notes, full customer object, untruncated photo list.
        # Falls back gracefully to the embedded stop if the direct call fails
        # (e.g. 404 when old stops are archived by SmartRoutes after ~7 days).
        st, detail = api.get(f"/stops/{sid}", order_ref=str(order_id))
        if (st == 200 and isinstance(detail, dict)
                and "_error" not in detail):
            full_stop = detail.get("stop", detail)
            logging.info("    stop %s: direct call OK (%d fields)",
                         sid, len(full_stop))
        else:
            full_stop = {}
            logging.warning("    stop %s: direct call returned %s — "
                            "using embedded data only", sid, st)
        # Merge: direct call wins on overlapping keys, embedded fills gaps
        merged = {**stop, **full_stop}

        fr_raw  = merged.get("failed_reason")
        fr_text = (self._s(fr_raw,"reason") if isinstance(fr_raw, dict)
                   else self._s(merged,"failed_reason"))
        fr_notes= (self._s(fr_raw,"notes") if isinstance(fr_raw, dict) else None)
        cust    = merged.get("customer") or {}
        route   = merged.get("route")   or {}

        self._merge("Stops", "SMR_StopId", (sid,), [
            # Identity / routing
            ("SMR_RouteId",             str(route_id or route.get("id") or "")),
            ("SMR_OrderId",             str(order_id or "")),
            ("StopNumber",              self._f(merged.get("stop_number"))),   # position in route
            # Location
            ("Address",                 self._s(merged,"address")),
            ("Postcode",                self._s(merged,"postcode")),
            ("Phone",                   self._s(merged,"phone")),
            ("Lat",                     self._f(merged.get("lat"))),
            ("Lng",                     self._f(merged.get("lng"))),
            ("PlannedDistance",         self._f(merged.get("planned_distance"))),
            # Schedule
            ("ArrivalDate",             self._s(merged,"arrival_date")),
            ("DepartureDate",           self._s(merged,"departure_date")),
            ("EstimatedArrivalTime",    self._s(merged,"estimated_arrival_time")),
            ("EstimatedDepartureTime",  self._s(merged,"estimated_departure_time")),
            # Completion
            ("ActualCompletedTs",       self._s(merged,"actual_completed_ts")),
            ("ActualCompletedLat",      self._f(merged.get("actual_completed_lat"))),
            ("ActualCompletedLng",      self._f(merged.get("actual_completed_lng"))),
            ("ActualArrivalTime",       self._s(merged,"actual_arrival_time")),
            ("ActualDuration",          self._f(merged.get("actual_duration"))),
            # Proof of delivery
            ("SignatureUrl",            self._s(merged,"signature")),
            ("SignatureLat",            self._f(merged.get("signature_lat"))),
            ("SignatureLng",            self._f(merged.get("signature_lng"))),
            ("SignedBy",                self._s(merged,"signed_by")),
            ("PhotoCount",              self._f(merged.get("photo_count"))),
            # Notes
            ("DeliveryNotes",           self._s(merged,"delivery_notes")),
            ("DriverNotes",             self._s(merged,"driver_notes")),
            ("StopNotes",               self._s(merged,"notes")),          # direct-call only
            # Failure
            ("FailedReason",            fr_text),
            ("FailedReasonNotes",       fr_notes),
            # Tracking / vehicle
            ("TrackingLink",            self._s(merged,"tracking_link")),
            ("VehicleAssignmentId",     self._s(merged,"vehicle_assignment","vehicle_id")),
            # Customer (direct-call only — full object)
            ("CustomerIdDirect",        self._s(cust,"id")),
            ("CustomerNameDirect",      self._s(cust,"name")),
            # Route reference
            ("RouteDate",               self._s(route,"date")),
            ("RouteStartedTs",          self._s(route,"started_ts")),
        ])

        # ── Photos: full list from direct stop (never truncated) ──────────────
        photo_urls = [u for u in (full_stop.get("photos") or [])
                      if isinstance(u, str) and u]
        # Fallback to embedded if direct returned nothing
        if not photo_urls:
            photo_urls = [u for u in (stop.get("photos") or [])
                          if isinstance(u, str) and u]
        declared = int(merged.get("photo_count") or len(photo_urls))
        logging.info("    stop %s: %d photo(s) (declared=%d)",
                     sid, len(photo_urls), declared)

        for seq, url in enumerate(photo_urls, 1):
            pid = self._id_from_url(url, r"/photos/(\d+)")
            self._ins_if_new(
                "Stop_Photos", ["SMR_StopId","PhotoUrl"], [sid, url],
                ["Sequence","SMR_PhotoId"], [seq, pid])

        # ── Directions ────────────────────────────────────────────────────────
        for seq, d in enumerate(merged.get("directions") or []):
            if isinstance(d, dict):
                self._x(
                    f"INSERT INTO {self.T('Stop_Directions')} "
                    "(SMR_StopId,Sequence,Instruction,SyncBatchId) VALUES (?,?,?,?)",
                    (sid, seq, self._s(d,"instruction"), self.bid))

        # ── Tags, available days ───────────────────────────────────────────────
        for tg in (merged.get("tags") or []):
            if tg: self._ins_if_new("Stop_Tags",["SMR_StopId","Tag"],[sid,str(tg)],[],[])
        for dy in (merged.get("available_days") or []):
            if dy: self._ins_if_new("Stop_AvailableDays",["SMR_StopId","DayName"],[sid,str(dy)],[],[])

        # ── Questionnaire refs ────────────────────────────────────────────────
        for qs in (merged.get("driver_questionnaire_submissions") or []):
            if isinstance(qs, dict) and qs.get("id"):
                dq = qs.get("driver_questionnaire") or {}
                self._ins_if_new(
                    "Stop_QuestionnaireRefs",
                    ["SMR_StopId","SMR_SubmissionId"], [sid, str(qs["id"])],
                    ["QuestionnaireType","QuestionnaireTitle"],
                    [self._s(dq,"type"), self._s(dq,"title")])

        # ── Nested stop orders (multi-order stops) ────────────────────────────
        for no in (merged.get("orders") or []):
            if not isinstance(no, dict) or not no.get("id"): continue
            noid  = str(no["id"])
            so_id = self._xi(
                f"INSERT INTO {self.T('Stop_Orders')} "
                "(SMR_StopId,SMR_OrderId,OrderNumber,OrderType,Status,SyncBatchId)"
                " SELECT ?,?,?,?,?,? WHERE NOT EXISTS "
                f"(SELECT 1 FROM {self.T('Stop_Orders')}"
                " WHERE SMR_StopId=? AND SMR_OrderId=?)",
                (sid, noid, self._s(no,"order_number"), self._s(no,"type"),
                 self._s(no,"status"), self.bid, sid, noid))
            if not so_id: continue
            for li in (no.get("line_items") or []):
                if not isinstance(li, dict): continue
                soli = self._xi(
                    f"INSERT INTO {self.T('StopOrder_LineItems')} "
                    "(StopOrderId,ProductCode,ProductName,Quantity,Status,ItemDate,SyncBatchId)"
                    " VALUES (?,?,?,?,?,?,?)",
                    (so_id, self._s(li,"product_code"), self._s(li,"product_name"),
                     self._f(li.get("product_quantity") or li.get("quantity")),
                     self._s(li,"status"), self._s(li,"date"), self.bid))
                for cf in (li.get("custom_fields") or []):
                    if isinstance(cf, dict) and soli:
                        cft = cf.get("custom_field") or {}
                        self._x(
                            f"INSERT INTO {self.T('StopOrderLI_CustomFields')} "
                            "(StopOrderLineItemId,SMR_CustomFieldId,FieldName,FieldValue,SyncBatchId)"
                            " VALUES (?,?,?,?,?)",
                            (soli, self._s(cft,"id") or self._s(cf,"custom_field_id"),
                             self._s(cft,"name"), self._s(cf,"value"), self.bid))

        return photo_urls

    def write_route(self, route: dict, region: str) -> list[str]:
        """
        Write route with all fields from swagger including:
        start_time, end_time, started_ts, completed_ts, vehicle.driver.
        Also processes route-level questionnaire submissions.
        Returns list of all photo URLs found across route stops.
        """
        rid = self._s(route, "id")
        if not rid: return []
        v = route.get("vehicle") or {}
        self._merge("Routes", "SMR_RouteId", (rid,), [
            ("SMR_PlanId",      self._s(route,"plan_id")),
            ("RouteName",       self._s(route,"name")),
            ("Dispatched",      1 if route.get("dispatched") else 0),
            ("RouteDate",       self._s(route,"date")),
            ("StartTime",       self._s(route,"start_time")),
            ("EndTime",         self._s(route,"end_time")),
            ("StartedTs",       self._s(route,"started_ts")),
            ("CompletedTs",     self._s(route,"completed_ts")),
            ("TotalTime",       self._f(route.get("total_time"))),
            ("TravelTime",      self._f(route.get("travel_time"))),
            ("OperationTime",   self._f(route.get("operation_time"))),
            ("PlannedDistance", self._f(route.get("distance") or route.get("planned_distance"))),
            ("ActualDistance",  self._f(route.get("actual_distance"))),
            ("VehicleId",       self._s(v,"vehicle_id") or self._s(v,"id")),
            ("VehicleName",     self._s(v,"name")),
            ("DriverName",      self._s(v,"driver")),
            ("StopCount",       len(route.get("stops") or [])),
            ("SMR_Created",     self._s(route,"created")),
            ("SMR_Updated",     self._s(route,"updated")),
            ("Region",          region),
        ])
        # Route-level questionnaire submissions (ROUTE_VEHICLE_CHECKIN/CHECKOUT)
        for qs in (route.get("driver_questionnaire_submissions") or []):
            if isinstance(qs, dict) and qs.get("id"):
                dq = qs.get("driver_questionnaire") or {}
                self._ins_if_new(
                    "Route_QuestionnaireRefs",
                    ["SMR_RouteId","SMR_SubmissionId"], [rid, str(qs["id"])],
                    ["QuestionnaireType","QuestionnaireTitle"],
                    [self._s(dq,"type"), self._s(dq,"title")])
        # Collect photos from all stops in this route response
        route_photos = []
        for stop in (route.get("stops") or []):
            if isinstance(stop, dict):
                for url in (stop.get("photos") or []):
                    if isinstance(url, str) and url:
                        route_photos.append(url)
        return route_photos

    def write_customer(self, c: dict, region: str) -> None:
        cid = self._s(c, "id")
        if not cid: return
        self._merge("Customers", "SMR_CustomerId", (cid,), [
            ("CustomerName", self._s(c,"name")),
            ("Account",      self._s(c,"account")),
            ("Address",      self._s(c,"address")),
            ("Postcode",     self._s(c,"postcode")),
            ("Lat",          self._f(c.get("lat"))),
            ("Lng",          self._f(c.get("lng"))),
            ("Phone",        self._s(c,"phone")),
            ("Email",        self._s(c,"email")),
            ("Duration",     self._f(c.get("duration"))),
            ("Notes",        self._s(c,"notes")),
            ("SMR_Created",  self._s(c,"created")),
            ("SMR_Updated",  self._s(c,"updated")),
            ("Region",       region),
        ])
        for cf in (c.get("custom_fields") or []):
            if isinstance(cf, dict):
                cft  = cf.get("custom_field_type") or {}
                cfid = self._s(cft,"id") or self._s(cf,"id")
                self._ins_if_new(
                    "Customer_CustomFields",
                    ["SMR_CustomerId","SMR_CustomFieldId"], [cid, cfid],
                    ["FieldName","FieldType","FieldValue"],
                    [self._s(cft,"name"), self._s(cft,"type"), self._s(cf,"value")])

    def write_vehicle(self, v: dict, region: str) -> None:
        """
        Write vehicle with ALL swagger fields:
        end location, break times, full shift object with per-day breaks.
        """
        vid = self._s(v, "id")
        if not vid: return
        # shift: swagger shows it as a dict on vehicle (not list in /vehicles/{id})
        sh = v.get("shift") or {}
        if isinstance(sh, list): sh = sh[0] if sh else {}

        self._merge("Vehicles", "SMR_VehicleId", (vid,), [
            ("VehicleName",         self._s(v,"name")),
            ("Active",              1 if v.get("active") else 0),
            ("Availability",        self._s(v,"availability")),
            # Start location
            ("StartLocation",       self._s(v,"start_location")),
            ("StartAddress",        self._s(v,"start_address")),
            ("StartLat",            self._f(v.get("start_lat"))),
            ("StartLng",            self._f(v.get("start_lng"))),
            # End location (from swagger POST /vehicles response)
            ("EndLocation",         self._s(v,"end_location")),
            ("EndAddress",          self._s(v,"end_address")),
            ("EndLat",              self._f(v.get("end_lat"))),
            ("EndLng",              self._f(v.get("end_lng"))),
            # Shift
            ("ShiftStart",          self._s(v,"shift_start") or self._s(sh,"shift_start")),
            ("ShiftEnd",            self._s(v,"shift_end")   or self._s(sh,"shift_end")),
            ("ForceShiftStart",     1 if sh.get("force_shift_start") else 0),
            ("MaxRouteDuration",    self._f(sh.get("max_route_duration"))),
            ("ShiftDayOfWeek",      self._s(sh,"day_of_week")),
            # Break
            ("HasBreak",            1 if v.get("break") else 0),
            ("BreakStart",          self._s(v,"break_start")),
            ("BreakEnd",            self._s(v,"break_end")),
            ("BreakDuration",       self._f(v.get("break_duration"))),
            ("SMR_Created",         self._s(v,"created")),
            ("SMR_Updated",         self._s(v,"updated")),
            ("Region",              region),
        ])
        for sk in (v.get("skills") or []):
            if sk: self._ins_if_new(
                "Vehicle_Skills", ["SMR_VehicleId","Skill"],
                [vid, str(sk)], [], [])
        # Shift breaks (shift.breaks[] array from swagger)
        for seq, brk in enumerate((sh.get("breaks") or []), 1):
            if isinstance(brk, dict):
                self._ins_if_new(
                    "Vehicle_Shift_Breaks",
                    ["SMR_VehicleId","Sequence"], [vid, seq],
                    ["Enabled","BreakStart","BreakEnd","BreakDuration"],
                    [1 if brk.get("enabled") else 0,
                     self._s(brk,"break_start"), self._s(brk,"break_end"),
                     self._f(brk.get("break_duration"))])

    def write_questionnaire(self, sub: dict, region: str) -> list[str]:
        """Write questionnaire submission and answers. Returns image URLs."""
        sid = self._s(sub, "id")
        if not sid: return []
        dq  = sub.get("driver_questionnaire") or {}
        ans = sub.get("driver_questionnaire_answers") or []
        self._merge("Questionnaire_Submissions", "SMR_SubmissionId", (sid,), [
            ("SMR_RouteId",        self._s(sub,"route_id")),
            ("QuestionnaireType",  self._s(dq,"type")),
            ("QuestionnaireTitle", self._s(dq,"title")),
            ("AnswerCount",        len(ans)),
            ("Region",             region),
        ])
        img_urls = []
        for seq, a in enumerate(ans):
            if not isinstance(a, dict): continue
            aid  = self._s(a, "id")
            qobj = a.get("driver_questionnaire_question") or {}
            qa_id = self._xi(
                f"INSERT INTO {self.T('Questionnaire_Answers')} "
                "(SMR_SubmissionId,SMR_AnswerId,Sequence,AnswerType,"
                "AnswerData,QuestionType,QuestionText,ImageCount,SyncBatchId)"
                " SELECT ?,?,?,?,?,?,?,?,? WHERE NOT EXISTS "
                f"(SELECT 1 FROM {self.T('Questionnaire_Answers')} "
                "WHERE SMR_SubmissionId=? AND SMR_AnswerId=?)",
                (sid, aid, seq, self._s(a,"type"), self._s(a,"data"),
                 self._s(qobj,"type"), self._s(qobj,"question"),
                 len(a.get("images") or []), self.bid, sid, aid))
            for iseq, iurl in enumerate(a.get("images") or [], 1):
                if isinstance(iurl, str) and iurl and qa_id:
                    iid = self._id_from_url(iurl, r"/submission-images/(\d+)")
                    self._ins_if_new(
                        "Answer_Images", ["QAnswerId","ImageUrl"],
                        [qa_id, iurl],
                        ["SMR_SubmissionId","Sequence","ImageId"],
                        [sid, iseq, iid])
                    img_urls.append(iurl)
        return img_urls

    def write_status_change(self, oid: str, onum: str,
                            status: str, region: str,
                            bid: int) -> None:
        self._x(
            f"INSERT INTO {self.T('Status_Changes')} "
            "(SMR_OrderId,OrderNumber,NewStatus,SyncBatchId,HarvestCompleted,Region)"
            " VALUES (?,?,?,?,1,?)",
            (oid, onum, status, bid, region))

    def open_batch(self, trigger: str, region: str) -> int:
        bid = self._xi(
            f"INSERT INTO {self.T('Sync_Batches')} "
            "(TriggerType,Region) VALUES (?,?)",
            (trigger, region))
        self.db.commit_smf()
        return bid

    def close_batch(self, orders: int, calls: int, errors: int) -> None:
        self._x(
            f"UPDATE {self.T('Sync_Batches')} "
            "SET BatchCompleted=SYSUTCDATETIME(),"
            "OrdersProcessed=?,APICallsMade=?,Errors=? WHERE SyncBatchId=?",
            (orders, calls, errors, self.bid))
        self.db.commit_smf()

    def download_asset(self, url: str, atype: str, onum: str,
                       seq: int, api: "SmartRoutesClient",
                       description: str = None,
                       stop_address: str = None,
                       total_in_set: int = 0,
                       order_status: str = None) -> Optional[Path]:
        """
        Download a binary asset, save to the canonical path, and register
        in SMF.Binary_Assets with a human-readable description.

        Filename convention:
            {OrderNumber}_{AssetType}_{Seq:03d}_{AssetId}.{ext}
            e.g. 13192081_PHOTO_002_98765432.jpg

        Directory structure:
            {ASSET_BASE_DIR}
              ├── signatures/   YYYY-MM/
              ├── photos/       YYYY-MM/
              └── quest_images/ YYYY-MM/

        Description examples:
            SIGNATURE    : "Delivery signature for order 13192081 (DELIVERED)
                            signed by J. Smith at 2026-04-08T14:32:00Z"
            PHOTO        : "Delivery photo 2 of 4 — order 13192081
                            stop: 12 High Street, BT1 1AA"
            QUEST_IMAGE  : "Questionnaire image 1 — order 13192081"
        """
        if not DOWNLOAD_ASSETS or not url:
            return None

        # Month-bucketed subdirectory keeps folders manageable
        month_bucket = datetime.now().strftime("%Y-%m")
        subdir = {"SIGNATURE":  f"signatures/{month_bucket}",
                  "PHOTO":      f"photos/{month_bucket}",
                  "QUEST_IMAGE":f"quest_images/{month_bucket}"}.get(atype, "other")
        save_dir = ASSET_BASE_DIR / subdir
        save_dir.mkdir(parents=True, exist_ok=True)

        path = "/" + url.split("/v2/", 1)[-1] if "/v2/" in url else url
        st, raw = api.get(path, binary=True, order_ref=onum)

        if st in (200, 201) and isinstance(raw, bytes) and len(raw) > 100:
            ext  = self._file_ext(raw)
            aid  = self._id_from_url(url, r"/(\d+)$") or f"seq{seq}"
            # Structured filename: OrderNumber_Type_Seq_AssetId.ext
            fname = f"{onum}_{atype}_{seq:03d}_{aid}.{ext}"
            dest  = save_dir / fname
            dest.write_bytes(raw)

            # Build description if not explicitly supplied
            if not description:
                if atype == "SIGNATURE":
                    description = (
                        f"Delivery signature for order {onum}"
                        f"{f' ({order_status})' if order_status else ''}"
                        f"{f' — {stop_address}' if stop_address else ''}")
                elif atype == "PHOTO":
                    description = (
                        f"Delivery photo {seq}"
                        f"{f' of {total_in_set}' if total_in_set else ''}"
                        f" — order {onum}"
                        f"{f', {stop_address}' if stop_address else ''}")
                elif atype == "QUEST_IMAGE":
                    description = f"Questionnaire image {seq} — order {onum}"
                else:
                    description = f"{atype} asset {seq} — order {onum}"

            self._ins_if_new(
                "Binary_Assets",
                ["OrderNumber","AssetType","AssetSequence"],
                [onum, atype, seq],
                ["SMR_AssetId","Filename","FileExtension","FileSizeBytes",
                 "ApiSourceUrl","LocalFilePath","DownloadStatus","AssetDescription"],
                [aid, fname, ext, len(raw), url, str(dest),
                 "DOWNLOADED", description[:500]])
            logging.info("    ↓ %s → %s  (%d bytes)", atype, fname, len(raw))
            return dest

        logging.warning("    ✗ %s download failed: HTTP %s  %s", atype, st, url)
        return None

    @staticmethod
    def _file_ext(raw: bytes) -> str:
        if len(raw) >= 8 and raw[:8] == b'\x89PNG\r\n\x1a\n': return "png"
        if len(raw) >= 3 and raw[:3] == b'\xff\xd8\xff':       return "jpg"
        if len(raw) >= 4 and raw[:4] == b'%PDF':               return "pdf"
        return "jpg"


# =============================================================================
#  EXCEL WORKBOOK BUILDER
# =============================================================================

class ExcelWorkbook:
    """
    Post-run analysis workbook — generated by querying the database
    after all enrichment is complete.  All data comes from:

      Platform DB:  API.JobRuns, API.CallLog, LOG.Events
      Platform DB:  SMR.Events, SMR.OrderStatusLog
      SMF DB:       SMF.Binary_Assets

    This is authoritative — the database is the single source of truth.
    The workbook is a formatted view over what was already persisted.

    Sheets
    ------
      Summary         — run metrics from API.JobRuns
      Events          — SMR.Events for this batch of run_ids
      API Calls       — API.CallLog for this batch of run_ids
      Assets          — SMF.Binary_Assets for orders processed
      Status Changes  — SMR.OrderStatusLog for orders processed
      Errors          — LOG.Events WHERE Level IN ('ERROR','FATAL')
    """

    FILL_H    = PatternFill("solid", start_color=C_NAVY)
    FILL_ALT  = PatternFill("solid", start_color=C_LIGHT)
    FILL_ERR  = PatternFill("solid", start_color="FFF3E0")
    FONT_H    = Font(color=C_WHITE, bold=True, name="Calibri", size=10)
    FONT_D    = Font(name="Calibri", size=9)
    FONT_BOLD = Font(name="Calibri", size=9, bold=True)
    ALIGN_C   = Alignment(horizontal="center", vertical="center", wrap_text=False)
    ALIGN_L   = Alignment(horizontal="left",   vertical="center", wrap_text=False)

    def __init__(self, db: "DbLayer", run_ids: list[int],
                 order_numbers: list[str], regions: list[str],
                 metrics: dict, started: datetime, elapsed: float):
        self.db      = db
        self.run_ids = run_ids
        self.order_numbers = order_numbers
        self.regions = regions
        self.metrics = metrics
        self.started = started
        self.elapsed = elapsed
        self.wb = Workbook()
        self.wb.remove(self.wb.active)

    def build(self) -> None:
        logging.info("Building Excel workbook from DB …")
        self._sheet_summary()
        self._sheet_events()
        self._sheet_api_calls()
        self._sheet_assets()
        self._sheet_status_changes()
        self._sheet_errors()

    def _add_sheet(self, name: str, tab_color: str,
                   headers: list[str],
                   col_widths: list[int] = None) -> Any:
        ws = self.wb.create_sheet(name)
        ws.sheet_properties.tabColor = tab_color
        ws.freeze_panes = "A2"
        for col, h in enumerate(headers, 1):
            c = ws.cell(row=1, column=col, value=h)
            c.font      = self.FONT_H
            c.fill      = self.FILL_H
            c.alignment = self.ALIGN_C
            w = (col_widths[col-1] if col_widths and col-1 < len(col_widths)
                 else max(12, len(h)+4))
            ws.column_dimensions[get_column_letter(col)].width = w
        ws.row_dimensions[1].height = 18
        return ws

    def _write_rows(self, ws: Any, rows: list[tuple],
                    err_col: int = None) -> None:
        for ri, row in enumerate(rows, 2):
            is_err = (err_col and ri-2 < len(rows)
                      and str(rows[ri-2][err_col-1] or ""))
            for col, val in enumerate(row, 1):
                c = ws.cell(row=ri, column=col, value=val)
                c.font      = self.FONT_D
                c.alignment = self.ALIGN_L
                if ri % 2 == 0:
                    c.fill = self.FILL_ERR if is_err else self.FILL_ALT
            ws.row_dimensions[ri].height = 15

    def _sheet_summary(self) -> None:
        ws = self.wb.create_sheet("Summary")
        ws.sheet_properties.tabColor = C_NAVY
        ws.column_dimensions["A"].width = 32
        ws.column_dimensions["B"].width = 22
        ws.column_dimensions["C"].width = 15

        def kv(label, val, bold=False, fill=None, row=None):
            r = row or ws.max_row + 1
            for col, v in enumerate([label, val], 1):
                c = ws.cell(row=r, column=col, value=v)
                c.font = Font(name="Calibri", size=10, bold=bold,
                              color=C_WHITE if fill else "111111")
                c.alignment = Alignment(horizontal="left", vertical="center")
                if fill:
                    c.fill = PatternFill("solid", start_color=fill)
            ws.row_dimensions[r].height = 16

        kv("Fusion Integration Platform",
           "SmartRoutes Data Enrichment", bold=True, fill=C_NAVY)
        kv("", "")
        kv("Job Code",     JOB_CODE)
        kv("Version",      APP_VERSION)
        kv("Run IDs",      ", ".join(str(r) for r in self.run_ids))
        kv("Started",      self.started.strftime("%Y-%m-%d %H:%M:%S UTC"))
        kv("Elapsed",      f"{self.elapsed:.1f}s")
        kv("Regions",      ", ".join(self.regions))
        kv("", "")
        kv("── Per Region ──", "", bold=True)
        for region, m in self.metrics.items():
            kv(f"  [{region}] Orders",   m.get("orders", 0))
            kv(f"  [{region}] API Calls",m.get("calls", 0))
            kv(f"  [{region}] Assets",   m.get("assets", 0))
            errs = m.get("errors", 0)
            kv(f"  [{region}] Errors",   errs,
               fill=C_RED if errs else None)
        kv("", "")
        kv("── Sheet Totals (live counts) ──", "", bold=True)
        kv("Events rows",        "=COUNTA(Events!A:A)-1")
        kv("API Calls rows",     "=COUNTA('API Calls'!A:A)-1")
        kv("Assets rows",        "=COUNTA(Assets!A:A)-1")
        kv("Status Change rows", "=COUNTA('Status Changes'!A:A)-1")
        kv("Error rows",         "=COUNTA(Errors!A:A)-1")

    def _sheet_events(self) -> None:
        headers = ["EventId","Region","OrderId","OrderNumber",
                   "CurrentStatus","StopId","Address","Postcode",
                   "ActualCompletedTs","SignatureUrl","FailedReason",
                   "RouteDate","TrackingLink","CreatedAt","Event_Processed"]
        widths  = [10,8,12,14,16,12,40,12,22,40,25,12,30,22,16]
        ws = self._add_sheet("Events", C_SLATE, headers, widths)

        cur = self.db.platform.cursor()
        run_ids_ph = ",".join("?" * len(self.run_ids)) if self.run_ids else "NULL"
        cur.execute(f"""
            SELECT e.EventId, e.Region, e.Order_Id, e.Order_Number,
                   e.Order_Status, e.Stop_Id, e.Address, e.Postcode,
                   e.ActualCompletedTs, e.SignatureUrl, e.FailedReason,
                   e.RouteDate, e.TrackingLink, e.CreatedAt, e.Event_Processed
            FROM   SMR.Events e
            WHERE  e.Order_Number IN ({",".join("?" * len(self.order_numbers))})
            ORDER  BY e.Region, e.Order_Id, e.EventId
        """, self.order_numbers)
        self._write_rows(ws, [tuple(r) for r in cur.fetchall()])
        logging.info("  Events sheet: %d rows", ws.max_row - 1)

    def _sheet_api_calls(self) -> None:
        headers = ["CallId","RunId","Region","Endpoint","Method",
                   "Url","HttpStatus","ResponseStatus","DurationMs",
                   "ExternalRef","ErrorDetail","CalledAt"]
        widths  = [10,8,8,25,8,60,10,16,12,16,40,22]
        ws = self._add_sheet("API Calls", C_SLATE, headers, widths)

        if not self.run_ids:
            return
        ph  = ",".join("?" * len(self.run_ids))
        cur = self.db.platform.cursor()
        cur.execute(f"""
            SELECT cl.CallId, cl.RunId,
                   cl.PrincipalCode AS Region,
                   cl.EndpointCode, cl.HttpMethod, cl.Url,
                   cl.HttpStatus, cl.ResponseStatus, cl.DurationMs,
                   cl.ExternalRef, cl.ErrorDetail, cl.CalledAt
            FROM   API.CallLog cl
            WHERE  cl.RunId IN ({ph})
            ORDER  BY cl.CalledAt
        """, self.run_ids)
        rows = [tuple(r) for r in cur.fetchall()]
        self._write_rows(ws, rows, err_col=11)
        logging.info("  API Calls sheet: %d rows", len(rows))

    def _sheet_assets(self) -> None:
        headers = ["OrderNumber","Region","AssetType","Sequence",
                   "Filename","FileExtension","FileSizeBytes",
                   "LocalFilePath","DownloadStatus",
                   "Description","ApiSourceUrl"]
        widths  = [14,8,14,10,35,8,14,55,16,50,60]
        ws = self._add_sheet("Assets", C_SLATE, headers, widths)

        if not self.order_numbers:
            return
        ph  = ",".join("?" * len(self.order_numbers))
        cur = self.db.smf.cursor()
        cur.execute(f"""
            SELECT ba.OrderNumber,
                   ISNULL(sc.Region, 'ROI') AS Region,
                   ba.AssetType, ba.AssetSequence,
                   ba.Filename, ba.FileExtension, ba.FileSizeBytes,
                   ba.LocalFilePath, ba.DownloadStatus,
                   ba.AssetDescription, ba.ApiSourceUrl
            FROM   [SMR].[Binary_Assets] ba
            LEFT   JOIN [SMR].[Status_Changes] sc
                   ON sc.OrderNumber = ba.OrderNumber
            WHERE  ba.OrderNumber IN ({ph})
            GROUP  BY ba.OrderNumber, sc.Region, ba.AssetType,
                      ba.AssetSequence, ba.Filename, ba.FileExtension,
                      ba.FileSizeBytes, ba.LocalFilePath, ba.DownloadStatus,
                      ba.AssetDescription, ba.ApiSourceUrl
            ORDER  BY ba.OrderNumber, ba.AssetType, ba.AssetSequence
        """, self.order_numbers)
        rows = [tuple(r) for r in cur.fetchall()]
        self._write_rows(ws, rows)
        logging.info("  Assets sheet: %d rows", len(rows))

    def _sheet_status_changes(self) -> None:
        headers = ["Region","OrderId","OrderNumber",
                   "OldStatus","NewStatus","Source_Order_Updated","LoggedAt"]
        widths  = [8,12,14,20,20,24,24]
        ws = self._add_sheet("Status Changes", C_SLATE, headers, widths)

        if not self.order_numbers:
            return
        ph  = ",".join("?" * len(self.order_numbers))
        cur = self.db.platform.cursor()
        cur.execute(f"""
            SELECT sl.Region, sl.Order_Id, sl.Order_Id AS OrderNumber,
                   sl.Old_Status, sl.New_Status,
                   sl.Source_Order_Updated, sl.LoggedAt
            FROM   SMR.OrderStatusLog sl
            JOIN   SMR.OrderStatus    os
                   ON os.Region=sl.Region AND os.Order_Id=sl.Order_Id
            WHERE  os.Order_Number IN ({ph})
            ORDER  BY sl.LoggedAt DESC
        """, self.order_numbers)
        self._write_rows(ws, [tuple(r) for r in cur.fetchall()])

    def _sheet_errors(self) -> None:
        headers = ["EventId","Level","AppCode","JobCode",
                   "Source","Message","Detail","LoggedAt"]
        widths  = [10,8,10,16,30,50,60,22]
        ws = self._add_sheet("Errors", C_RED, headers, widths)

        if not self.run_ids:
            return
        ph  = ",".join("?" * len(self.run_ids))
        cur = self.db.platform.cursor()
        cur.execute(f"""
            SELECT e.EventId, e.Level, e.AppCode, e.JobCode,
                   e.Source, e.Message, e.Detail, e.LoggedAt
            FROM   LOG.Events e
            WHERE  e.AppCode = 'SMR'
              AND  e.Level IN ('ERROR','FATAL')
              AND  e.RunId IN ({ph})
            ORDER  BY e.LoggedAt DESC
        """, self.run_ids)
        self._write_rows(ws, [tuple(r) for r in cur.fetchall()])

    def save(self, out_path: Path) -> None:
        out_path.parent.mkdir(parents=True, exist_ok=True)
        self.wb.save(str(out_path))
        logging.info("Excel workbook saved: %s", out_path)


# =============================================================================
#  ENRICHMENT ENGINE
# =============================================================================

def _collect_ids(obj: Any, key_path: list[str], found: Set[str]) -> None:
    """Recursively collect string IDs at a given key path from nested dicts/lists."""
    if isinstance(obj, dict):
        val = obj
        for k in key_path:
            if not isinstance(val, dict): break
            val = val.get(k)
        if val and isinstance(val, (str, int)):
            found.add(str(val))
        for v in obj.values():
            _collect_ids(v, key_path, found)
    elif isinstance(obj, list):
        for item in obj:
            _collect_ids(item, key_path, found)


def enrich_order(event: dict, api: SmartRoutesClient,
                 writer: SmfWriter, wb: ExcelWorkbook,
                 region: str, db: "DbLayer", db_run_id: int) -> dict:
    """
    Full API enrichment for one order.
    Returns metrics dict: {calls, assets, photos, errors}.
    """
    oid   = str(event["Order_Id"])
    onum  = str(event["Order_Number"])
    t0    = time.monotonic()
    calls = 0
    assets = 0
    photos = []
    errors = 0

    try:
        # ── 0. Register FPE control record ────────────────────────────────
        # Creates FPE000001 style ID in API.EventControl before enrichment.
        # Idempotent — safe to re-run for the same event.
        fpe_id = "UNKNOWN"
        cur_ctl = db.platform.cursor()
        cur_ctl.execute(
            "EXEC API.register_event @SMR_EventId=?,@Region=?,@Order_Id=?,"
            "@Order_Number=?,@Order_Status=?,@RunId=?",
            (event.get("EventId"), region,
             int(oid), onum,
             str(event.get("Order_Status","")),
             db_run_id))
        row = cur_ctl.fetchone()
        if row:
            fpe_id = row[0]
            logging.info("  FPE: %s  (EventId=%s)", fpe_id, event.get("EventId"))
        cur_ctl.execute(
            "EXEC API.update_event_status @SMR_EventId=?,@Status='ENRICHING'",
            (event.get("EventId"),))
        db.commit_platform()

        # ── 1. Order ───────────────────────────────────────────────────────
        st, raw = api.get(f"/orders/{oid}", order_ref=onum); calls += 1
        order   = SmartRoutesClient.unwrap(f"/orders/{oid}", raw)
        if not isinstance(order, dict) or "_error" in order:
            raise ValueError(f"GET /orders/{oid} failed: {order}")
        writer.write_order(order, region)

        # ── Classify event against Azyra spec ─────────────────────────────
        order_status  = writer._s(order, "status") or str(event.get("Order_Status",""))
        stop_reason   = None
        for _s_cls in (order.get("stops") or []):
            fr = _s_cls.get("failed_reason")
            if isinstance(fr, dict):
                stop_reason = writer._s(fr, "reason")
            elif isinstance(fr, str):
                stop_reason = fr
            if stop_reason: break
        azyra_class = classify_event(order_status, stop_reason)
        logging.info("  Azyra class: %s → %s  (sig=%s photo=%s scan=%s)",
                     azyra_class.get("azyra_event"),
                     azyra_class.get("azyra_effect"),
                     azyra_class.get("sig","—"),
                     azyra_class.get("photo","—"),
                     azyra_class.get("scan","—"))

        # Write classification back to EventControl
        db.platform.cursor().execute(
            "UPDATE API.EventControl SET Notes=? WHERE SMR_EventId=?",
            (f"Azyra:{azyra_class.get('azyra_event')} | "
             f"Effect:{azyra_class.get('azyra_effect')} | "
             f"Sig:{azyra_class.get('sig','N/A')} | "
             f"Photo:{azyra_class.get('photo','N/A')} | "
             f"Scan:{azyra_class.get('scan','N/A')}",
             event.get("EventId")))
        db.commit_platform()

        # Stops (with photo resolution)
        route_id = ""
        for stop in (order.get("stops") or []):
            if not isinstance(stop, dict): continue
            rid = str(stop.get("route_id") or "")
            if rid: route_id = rid
            photo_urls = writer.write_stop(stop, rid, oid, api)
            photos.extend(photo_urls)

        # ── 2. Customer ────────────────────────────────────────────────────
        cid = str((order.get("customer") or {}).get("id") or "")
        if cid:
            st, raw = api.get(f"/customers/{cid}", order_ref=onum); calls += 1
            cust = SmartRoutesClient.unwrap(f"/customers/{cid}", raw)
            if isinstance(cust, dict) and "_error" not in cust:
                writer.write_customer(cust, region)

        # ── 3. Route ───────────────────────────────────────────────────────
        # Route response contains full stop objects with photos[] — most
        # reliable source for current routes (stops not yet archived).
        route_photo_urls: list[str] = []
        if route_id:
            st, raw = api.get(f"/routes/{route_id}", order_ref=onum); calls += 1
            route = SmartRoutesClient.unwrap(f"/routes/{route_id}", raw)
            if isinstance(route, dict) and "_error" not in route:
                route_photo_urls = writer.write_route(route, region)
                logging.info("    route %s: %d photo URL(s) via route response",
                             route_id, len(route_photo_urls))
                # Also update stop email/tag/availabledays from route stop objects
                for rs in (route.get("stops") or []):
                    if not isinstance(rs, dict) or not rs.get("id"): continue
                    rsid = str(rs["id"])
                    for em in (rs.get("emails") or []):
                        if isinstance(em, dict) and em.get("email"):
                            writer._ins_if_new("Stop_Emails",
                                ["SMR_StopId","Email"],
                                [rsid, str(em["email"])],[],[])
                    for tg in (rs.get("tags") or []):
                        if tg: writer._ins_if_new("Stop_Tags",
                            ["SMR_StopId","Tag"],[rsid,str(tg)],[],[])
                    for dy in (rs.get("available_days") or []):
                        if dy: writer._ins_if_new("Stop_AvailableDays",
                            ["SMR_StopId","DayName"],[rsid,str(dy)],[],[])
                # Merge route photos into master photo set
                photos = list({u: None for u in photos + route_photo_urls})

                # ── 4. Plan ────────────────────────────────────────────────
                pid = str(route.get("plan_id") or "")
                if pid:
                    st, raw = api.get(f"/plans/{pid}", order_ref=onum)
                    calls += 1
                    plan = (raw.get("plan", raw)
                            if isinstance(raw, dict) else {})
                    # Collect photos from plan stop objects too
                    for pr in (plan.get("routes") or []):
                        for ps in (pr.get("stops") or []):
                            for pu in (ps.get("photos") or []):
                                if isinstance(pu, str) and pu and pu not in photos:
                                    photos.append(pu)
                    # Plan-level questionnaire submissions
                    for qs in (plan.get("driver_questionnaire_submissions") or []):
                        if isinstance(qs, dict) and qs.get("id"):
                            q_ids.add(str(qs["id"]))

        # ── 5. Vehicles ────────────────────────────────────────────────────
        v_ids: Set[str] = set()
        _collect_ids(order, ["vehicle_id"], v_ids)
        _collect_ids(order, ["vehicle_assignment", "vehicle_id"], v_ids)
        for vid in sorted(v_ids):
            st, raw = api.get(f"/vehicles/{vid}", order_ref=onum); calls += 1
            veh = SmartRoutesClient.unwrap(f"/vehicles/{vid}", raw)
            if isinstance(veh, dict) and "_error" not in veh:
                writer.write_vehicle(veh, region)

        # ── 6. Questionnaires ──────────────────────────────────────────────
        q_ids: Set[str] = set()
        for stop in (order.get("stops") or []):
            for qs in (stop.get("driver_questionnaire_submissions") or []):
                if isinstance(qs, dict) and qs.get("id"):
                    q_ids.add(str(qs["id"]))
        img_urls: list[str] = []
        for qid in sorted(q_ids):
            st, raw = api.get(f"/driver-questionnaire-submission/{qid}",
                              order_ref=onum); calls += 1
            sub = (raw.get("driver_questionnaire_submission", raw)
                   if isinstance(raw, dict) else {})
            if isinstance(sub, dict) and "_error" not in sub:
                img_urls.extend(writer.write_questionnaire(sub, region))

        writer.db.commit_smf()

        # ── 7. Binary assets ─────────────────────────────────────────────────
        # Strategy: exhaust ALL photo sources before downloading.
        # 1. Signatures from embedded stop (order response)
        # 2. Photos from Stop_Photos table (populated from order + route + plan)
        #    — deduped by URL so we never download the same image twice
        # 3. Questionnaire images
        # 4. Order attachments
        # Keep trying every URL — log FAIL per URL but never give up on the set.
        if DOWNLOAD_ASSETS:
            # ── Signatures ──────────────────────────────────────────────────
            for stop in (order.get("stops") or []):
                sig      = writer._s(stop, "signature")
                stop_addr= writer._s(stop, "address")
                sid_s    = writer._s(stop, "id")
                if sig:
                    logging.info("    ↓ SIGNATURE  %s", sig)
                    path = writer.download_asset(
                        sig, "SIGNATURE", onum, 1, api,
                        stop_address=stop_addr,
                        order_status=str(event.get("Order_Status","")))
                    calls += 1
                    if path: assets += 1
                    wb.add_asset(onum, region, "SIGNATURE", 1, sig, path,
                                 "OK" if path else "FAIL")

                # ── Photos — read ALL from Stop_Photos (every source merged) ──
                # Stop_Photos was populated from order + route + plan responses
                # giving us the complete deduplicated set.
                if sid_s:
                    cur_ph = writer.db.smf.cursor()
                    cur_ph.execute(
                        f"SELECT PhotoUrl, Sequence "
                        f"FROM   {writer.T('Stop_Photos')} "
                        f"WHERE  SMR_StopId=? "
                        f"ORDER  BY Sequence",
                        sid_s)
                    photo_rows = cur_ph.fetchall()

                    # Also add any photos we collected live from route/plan
                    # that might not be in Stop_Photos yet (edge case)
                    db_urls = {r[0] for r in photo_rows}
                    next_seq = (max((r[1] or 0) for r in photo_rows) + 1
                                if photo_rows else 1)
                    for extra_url in photos:
                        if extra_url not in db_urls:
                            pid_extra = writer._id_from_url(
                                extra_url, r'/photos/(\d+)')
                            writer._ins_if_new(
                                "Stop_Photos",
                                ["SMR_StopId","PhotoUrl"], [sid_s, extra_url],
                                ["Sequence","SMR_PhotoId"],
                                [next_seq, pid_extra])
                            photo_rows.append((extra_url, next_seq))
                            next_seq += 1
                    writer.db.commit_smf()

                    total_photos = len(photo_rows)
                    logging.info("    stop %s: downloading %d photo(s)",
                                 sid_s, total_photos)

                    for purl, pseq in photo_rows:
                        logging.info("    ↓ PHOTO [%d/%d]  %s",
                                     pseq, total_photos, purl)
                        path = writer.download_asset(
                            purl, "PHOTO", onum, pseq, api,
                            stop_address=stop_addr,
                            total_in_set=total_photos)
                        calls += 1
                        if path:
                            assets += 1
                        else:
                            # Retry once with full URL if relative path failed
                            if not purl.startswith("http"):
                                full_url = f"https://api.smartroutes.io{purl}"
                                logging.info("    ↺ retrying with full URL: %s",
                                             full_url)
                                path = writer.download_asset(
                                    full_url, "PHOTO", onum, pseq, api,
                                    stop_address=stop_addr,
                                    total_in_set=total_photos)
                                calls += 1
                                if path: assets += 1
                        wb.add_asset(onum, region, "PHOTO", pseq, purl, path,
                                     "OK" if path else "FAIL")

            # ── Questionnaire images ───────────────────────────────────────
            for seq, iurl in enumerate(img_urls, 1):
                logging.info("    ↓ QUEST_IMAGE [%d]  %s", seq, iurl)
                path = writer.download_asset(
                    iurl, "QUEST_IMAGE", onum, seq, api)
                calls += 1
                if path: assets += 1
                wb.add_asset(onum, region, "QUEST_IMAGE", seq, iurl, path,
                             "OK" if path else "FAIL")

            writer.db.commit_smf()

        # ── 7b. Order attachments — PDFs/images linked to the order ─────────
        # GET /orders/{id}/attachments returns [{id, name}]
        # Binary download via same URL pattern
        if DOWNLOAD_ASSETS:
            att_st, att_raw = api.get(
                f"/orders/{oid}/attachments", order_ref=onum); calls += 1
            att_list = (att_raw if isinstance(att_raw, list)
                        else att_raw.get("attachments", [])
                        if isinstance(att_raw, dict) else [])
            for seq, att in enumerate(att_list, 1):
                if not isinstance(att, dict): continue
                att_id   = str(att.get("id") or "")
                att_name = str(att.get("name") or "")
                if not att_id: continue
                # Try common URL patterns for attachment binary
                for att_url in [
                    f"/orders/{oid}/attachments/{att_id}",
                    f"/attachments/{att_id}",
                ]:
                    att_path = writer.download_asset(
                        att_url, "ATTACHMENT", onum, seq, api,
                        description=f"Order attachment: {att_name} — order {onum}",
                        stop_address=None)
                    calls += 1
                    if att_path:
                        assets += 1
                        logging.info("    ↓ ATTACHMENT → %s", att_name)
                        break
                else:
                    logging.warning("    ✗ attachment %s (%s) — could not download",
                                    att_name, att_id)

        # ── 8. Status change ───────────────────────────────────────────────
        old_status = str(event.get("Order_Status") or "")
        new_status = writer._s(order, "status") or old_status
        writer.write_status_change(oid, onum, new_status, region, writer.bid)
        writer.db.commit_smf()

        if old_status != new_status:
            wb.add_status_change(oid, onum, region, old_status, new_status)

        # Mark FPE as ENRICHED
        db.platform.cursor().execute(
            "EXEC API.update_event_status "
            "@SMR_EventId=?,@Status='ENRICHED',"
            "@APICallsMade=?,@AssetsDownloaded=?",
            (event.get("EventId"), calls, assets))
        db.commit_platform()

    except Exception as exc:
        errors += 1
        writer.db.rollback_smf()
        logging.exception("  ✗ FAILED %s (%s): %s", onum, oid, exc)
        wb.add_error(region, oid, onum, str(exc))
        try:
            db.platform.cursor().execute(
                "EXEC API.update_event_status "
                "@SMR_EventId=?,@Status='FAILED',@ErrorDetail=?",
                (event.get("EventId"), str(exc)[:2000]))
            db.commit_platform()
        except Exception:
            pass

    elapsed = time.monotonic() - t0
    result  = "OK" if not errors else "FAIL"
    logging.info("  %s %s — %d calls  %d assets  %.1fs",
                 "✓" if not errors else "✗", onum, calls, assets, elapsed)

    wb.add_event(event, calls, elapsed, result, len(photos))
    return {"calls": calls, "assets": assets, "errors": errors}


# =============================================================================
#  REGION RUNNER
# =============================================================================

def run_region(db: DbLayer, cred: dict, events: list[dict],
               wb: ExcelWorkbook) -> dict:
    region = cred["region"]
    run    = JobRun(db, region, cred["env"])

    bid    = db.smf.cursor().execute(
        f"INSERT INTO [SMR].[Sync_Batches] (TriggerType,Region) "
        f"OUTPUT INSERTED.SyncBatchId VALUES ('ENRICHMENT',?)",
        (region,)).fetchone()[0]
    db.commit_smf()

    writer  = SmfWriter(db, bid)
    call_log = CallLogger(db, run.run_id, region, cred["env"])
    api     = SmartRoutesClient(cred["base_url"], cred["api_key"], call_log)

    total_calls = total_assets = total_errors = 0
    started     = datetime.now(timezone.utc)

    for i, event in enumerate(events, 1):
        onum = str(event.get("Order_Number",""))
        oid  = str(event.get("Order_Id",""))
        logging.info("=" * 65)
        logging.info("[%s %d/%d]  Order %s  —  %s",
                     region, i, len(events), onum,
                     event.get("Order_Status",""))
        logging.info("=" * 65)

        metrics = enrich_order(event, api, writer, wb, region, db, run.run_id)
        total_calls  += metrics["calls"]
        total_assets += metrics["assets"]
        total_errors += metrics["errors"]

        if not metrics["errors"]:
            db.mark_events_processed(region, oid)
            db.commit_platform()

        # Flush API call records to Excel
        wb.add_api_calls(call_log.records)
        call_log.records.clear()

    # Close batch
    db.smf.cursor().execute(
        "UPDATE [SMR].[Sync_Batches] SET BatchCompleted=SYSUTCDATETIME(),"
        "OrdersProcessed=?,APICallsMade=?,Errors=? WHERE SyncBatchId=?",
        (len(events), total_calls, total_errors, bid))
    db.commit_smf()

    run.complete(len(events), total_calls,
                 f"{total_errors} order errors" if total_errors else None)

    return {
        "orders": len(events), "calls": total_calls,
        "assets": total_assets, "errors": total_errors,
        "elapsed": (datetime.now(timezone.utc) - started).total_seconds()
    }


# =============================================================================
#  MAIN
# =============================================================================

def main() -> None:
    ap = argparse.ArgumentParser(
        description="SmartRoutes Data Enrichment — Step 3 of 3")
    ap.add_argument("--region",      default=None)
    ap.add_argument("--reprocess",   action="store_true")
    ap.add_argument("--order",       default=None)
    ap.add_argument("--no-assets",   action="store_true")
    ap.add_argument("--no-excel",    action="store_true")
    args = ap.parse_args()

    global DOWNLOAD_ASSETS, GENERATE_EXCEL
    if args.no_assets: DOWNLOAD_ASSETS = False
    if args.no_excel:  GENERATE_EXCEL  = False

    log_path = setup_logging()
    started  = datetime.now(timezone.utc)
    wall_t0  = time.monotonic()

    db   = DbLayer()
    creds = db.get_credentials(args.region)
    if not creds:
        logging.error("No active SMR credentials in CFG.Credentials "
                      "(AppCode='SMR', Active=1)")
        sys.exit(1)

    regions = [c["region"] for c in creds]
    logging.info("Regions: %s  |  assets=%s  excel=%s",
                 regions, DOWNLOAD_ASSETS, GENERATE_EXCEL)

    all_metrics:   dict[str, dict] = {}
    all_run_ids:   list[int]       = []
    all_order_nums: list[str]      = []

    for cred in creds:
        region = cred["region"]
        events = db.load_events(
            region=region,
            reprocess=args.reprocess,
            order_filter=args.order)

        if not events:
            logging.info("[%s] Nothing to enrich.", region)
            all_metrics[region] = {"orders":0,"calls":0,"assets":0,"errors":0}
            continue

        metrics = run_region(db, cred, events, _NullWb())
        all_metrics[region] = metrics
        all_order_nums.extend(str(e["Order_Number"]) for e in events)

    # Collect run IDs created during this execution from API.JobRuns
    if all_order_nums:
        cur = db.platform.cursor()
        cur.execute("""
            SELECT DISTINCT RunId FROM API.JobRuns
            WHERE  JobCode=? AND StartedAt >= ?
            ORDER  BY RunId
        """, (JOB_CODE, started))
        all_run_ids = [r[0] for r in cur.fetchall()]

    wall_elapsed = time.monotonic() - wall_t0

    # Console summary
    logging.info("")
    logging.info("=" * 65)
    logging.info("  %-8s %8s %8s %8s %8s %8s",
                 "Region","Orders","Calls","Assets","Errors","Secs")
    logging.info("  " + "-" * 63)
    any_errors = False
    for region, m in all_metrics.items():
        logging.info("  %-8s %8d %8d %8d %8d %8.1f",
                     region, m["orders"], m["calls"],
                     m["assets"], m["errors"], m.get("elapsed",0))
        if m["errors"]: any_errors = True
    logging.info("=" * 65)

    # Excel workbook — built from DB queries (authoritative, not in-memory)
    if GENERATE_EXCEL and all_order_nums:
        wb = ExcelWorkbook(
            db           = db,
            run_ids      = all_run_ids,
            order_numbers= list(dict.fromkeys(all_order_nums)),  # deduplicated
            regions      = regions,
            metrics      = all_metrics,
            started      = started,
            elapsed      = wall_elapsed)
        wb.build()
        out_path = (EXCEL_OUT_DIR /
                    f"SMR_Enrich_{datetime.now():%Y%m%d_%H%M%S}.xlsx")
        wb.save(out_path)
    elif GENERATE_EXCEL:
        logging.info("No orders processed — Excel workbook skipped.")

    logging.info("Log: %s", log_path)

    try: db.platform.close()
    except Exception: pass
    try: db.smf.close()
    except Exception: pass

    sys.exit(1 if any_errors else 0)


class _NullWb:
    """No-op workbook when --no-excel is set."""
    def add_event(self, *a, **kw): pass
    def add_api_calls(self, *a, **kw): pass
    def add_asset(self, *a, **kw): pass
    def add_status_change(self, *a, **kw): pass
    def add_error(self, *a, **kw): pass


if __name__ == "__main__":
    main()
