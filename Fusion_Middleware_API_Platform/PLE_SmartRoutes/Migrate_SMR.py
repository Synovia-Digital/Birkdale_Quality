#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# =============================================================================
# Fusion Integration Platform — SmartRoutes Incremental Order Sync
# -----------------------------------------------------------------------------
# Product      : Fusion Integration Platform
# Module       : SmartRoutes RAW Incremental Ingestion
# Version      : 2.0.0
# Copyright    : © Synovia Digital
#
# Description
# -----------
# Watermark-driven delta load of SmartRoutes Orders and Stops for all
# active regions (ROI, NI) into the Fusion Integration Platform.
#
# Key changes from v1.x
# ---------------------
# - Config file (SMR_config.json) RETIRED — credentials from CFG.Credentials
# - Target DB is now Fusion_Integration_Platform (not fusion_express_Production)
# - RAW.SMR_Orders / RAW.SMR_OrderStops (not SMR.Raw_SmartrouteOrders)
# - Watermarks in API.Watermarks (not EXC.Smartroutes_ETL_Watermark)
# - Run logging in API.JobRuns (not EXC.Smartroutes_ETL_RunLog)
# - Every API call logged to API.CallLog
# - Full field capture incl. actual_completed_lat/lng, signature_lat/lng,
#   failed_reason, photos, vehicle_assignment
# - Regions driven by CFG.Credentials rows (AppCode=SMR, Active=1)
#
# Config
# ------
#   D:\Configuration\Fusion.ini  [database]  server / user / password
#
# =============================================================================

import configparser
import json
import re
import sys
import time
from datetime import datetime, timezone
from typing import Any, Optional
from urllib.parse import urlsplit, urlunsplit, parse_qs, urlencode

import pyodbc
import requests

# =============================================================================
#  CONFIG
# =============================================================================

INI_PATH     = r"D:\Configuration\Fusion.ini"
TARGET_DB    = "Fusion_Integration_Platform"
APP_CODE     = "SMR"
JOB_CODE     = "SMR_INCREMENTAL"
PAGE_LIMIT   = 100
TIMEOUT_SECS = 90
APP_VERSION  = "2.0.0"

ACCESS_HEADER = "x-access-key"
BASE_HEADERS  = {
    "Accept":     "application/json",
    "User-Agent": f"Fusion-Integration-Platform/{APP_VERSION} (+https://synovia.digital)"
}

# =============================================================================
#  DATABASE
# =============================================================================

def connect_db() -> pyodbc.Connection:
    ini = configparser.ConfigParser()
    ini.read(INI_PATH, encoding="utf-8")
    db = ini["database"]
    # strip quotes AND curly braces — INI may store driver as
    # {ODBC Driver 17 for SQL Server} which must not be double-wrapped
    g  = lambda k, d="": db.get(k, d).strip().strip('"').strip("'").strip('{}')
    conn_str = (
        f"DRIVER={{{g('driver','ODBC Driver 17 for SQL Server')}}};"
        f"SERVER={g('server')};DATABASE={TARGET_DB};"
        f"UID={g('user')};PWD={g('password')};"
        "Encrypt=yes;TrustServerCertificate=no;Connection Timeout=30;"
    )
    conn = pyodbc.connect(conn_str, autocommit=False)
    print(f"[DB] Connected: {g('server')} / {TARGET_DB}")
    return conn


def get_active_regions(conn: pyodbc.Connection) -> list[dict]:
    """
    Return all active SMR credential rows from CFG.Credentials.
    Each row defines one region (ROI, NI, etc.) with its own API key.
    """
    cur = conn.cursor()
    cur.execute("""
        SELECT c.PrincipalCode, c.EnvCode, c.ApiKey,
               e.BaseUrl,
               ISNULL(c.ActAs, c.PrincipalCode) AS Region
        FROM   CFG.Credentials   c
        JOIN   CFG.Environments  e
               ON e.AppCode = c.AppCode AND e.EnvCode = c.EnvCode
        WHERE  c.AppCode = ? AND c.Active = 1
        ORDER  BY c.EnvCode, c.PrincipalCode
    """, (APP_CODE,))
    rows = cur.fetchall()
    if not rows:
        raise ValueError(
            f"No active credentials for AppCode='{APP_CODE}' in CFG.Credentials. "
            f"Add a row before running.")
    regions = []
    for row in rows:
        principal, env, api_key, base_url, region = row
        # Derive region label from EnvCode + PrincipalCode
        # Convention: PLE/PRD → ROI, PLE/NI_PRD → NI  (or use ActAs column)
        label = _derive_region_label(env, principal, region)
        regions.append({
            "label":      label,
            "principal":  principal,
            "env":        env,
            "api_key":    api_key,
            "base_url":   base_url.rstrip("/"),
        })
        print(f"[CFG] Region '{label}': {principal}/{env}  {base_url}")
    return regions


def _derive_region_label(env: str, principal: str, act_as: str) -> str:
    """
    Determine the region label (ROI/NI) from credential fields.
    Priority: ActAs column → env suffix → 'ROI' default.
    """
    if act_as and act_as not in (principal,):
        return act_as.upper()
    for fragment in ('_NI', '.NI', '-NI', 'NI'):
        if fragment in env.upper() or fragment in principal.upper():
            return 'NI'
    return 'ROI'


# =============================================================================
#  WATERMARKS  (API.Watermarks)
# =============================================================================

def _wm_resource(entity: str, region: str) -> str:
    return f"{entity}_{region.upper()}"


def get_watermark(conn: pyodbc.Connection, region: str) -> datetime:
    resource = _wm_resource("orders", region)
    cur = conn.cursor()
    cur.execute(
        "SELECT LastUpdated FROM API.Watermarks WITH (UPDLOCK, HOLDLOCK) "
        "WHERE AppCode=? AND Resource=?",
        (APP_CODE, resource))
    row = cur.fetchone()
    if row and row[0]:
        return row[0].replace(tzinfo=timezone.utc)
    # Auto-seed
    cur.execute(
        "INSERT INTO API.Watermarks (AppCode, Resource, JobCode, Note) "
        "SELECT ?,?,?,'Auto-seeded by v"+APP_VERSION+"' "
        "WHERE NOT EXISTS (SELECT 1 FROM API.Watermarks WHERE AppCode=? AND Resource=?)",
        (APP_CODE, resource, JOB_CODE, APP_CODE, resource))
    conn.commit()
    print(f"  [{region}] Watermark auto-seeded at 1970-01-01")
    return datetime(1970, 1, 1, tzinfo=timezone.utc)


def set_watermark(conn: pyodbc.Connection, region: str, dt: datetime) -> None:
    resource = _wm_resource("orders", region)
    conn.cursor().execute(
        "UPDATE API.Watermarks SET LastUpdated=?, UpdatedAt=SYSUTCDATETIME(), "
        "Note='Advanced by "+JOB_CODE+" v"+APP_VERSION+"' "
        "WHERE AppCode=? AND Resource=?",
        (dt.replace(tzinfo=None), APP_CODE, resource))


# =============================================================================
#  RUN LOGGING  (API.JobRuns)
# =============================================================================

def start_run(conn: pyodbc.Connection, region: str,
              env: str, wm_start: datetime) -> int:
    cur = conn.cursor()
    cur.execute(
        "INSERT INTO API.JobRuns "
        "(JobCode, PrincipalCode, AppCode, EnvCode, TriggerType, StartedAt) "
        "OUTPUT INSERTED.RunId "
        "VALUES (?,?,?,?,'SCHEDULED',SYSUTCDATETIME())",
        (JOB_CODE, f"SMR_{region}", APP_CODE, env))
    run_id = cur.fetchone()[0]
    conn.commit()
    return run_id


def end_run(conn: pyodbc.Connection, run_id: int, status: str,
            records_in: int, records_out: int,
            error: Optional[str] = None) -> None:
    conn.cursor().execute(
        "UPDATE API.JobRuns "
        "SET EndedAt=SYSUTCDATETIME(), Status=?, RecordsIn=?, RecordsOut=?, "
        "ErrorSummary=? "
        "WHERE RunId=?",
        (status, records_in, records_out,
         error[:2000] if error else None,
         run_id))


# =============================================================================
#  API CALL LOGGING  (API.CallLog)
# =============================================================================

def log_call(conn: pyodbc.Connection, run_id: int, region: str,
             env: str, method: str, url: str,
             http_status: Optional[int], response_status: Optional[str],
             response_msg: Optional[str], duration_ms: int,
             error: Optional[str] = None,
             request_params: Optional[str] = None) -> None:
    """Write one row to API.CallLog for every HTTP request made."""
    conn.cursor().execute(
        "INSERT INTO API.CallLog "
        "(RunId, PrincipalCode, AppCode, EnvCode, EndpointCode, "
        "StagingRef, HttpMethod, Url, RequestParams, "
        "HttpStatus, ResponseStatus, ResponseMessage, "
        "DurationMs, ErrorDetail, CalledAt) "
        "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,SYSUTCDATETIME())",
        (run_id, f"SMR_{region}", APP_CODE, env, "LIST_ORDERS",
         f"orders_{region}",
         method, url[:2000], request_params,
         http_status, response_status, response_msg,
         duration_ms, error[:2000] if error else None))


# =============================================================================
#  INSERTS  (RAW.SMR_Orders + RAW.SMR_OrderStops)
# =============================================================================

def insert_order(conn: pyodbc.Connection, o: dict,
                 region: str, run_id: int) -> None:
    """
    Insert one order into RAW.SMR_Orders.
    WHERE NOT EXISTS guard prevents exact duplicates within a region.
    """
    cust = o.get("customer") or {}
    conn.cursor().execute(
        "INSERT INTO RAW.SMR_Orders "
        "(RunId, Region, SMR_OrderId, OrderNumber, Status, OrderType, "
        "CustomerId, CustomerAccount, SMR_Created, SMR_Updated, RawJson) "
        "SELECT ?,?,?,?,?,?,?,?,?,?,? "
        "WHERE NOT EXISTS ("
        "  SELECT 1 FROM RAW.SMR_Orders "
        "  WHERE SMR_OrderId=? AND Region=? AND SMR_Updated=?)",
        (run_id, region,
         o.get("id"), o.get("order_number"), o.get("status"), o.get("type"),
         cust.get("id"), cust.get("account"),
         o.get("created"), o.get("updated"),
         _safe_json(o),
         # WHERE NOT EXISTS params
         o.get("id"), region, o.get("updated")))


def insert_stop(conn: pyodbc.Connection, s: dict, order_id: Any,
                region: str, run_id: int) -> None:
    """
    Insert one stop into RAW.SMR_OrderStops.
    Captures all fields including those absent from the old schema.
    """
    route = s.get("route") or {}
    fr    = s.get("failed_reason") or {}
    failed_reason_text = (fr.get("reason") if isinstance(fr, dict)
                          else str(fr) if fr else None)

    # Photo count — photos field is either None, a count int, or a list
    photos = s.get("photos")
    photo_count = (len(photos) if isinstance(photos, list)
                   else int(photos) if isinstance(photos, int)
                   else None)

    conn.cursor().execute(
        "INSERT INTO RAW.SMR_OrderStops "
        "(RunId, Region, SMR_StopId, SMR_OrderId, SMR_RouteId, "
        "Address, Postcode, Phone, Lat, Lng, PlannedDistance, "
        "ArrivalDate, DepartureDate, EstimatedArrivalTime, EstimatedDepartureTime, "
        "ActualCompletedTs, ActualCompletedLat, ActualCompletedLng, "
        "ActualArrivalTime, ActualDuration, "
        "SignatureUrl, SignatureLat, SignatureLng, SignedBy, PhotoCount, "
        "DeliveryNotes, DriverNotes, FailedReason, "
        "TrackingLink, RouteDate, RouteStartedTs, RawJson) "
        "SELECT ?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,? "
        "WHERE NOT EXISTS ("
        "  SELECT 1 FROM RAW.SMR_OrderStops "
        "  WHERE SMR_StopId=? AND Region=? AND (ActualCompletedTs=? OR (ActualCompletedTs IS NULL AND ? IS NULL)))",
        (run_id, region,
         s.get("id"), order_id, s.get("route_id"),
         s.get("address"), s.get("postcode"), s.get("phone"),
         s.get("lat"), s.get("lng"), s.get("planned_distance"),
         s.get("arrival_date"), s.get("departure_date"),
         s.get("estimated_arrival_time"), s.get("estimated_departure_time"),
         s.get("actual_completed_ts"),
         s.get("actual_completed_lat"), s.get("actual_completed_lng"),
         s.get("actual_arrival_time"), s.get("actual_duration"),
         s.get("signature"),
         s.get("signature_lat"), s.get("signature_lng"),
         s.get("signed_by"), photo_count,
         s.get("delivery_notes"), s.get("driver_notes"), failed_reason_text,
         s.get("tracking_link"),
         route.get("date"), route.get("started_ts"),
         _safe_json(s),
         # WHERE NOT EXISTS params
         s.get("id"), region,
         s.get("actual_completed_ts"), s.get("actual_completed_ts")))


def _safe_json(obj: dict, max_len: int = 32000) -> Optional[str]:
    """Serialise dict to JSON string, truncating if over max_len."""
    try:
        s = json.dumps(obj, ensure_ascii=False, separators=(',',':'))
        return s[:max_len] if len(s) > max_len else s
    except Exception:
        return None


# =============================================================================
#  PAGINATION HARDENING  (unchanged from v1.1.0 — proven reliable)
# =============================================================================

def normalise_next_url(u: str) -> str:
    u = u.replace("/?", "?")
    p = urlsplit(u)
    return urlunsplit((p.scheme, p.netloc, p.path, p.query, p.fragment))


def rebuild_next_urls(base_url: str, page_info: str) -> list[str]:
    root = base_url.rstrip("/")
    urls = [
        root + "?" + urlencode({"page_info": page_info, "limit": PAGE_LIMIT}),
        root + "/?" + urlencode({"page_info": page_info, "limit": PAGE_LIMIT}),
        root + "?" + urlencode({"page_info": page_info}),
    ]
    return list(dict.fromkeys(urls))


def get_next_response(resp: requests.Response, headers: dict,
                      base_url: str) -> Optional[requests.Response]:
    link = resp.headers.get("Link") or resp.headers.get("link")
    if link:
        for part in link.split(","):
            m = re.search(r'<([^>]+)>;\s*rel="?next"?', part, flags=re.I)
            if m:
                raw = m.group(1)
                for candidate in {raw, normalise_next_url(raw)}:
                    r = requests.get(candidate, headers=headers, timeout=TIMEOUT_SECS)
                    if r.ok:
                        return r
        m = re.search(r'page_info=([^&>]+)', link)
        if m:
            for u in rebuild_next_urls(base_url, m.group(1)):
                r = requests.get(u, headers=headers, timeout=TIMEOUT_SECS)
                if r.ok:
                    return r
    return None


# =============================================================================
#  ISO / DATETIME HELPERS
# =============================================================================

def iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def parse_dt(x: Optional[str]) -> Optional[datetime]:
    if not x:
        return None
    return datetime.fromisoformat(x.replace("Z", "+00:00")).astimezone(timezone.utc)


# =============================================================================
#  SINGLE-REGION SYNC
# =============================================================================

def sync_region(conn: pyodbc.Connection, region: dict) -> dict:
    """
    Run full incremental sync for one region.
    Returns a summary dict.
    """
    label    = region["label"]
    env      = region["env"]
    api_key  = region["api_key"]
    base_url = region["base_url"]
    orders_url = base_url + "/orders"
    headers    = {ACCESS_HEADER: api_key, **BASE_HEADERS}

    wm_start = get_watermark(conn, label)
    run_id   = start_run(conn, label, env, wm_start)
    print(f"\n  [{label}] run_id={run_id}  watermark={iso(wm_start)}")

    orders_cnt = 0
    stops_cnt  = 0
    calls_cnt  = 0
    max_seen   = wm_start

    try:
        # SmartRoutes API does not support server-side date filtering.
        # All orders are always returned; filtering is done client-side
        # using the watermark. updated_since is silently ignored by the API.
        params: dict = {"limit": PAGE_LIMIT}
        page = 0

        t0   = time.monotonic()
        resp = requests.get(orders_url, headers=headers,
                            params=params, timeout=TIMEOUT_SECS)
        dur  = int((time.monotonic() - t0) * 1000)
        calls_cnt += 1

        log_call(conn, run_id, label, env, "GET", resp.url,
                 resp.status_code,
                 "ok" if resp.ok else "error",
                 None, dur,
                 None if resp.ok else resp.text[:500],
                 json.dumps(params))
        conn.commit()

        resp.raise_for_status()

        while True:
            page += 1
            payload = resp.json()
            orders  = payload.get("orders") or []

            # ── Early termination ─────────────────────────────────────────────
            # SmartRoutes returns orders newest-first and has no server-side
            # date filter. Once the oldest order on this page is at or before
            # the watermark, every subsequent page is also older — stop here.
            page_timestamps = [parse_dt(o.get("updated")) for o in orders
                               if o.get("updated")]
            page_min = min(page_timestamps) if page_timestamps else None
            early_exit = bool(page_min and page_min <= wm_start)

            new_on_page = sum(1 for o in orders
                              if parse_dt(o.get("updated")) and
                              parse_dt(o.get("updated")) > wm_start)
            print(f"  [{label}] page {page}: {len(orders)} orders  "
                  f"({new_on_page} new)"
                  f"{'  → early exit' if early_exit and new_on_page == 0 else ''}")

            for o in orders:
                upd = parse_dt(o.get("updated"))
                if upd:
                    max_seen = max(max_seen, upd)  # track regardless of insert
                if not (upd and upd > wm_start):
                    continue  # already in DB — skip insert, watermark already tracked

                insert_order(conn, o, label, run_id)
                orders_cnt += 1

                for s in (o.get("stops") or []):
                    insert_stop(conn, s, o.get("id"), label, run_id)
                    stops_cnt += 1

            conn.commit()

            # Stop paginating if oldest order on this page is at/before watermark
            if early_exit:
                print(f"  [{label}] early exit at page {page} — "
                      f"all subsequent pages are older than watermark")
                break

            # Next page
            t0   = time.monotonic()
            next_resp = get_next_response(resp, headers, orders_url)
            if not next_resp:
                break

            dur = int((time.monotonic() - t0) * 1000)
            calls_cnt += 1
            log_call(conn, run_id, label, env, "GET", next_resp.url,
                     next_resp.status_code,
                     "ok" if next_resp.ok else "error",
                     f"page {page+1}", dur)
            conn.commit()
            resp = next_resp

        # Advance watermark to latest updated timestamp seen from API.
        # Use max_seen (not orders_cnt) — even if all orders already existed
        # in the DB (0 inserts), we still saw their timestamps and can
        # advance. Next run will still pull all pages (API has no filter)
        # but will skip all rows client-side in < 1 second.
        if max_seen > wm_start:
            set_watermark(conn, label, max_seen)

        end_run(conn, run_id, "SUCCESS", orders_cnt, stops_cnt)
        conn.commit()

        result = {
            "region": label, "status": "SUCCESS",
            "run_id": run_id, "orders": orders_cnt,
            "stops": stops_cnt, "api_calls": calls_cnt,
        }

    except Exception as exc:
        conn.rollback()
        error_str = str(exc)
        end_run(conn, run_id, "FAILED", orders_cnt, stops_cnt, error_str)
        conn.commit()
        print(f"  [{label}] FAILED — {exc}")
        result = {
            "region": label, "status": "FAILED",
            "run_id": run_id, "orders": orders_cnt,
            "stops": stops_cnt, "api_calls": calls_cnt,
            "error": error_str,
        }

    return result


# =============================================================================
#  MAIN
# =============================================================================

def main() -> None:
    print(f"Sync_SmartRoutes_Incremental v{APP_VERSION}")
    print(f"Database: {TARGET_DB}")

    conn    = connect_db()
    regions = get_active_regions(conn)
    print(f"Regions: {[r['label'] for r in regions]}")

    results = []
    for region in regions:
        result = sync_region(conn, region)
        results.append(result)

    try:
        conn.close()
    except Exception:
        pass

    print("\n" + "=" * 60)
    any_failed = False
    for r in results:
        flag = "OK  " if r["status"] == "SUCCESS" else "FAIL"
        print(f"  [{flag}] {r['region']:6}  run_id={r['run_id']:<8} "
              f"orders={r['orders']:6}  stops={r['stops']:7}  "
              f"calls={r['api_calls']}"
              f"  {r.get('error','')}")
        if r["status"] != "SUCCESS":
            any_failed = True
    print("=" * 60)

    sys.exit(1 if any_failed else 0)


if __name__ == "__main__":
    main()