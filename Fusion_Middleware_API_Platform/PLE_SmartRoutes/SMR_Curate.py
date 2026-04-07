
#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# =============================================================================
# Fusion Integration Platform — SmartRoutes Curation
# -----------------------------------------------------------------------------
# Product      : Fusion Integration Platform
# Module       : SmartRoutes RAW → Curated Event Promotion
# Version      : 1.0.0
# Copyright    : © Synovia Digital
#
# Description
# -----------
# Step 2 of the SmartRoutes integration pipeline.
#
# Executes SMR.Process_Smartroutes against Fusion_Integration_Platform,
# promoting unprocessed rows from the append-only RAW tables into the
# curated SMR layer ready for document generation and XML event dispatch.
#
# Pipeline position
# -----------------
#   Step 1 — Sync_SmartRoutes_Incremental.py
#             Watermark-driven API pull → RAW.SMR_Orders / RAW.SMR_OrderStops
#
#   Step 2 — SMR_Curate.py  (THIS SCRIPT)
#             RAW → SMR.Events / SMR.OrderStatus / SMR.OrderStatusLog
#             via EXEC SMR.Process_Smartroutes
#
#   Step 3 — SMF_Document_Generator.py
#             SMR.Events → PDFs + Azyra XML event messages
#
# What the stored procedure does
# ------------------------------
#   1. Picks all unprocessed stops  (Event_Processed = 0) per region
#   2. Picks all unprocessed orders (status-only changes)
#   3. Resolves the latest order record (RAW is append-only, may have dupes)
#   4. Flattens order + stop into SMR.Events (one row per stop)
#   5. Upserts SMR.OrderStatus with current order state
#   6. Writes SMR.OrderStatusLog for every status transition
#   7. Increments Event_Processed counter on SMR.OrderStatus
#   8. Marks RAW rows Event_Processed = 1 so they are not re-processed
#
# Region handling
# ---------------
#   Passing @Region = NULL causes the proc to discover and loop all active
#   regions automatically (ROI, NI, or any future region in RAW tables).
#   Passing a specific region processes that region only.
#
# Config
# ------
#   D:\Configuration\Fusion.ini  [database]  server / user / password
#
# Scheduling
# ----------
#   Run immediately after Sync_SmartRoutes_Incremental.py completes.
#   Safe to run standalone at any time — idempotent, only touches
#   rows where Event_Processed = 0.
#
# Exit codes
# ----------
#   0 — success (all regions processed, metrics logged)
#   1 — failure (exception raised, error written to LOG.Events)
# =============================================================================

import configparser
import logging
import sys
import time
from datetime import datetime, timezone

import pyodbc

# =============================================================================
#  CONFIG
# =============================================================================

INI_PATH     = r"D:\Configuration\Fusion.ini"
TARGET_DB    = "Fusion_Integration_Platform"
APP_CODE     = "SMR"
JOB_CODE     = "SMR_CURATE"
APP_VERSION  = "1.0.0"

LOG_FORMAT   = "%(asctime)s | %(levelname)-7s | %(message)s"


# =============================================================================
#  LOGGING
# =============================================================================

def setup_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format=LOG_FORMAT,
        handlers=[logging.StreamHandler(sys.stdout)]
    )
    logging.info("SMR Curation v%s", APP_VERSION)
    logging.info("Database: %s", TARGET_DB)


# =============================================================================
#  DATABASE
# =============================================================================

def connect() -> pyodbc.Connection:
    ini = configparser.ConfigParser()
    ini.read(INI_PATH, encoding="utf-8")
    db = ini["database"]
    g  = lambda k, v="": db.get(k, v).strip().strip('"').strip("'").strip('{}')
    conn_str = (
        f"DRIVER={{{g('driver', 'ODBC Driver 17 for SQL Server')}}};"
        f"SERVER={g('server')};DATABASE={TARGET_DB};"
        f"UID={g('user')};PWD={g('password')};"
        "Encrypt=yes;TrustServerCertificate=no;Connection Timeout=30;"
    )
    conn = pyodbc.connect(conn_str, autocommit=True)
    logging.info("Connected: %s / %s", g('server'), TARGET_DB)
    return conn


# =============================================================================
#  PENDING CHECK
# =============================================================================

def get_pending_counts(conn: pyodbc.Connection) -> dict:
    """Return count of unprocessed rows per region before running."""
    cur = conn.cursor()
    cur.execute("""
        SELECT Region,
               SUM(stops)  AS stops,
               SUM(orders) AS orders
        FROM (
            SELECT Region, COUNT(*) AS stops, 0 AS orders
            FROM   RAW.SMR_OrderStops
            WHERE  ISNULL(Event_Processed, 0) = 0
            GROUP  BY Region
            UNION ALL
            SELECT Region, 0, COUNT(*)
            FROM   RAW.SMR_Orders
            WHERE  ISNULL(Event_Processed, 0) = 0
            GROUP  BY Region
        ) x
        GROUP BY Region
        ORDER BY Region
    """)
    rows = cur.fetchall()
    return {r[0]: {"stops": r[1], "orders": r[2]} for r in rows}


# =============================================================================
#  LOG TO DATABASE
# =============================================================================

def log_event(conn: pyodbc.Connection, level: str, message: str,
              detail: str = None) -> None:
    """Write a row to LOG.Events for audit trail."""
    try:
        conn.cursor().execute(
            "INSERT INTO LOG.Events (Level, AppCode, JobCode, Source, Message, Detail) "
            "VALUES (?,?,?,?,?,?)",
            (level, APP_CODE, JOB_CODE,
             f"SMR_Curate.py v{APP_VERSION}",
             message[:2000],
             detail[:4000] if detail else None))
    except Exception:
        pass  # never let audit logging break the main flow


# =============================================================================
#  EXECUTE PROCEDURE
# =============================================================================

def run_curation(conn: pyodbc.Connection,
                 region: str = None,
                 stop_batch: int = 0,
                 order_batch: int = 0) -> list[dict]:
    """
    Execute SMR.Process_Smartroutes and return per-region metrics.

    Parameters
    ----------
    region      : specific region to process, or None for all active regions
    stop_batch  : max stops to process per region (0 = all)
    order_batch : max orders to process per region (0 = all)

    Returns list of metric dicts, one per region processed.
    """
    cur = conn.cursor()

    region_display = region if region else "ALL"
    logging.info("Executing SMR.Process_Smartroutes @Region=%s  "
                 "@StopBatchSize=%d  @OrderBatchSize=%d",
                 region_display, stop_batch, order_batch)

    t0 = time.monotonic()

    if region:
        cur.execute(
            "EXEC SMR.Process_Smartroutes @Region=?, "
            "@StopBatchSize=?, @OrderBatchSize=?",
            (region, stop_batch, order_batch))
    else:
        cur.execute(
            "EXEC SMR.Process_Smartroutes "
            "@StopBatchSize=?, @OrderBatchSize=?",
            (stop_batch, order_batch))

    # Collect all result sets (one per region when running ALL)
    results = []
    while True:
        if cur.description:
            cols = [d[0] for d in cur.description]
            for row in cur.fetchall():
                r = dict(zip(cols, row))
                elapsed = round(time.monotonic() - t0, 1)
                r["elapsed_secs"] = elapsed
                results.append(r)
                logging.info(
                    "  [%s] stops=%s  orders=%s  events=%s  "
                    "status_changes=%s  (%.1fs)",
                    r.get("Region", "?"),
                    f"{r.get('Stops_Selected', 0):,}",
                    f"{r.get('Orders_Selected', 0):,}",
                    f"{r.get('Events_Inserted', 0):,}",
                    f"{r.get('Status_Changes_Logged', 0):,}",
                    elapsed)
        if not cur.nextset():
            break

    return results


# =============================================================================
#  SUMMARY
# =============================================================================

def print_summary(results: list[dict], pending_before: dict,
                  wall_elapsed: float) -> None:
    logging.info("")
    logging.info("=" * 65)
    logging.info("  %-8s %10s %10s %10s %10s %8s",
                 "Region", "Stops", "Orders", "Events", "Changes", "Secs")
    logging.info("  " + "-" * 63)

    total_stops = total_orders = total_events = total_changes = 0
    for r in results:
        logging.info(
            "  %-8s %10s %10s %10s %10s %8.1f",
            r.get("Region", "?"),
            f"{r.get('Stops_Selected', 0):,}",
            f"{r.get('Orders_Selected', 0):,}",
            f"{r.get('Events_Inserted', 0):,}",
            f"{r.get('Status_Changes_Logged', 0):,}",
            r.get("elapsed_secs", 0))
        total_stops   += r.get("Stops_Selected", 0)
        total_orders  += r.get("Orders_Selected", 0)
        total_events  += r.get("Events_Inserted", 0)
        total_changes += r.get("Status_Changes_Logged", 0)

    logging.info("  " + "-" * 63)
    logging.info(
        "  %-8s %10s %10s %10s %10s %8.1f",
        "TOTAL",
        f"{total_stops:,}", f"{total_orders:,}",
        f"{total_events:,}", f"{total_changes:,}",
        wall_elapsed)
    logging.info("=" * 65)

    if pending_before:
        still_pending_stops = sum(v["stops"]  for v in pending_before.values())
        still_pending_orders = sum(v["orders"] for v in pending_before.values())
        logging.info(
            "  RAW before: %s stops  %s orders pending",
            f"{still_pending_stops:,}", f"{still_pending_orders:,}")


# =============================================================================
#  MAIN
# =============================================================================

def main() -> None:
    import argparse
    ap = argparse.ArgumentParser(
        description="SmartRoutes Curation — Step 2 of 3")
    ap.add_argument("--region",       default=None,
                    help="Specific region to process e.g. ROI or NI (default: all)")
    ap.add_argument("--stop-batch",   type=int, default=0,
                    help="Max stops to process per region (default: all)")
    ap.add_argument("--order-batch",  type=int, default=0,
                    help="Max orders to process per region (default: all)")
    args = ap.parse_args()

    setup_logging()

    wall_start = time.monotonic()
    conn       = connect()

    try:
        # Show what's pending before we start
        pending = get_pending_counts(conn)
        if pending:
            logging.info("Pending in RAW:")
            for rgn, counts in pending.items():
                logging.info("  [%s] stops=%s  orders=%s",
                             rgn,
                             f"{counts['stops']:,}",
                             f"{counts['orders']:,}")
        else:
            logging.info("No unprocessed rows in RAW — nothing to do.")
            return

        # Execute the stored procedure
        results = run_curation(
            conn,
            region      = args.region,
            stop_batch  = args.stop_batch,
            order_batch = args.order_batch)

        wall_elapsed = time.monotonic() - wall_start
        print_summary(results, pending, wall_elapsed)

        # Audit log
        total_events = sum(r.get("Events_Inserted", 0) for r in results)
        log_event(conn, "INFO",
                  f"Curation complete — {total_events:,} events inserted "
                  f"in {wall_elapsed:.1f}s")

    except Exception as exc:
        wall_elapsed = time.monotonic() - wall_start
        logging.exception("Curation FAILED after %.1fs: %s", wall_elapsed, exc)
        log_event(conn, "ERROR",
                  f"Curation FAILED after {wall_elapsed:.1f}s",
                  str(exc))
        try:
            conn.close()
        except Exception:
            pass
        sys.exit(1)

    finally:
        try:
            conn.close()
        except Exception:
            pass


if __name__ == "__main__":
    main()
