#!/usr/bin/env python
# ─────────────────────────────────────────────────────────────────────
#  Synovia Digital Ltd — Fusion Flow V2
#  BKD_Populate_StagingConsignments.py
#
#  For each 2026+ consignment in init.Consignment_Header_TSS:
#    1. GET /consignments         → core fields (status, parties, etc.)
#    2. GET /simplified_frontier_declarations?consignment_number=DEC…
#                                 → SFD lookup (sfd_number)
#    3. GET /simplified_frontier_declarations?reference=<sfd>&fields=…
#                                 → SFD MRN / EIDR
#    4. GET /supplementary_declarations?sfd_number=<sfd>
#                                 → sup_dec_number
#    5. UPSERT into BKD.StagingConsignments
#
#  Config:  config.ini [database] + BKD.AppConfiguration (TSS_API)
#  DB:      Fusion_Flow_Birkdale (Azure SQL)
#  API:     TSS Declaration API v2.9.4
#
#  © 2026 Synovia Digital Ltd. All rights reserved.
# ─────────────────────────────────────────────────────────────────────
__version__ = "1.0.0"
__product__ = "Synovia Flow"
__module__  = "BKD_Populate_StagingConsignments"

import configparser
import json
import os
import sys
import time
import pyodbc
import requests
from base64 import b64encode
from datetime import datetime, timezone

# ── Rich ───────────────────────────────────────────────────────────
try:
    from rich.console import Console
    from rich.panel import Panel
    from rich.table import Table
    from rich import box
    console = Console()
    HAS_RICH = True
except ImportError:
    HAS_RICH = False
    class _FB:
        def print(self, *a, **kw): print(*a)
    console = _FB()

# ═══════════════════════════════════════════════════════════════════
# CONFIGURATION
# ═══════════════════════════════════════════════════════════════════
CONFIG_PATH = r"D:\Applications\FLow_V2\Birkdale\Birkdale\Configuration\config.ini"

config = configparser.ConfigParser()
if not os.path.exists(CONFIG_PATH):
    console.print(f"[red]✗ Config not found:[/red] {CONFIG_PATH}" if HAS_RICH
                  else f"✗ Config not found: {CONFIG_PATH}")
    sys.exit(1)
config.read(CONFIG_PATH)

# ── Database ───────────────────────────────────────────────────────
_db = config["database"]
DB_SERVER   = _db.get("server",   "futureworks-sdi-db.database.windows.net")
DB_NAME     = _db.get("database", "Fusion_Flow_Birkdale")
DB_USER     = _db.get("user",     "SynFW_DB")
DB_PASSWORD = _db.get("password", "")
DRIVER      = _db.get("driver",   "{ODBC Driver 17 for SQL Server}")

CONN_STR = (
    f"DRIVER={DRIVER};"
    f"SERVER={DB_SERVER};"
    f"DATABASE={DB_NAME};"
    f"UID={DB_USER};"
    f"PWD={DB_PASSWORD};"
    f"Encrypt=yes;TrustServerCertificate=no;"
)

# Rate limit between API calls (seconds)
RATE_LIMIT = 0.30

# ── Consignment read fields ────────────────────────────────────────
CONSIGNMENT_FIELDS = ",".join([
    "status", "error_message",
    "goods_domestic_status", "goods_description",
    "importer_eori", "consignor_eori", "consignee_eori",
    "total_packages", "gross_mass_kg",
    "buyer_same_as_importer", "seller_same_as_exporter",
    "movement_reference_number", "controlled_goods",
    "trader_reference", "transport_document_number",
])

# ── SFD read fields ───────────────────────────────────────────────
SFD_READ_FIELDS = "status,movement_reference_number,eori_for_eidr"


# ═══════════════════════════════════════════════════════════════════
# HELPERS
# ═══════════════════════════════════════════════════════════════════

def get_connection():
    return pyodbc.connect(CONN_STR, timeout=30)


def load_api_config_from_db(conn):
    """Load TSS API config from BKD.AppConfiguration (category=TSS_API)."""
    cursor = conn.cursor()
    cursor.execute("""
        SELECT config_key, config_value
        FROM [BKD].[AppConfiguration]
        WHERE category = 'TSS_API'
    """)
    cfg = {row.config_key: row.config_value for row in cursor.fetchall()}
    if not cfg:
        return None, None, None

    env      = (cfg.get("ENVIRONMENT") or "test").strip().lower()
    base_url = cfg.get("BASE_URL") if env == "production" else cfg.get("TEST_URL")
    username = cfg.get("USERNAME")
    password = cfg.get("PASSWORD")
    return base_url, username, password


def build_auth(username, password):
    token = b64encode(f"{username}:{password}".encode()).decode()
    return {
        "Authorization": f"Basic {token}",
        "Accept":        "application/json",
        "Content-Type":  "application/json",
    }


# ═══════════════════════════════════════════════════════════════════
# API CALLS
# ═══════════════════════════════════════════════════════════════════

def api_get(session, base_url, resource, params, auth_headers):
    """Generic GET wrapper. Returns result dict or None."""
    url = f"{base_url}/{resource}"
    try:
        resp = session.get(url, headers=auth_headers, params=params, timeout=30)
        if resp.status_code != 200:
            return None, f"HTTP {resp.status_code}"
        data = resp.json()
        return data.get("result", data), None
    except Exception as e:
        return None, str(e)


def fetch_consignment_detail(session, base_url, dec_ref, auth):
    """GET /consignments?reference=DEC…&fields=…"""
    return api_get(session, base_url, "consignments",
                   {"reference": dec_ref, "fields": CONSIGNMENT_FIELDS}, auth)


def sfd_lookup(session, base_url, dec_ref, auth):
    """GET /simplified_frontier_declarations?consignment_number=DEC… → sfd_number"""
    result, err = api_get(session, base_url, "simplified_frontier_declarations",
                          {"consignment_number": dec_ref}, auth)
    if result and isinstance(result, dict):
        return result.get("sfd_number"), err
    return None, err


def sfd_read(session, base_url, sfd_ref, auth):
    """GET /simplified_frontier_declarations?reference=<sfd>&fields=… → MRN/EIDR"""
    return api_get(session, base_url, "simplified_frontier_declarations",
                   {"reference": sfd_ref, "fields": SFD_READ_FIELDS}, auth)


def sdi_lookup(session, base_url, sfd_ref, auth):
    """GET /supplementary_declarations?sfd_number=<sfd> → sup_dec_number"""
    result, err = api_get(session, base_url, "supplementary_declarations",
                          {"sfd_number": sfd_ref}, auth)
    if result and isinstance(result, dict):
        return result.get("sup_dec_number"), err
    return None, err


# ═══════════════════════════════════════════════════════════════════
# DATABASE
# ═══════════════════════════════════════════════════════════════════

def load_consignment_refs(conn):
    """Load 2026+ DEC refs with their ENS reference."""
    cursor = conn.cursor()
    cursor.execute("""
        SELECT consignment_reference, ens_reference
        FROM [init].[Consignment_Header_TSS]
        WHERE TRY_CONVERT(DATETIME, arrival_date_time, 103) >= '2026-01-01'
          AND consignment_reference IS NOT NULL
        ORDER BY id
    """)
    return cursor.fetchall()


def load_ens_header_map(conn):
    """Build {tss_ens_reference → id} map from BKD.StagingEnsHeaders."""
    cursor = conn.cursor()
    cursor.execute("""
        SELECT id, tss_ens_reference
        FROM [BKD].[StagingEnsHeaders]
    """)
    return {row.tss_ens_reference: row.id for row in cursor.fetchall()}


def upsert_staging_consignment(cursor, dec_ref, ens_header_id, data):
    """
    UPSERT into BKD.StagingConsignments.
    data = dict of column→value pairs.
    Returns 'inserted' | 'updated'.
    """
    cursor.execute(
        "SELECT id FROM [BKD].[StagingConsignments] "
        "WHERE tss_consignment_reference = ?", dec_ref
    )
    existing = cursor.fetchone()

    # Core columns always set
    data["tss_consignment_reference"] = dec_ref
    if ens_header_id is not None:
        data["ens_header_id"] = ens_header_id

    if existing is None:
        data["created_at"] = datetime.now(timezone.utc)
        cols = list(data.keys())
        vals = list(data.values())
        col_sql = ", ".join(f"[{c}]" for c in cols)
        ph_sql  = ", ".join("?" * len(vals))
        cursor.execute(
            f"INSERT INTO [BKD].[StagingConsignments] ({col_sql}) VALUES ({ph_sql})",
            vals
        )
        return "inserted"
    else:
        data["updated_at"] = datetime.now(timezone.utc)
        set_sql = ", ".join(f"[{k}] = ?" for k in data)
        vals = list(data.values()) + [dec_ref]
        cursor.execute(
            f"UPDATE [BKD].[StagingConsignments] "
            f"SET {set_sql} "
            f"WHERE tss_consignment_reference = ?",
            vals
        )
        return "updated"


# ═══════════════════════════════════════════════════════════════════
# MAIN
# ═══════════════════════════════════════════════════════════════════

def run():
    utc_now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

    if HAS_RICH:
        console.print(Panel(
            f"[bold white]{__product__}  ·  Populate StagingConsignments from TSS API[/]\n"
            f"[dim]{__module__} v{__version__}  ·  {utc_now}[/]\n\n"
            f"  [cyan]DB[/]    {DB_SERVER} → {DB_NAME}\n"
            f"  [cyan]Cfg[/]   BKD.AppConfiguration (TSS_API)\n"
            f"  [cyan]Mode[/]  GET /consignments + SFD lookup + SFD read + SDI lookup\n"
            f"  [cyan]Src[/]   init.Consignment_Header_TSS (arrival >= 2026)\n"
            f"  [cyan]Dest[/]  BKD.StagingConsignments",
            border_style="cyan",
        ))

    t0 = time.perf_counter()

    # ── Connect ────────────────────────────────────────────────────
    conn = get_connection()
    cursor = conn.cursor()
    console.print("[green]✓[/green] DB connected" if HAS_RICH else "✓ DB connected")

    # ── API credentials ────────────────────────────────────────────
    api_base, api_user, api_pass = load_api_config_from_db(conn)
    if not api_base or not api_user or not api_pass:
        console.print("[red]✗ Missing TSS_API config in BKD.AppConfiguration[/red]"
                      if HAS_RICH else "✗ Missing API config")
        conn.close()
        return

    console.print(
        f"  [green]✓[/green] API: [bold]{api_user}[/bold] → {api_base}"
        if HAS_RICH else f"  ✓ API: {api_user} → {api_base}"
    )

    # ── Load source data ──────────────────────────────────────────
    refs = load_consignment_refs(conn)
    total = len(refs)
    if total == 0:
        console.print("[yellow]⚠ No 2026+ consignments found[/yellow]"
                      if HAS_RICH else "⚠ No rows")
        conn.close()
        return

    ens_map = load_ens_header_map(conn)

    console.print(
        f"\n  [bold]{total}[/bold] consignment refs to process  "
        f"(ENS header map: {len(ens_map)} entries)\n"
        if HAS_RICH else f"\n  {total} refs, {len(ens_map)} ENS headers\n"
    )

    # ── Process ────────────────────────────────────────────────────
    session = requests.Session()
    n_inserted = 0
    n_updated  = 0
    n_errors   = 0
    results_log = []

    for idx, row in enumerate(refs, 1):
        dec_ref = row.consignment_reference
        ens_ref = row.ens_reference

        tag = f"[{idx}/{total}]"
        if HAS_RICH:
            console.print(f"  {tag} [cyan]{dec_ref}[/cyan] ", end="")
        else:
            print(f"  {tag} {dec_ref} ", end="", flush=True)

        auth = build_auth(api_user, api_pass)
        row_data = {}

        # ── Step 1: GET /consignments ──────────────────────────────
        con_result, con_err = fetch_consignment_detail(
            session, api_base, dec_ref, auth
        )
        time.sleep(RATE_LIMIT)

        if con_err or not con_result or not isinstance(con_result, dict):
            console.print(
                f"[red]✗ consignment: {con_err}[/red]" if HAS_RICH
                else f"✗ {con_err}"
            )
            n_errors += 1
            results_log.append((dec_ref, "—", f"ERROR: {con_err}"))
            continue

        # Map API fields → staging columns
        row_data["status"]                 = con_result.get("status")
        row_data["goods_domestic_status"]  = con_result.get("goods_domestic_status")
        row_data["importer_eori"]          = con_result.get("importer_eori")
        row_data["consignor_eori"]         = con_result.get("consignor_eori")
        row_data["consignee_eori"]         = con_result.get("consignee_eori")
        row_data["total_packages"]         = con_result.get("total_packages")
        row_data["total_gross_weight_kg"]  = con_result.get("gross_mass_kg")
        row_data["goods_description"]      = con_result.get("goods_description")
        row_data["buyer_same_as_importer"] = con_result.get("buyer_same_as_importer")
        row_data["seller_same_as_exporter"]= con_result.get("seller_same_as_exporter")
        row_data["rejection_details"]      = con_result.get("error_message")

        api_status = con_result.get("status", "—")

        # ── Step 2: SFD Lookup ─────────────────────────────────────
        sfd_ref, _ = sfd_lookup(session, api_base, dec_ref, auth)
        time.sleep(RATE_LIMIT)

        row_data["tss_sfd_reference"] = sfd_ref

        # ── Step 3: SFD Read (MRN / EIDR) ─────────────────────────
        if sfd_ref:
            sfd_result, _ = sfd_read(session, api_base, sfd_ref, auth)
            time.sleep(RATE_LIMIT)

            if sfd_result and isinstance(sfd_result, dict):
                mrn = sfd_result.get("movement_reference_number")
                eidr = sfd_result.get("eori_for_eidr")
                row_data["tss_sfd_mrn"] = mrn or eidr or None

        # ── Step 4: SDI Lookup ─────────────────────────────────────
        if sfd_ref:
            sup_ref, _ = sdi_lookup(session, api_base, sfd_ref, auth)
            time.sleep(RATE_LIMIT)
            row_data["tss_sup_dec_reference"] = sup_ref

        # ── Strip None/empty values ────────────────────────────────
        row_data = {k: v for k, v in row_data.items() if v is not None and v != ""}

        # ── Resolve ens_header_id ──────────────────────────────────
        ens_header_id = ens_map.get(ens_ref)

        # ── Upsert ────────────────────────────────────────────────
        try:
            outcome = upsert_staging_consignment(
                cursor, dec_ref, ens_header_id, row_data
            )
            conn.commit()

            if outcome == "inserted":
                n_inserted += 1
            else:
                n_updated += 1

            sfd_tag = f"SFD:{sfd_ref or '—'}"
            console.print(
                f"[green]✓[/green] {api_status}  {sfd_tag}"
                if HAS_RICH else f"✓ {api_status} {sfd_tag}"
            )
            results_log.append((dec_ref, api_status, outcome.upper()))

        except Exception as e:
            conn.rollback()
            n_errors += 1
            console.print(
                f"[red]✗ DB: {e}[/red]" if HAS_RICH else f"✗ DB: {e}"
            )
            results_log.append((dec_ref, api_status, f"DB ERROR: {e}"))

    elapsed = time.perf_counter() - t0

    # ── Verification ───────────────────────────────────────────────
    cursor.execute("""
        SELECT TOP 5
            id, tss_consignment_reference, status,
            tss_sfd_reference, tss_sfd_mrn, tss_sup_dec_reference,
            importer_eori, goods_domestic_status, total_packages,
            updated_at
        FROM [BKD].[StagingConsignments]
        ORDER BY COALESCE(updated_at, created_at) DESC
    """)
    sample = cursor.fetchall()
    col_names = [d[0] for d in cursor.description]

    if HAS_RICH and sample:
        vtbl = Table(title="Verified — Latest Rows", show_lines=True, box=box.SIMPLE)
        for cn in col_names:
            vtbl.add_column(cn, max_width=24, overflow="ellipsis",
                            style="dim" if cn == "id" else "white")
        for r in sample:
            vtbl.add_row(*[str(v) if v is not None else "[dim]NULL[/dim]" for v in r])
        console.print(vtbl)

    conn.close()

    # ── Run Log ────────────────────────────────────────────────────
    if HAS_RICH:
        rtbl = Table(title="Run Log", show_lines=False, box=box.SIMPLE)
        rtbl.add_column("DEC Reference", style="cyan")
        rtbl.add_column("API Status", style="white")
        rtbl.add_column("Outcome")
        for ref, st, outcome in results_log:
            o_style = ("green" if outcome in ("INSERTED", "UPDATED")
                       else "red" if "ERROR" in outcome else "yellow")
            rtbl.add_row(ref, st, f"[{o_style}]{outcome}[/{o_style}]")
        console.print(rtbl)

    # ── Summary ────────────────────────────────────────────────────
    api_calls = n_inserted + n_updated  # each success = up to 4 API calls
    if HAS_RICH:
        console.print(Panel(
            f"[green]✓[/green]  [bold]Complete[/bold]  ·  {elapsed:.1f}s\n\n"
            f"  [green]{n_inserted}[/green] inserted  ·  "
            f"[cyan]{n_updated}[/cyan] updated  ·  "
            f"[red]{n_errors}[/red] errors\n"
            f"  {total} consignments processed\n"
            f"  Up to 4 API calls per consignment "
            f"(consignment + SFD lookup + SFD read + SDI lookup)\n\n"
            f"[dim]Re-run at any time — idempotent upsert on "
            f"tss_consignment_reference[/dim]",
            border_style="green",
        ))
    else:
        print(f"\n✓ {n_inserted} inserted, {n_updated} updated, "
              f"{n_errors} errors in {elapsed:.1f}s")


if __name__ == "__main__":
    run()
