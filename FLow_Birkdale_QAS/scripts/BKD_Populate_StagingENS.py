#!/usr/bin/env python
# ─────────────────────────────────────────────────────────────────────
#  Synovia Digital Ltd — Fusion Flow V2
#  BKD_Populate_StagingENS.py
#
#  Reads ENS references from BKD.StagingEnsHeaders, calls TSS API
#  GET /headers for each declaration, and updates the staging table
#  with live API data.
#
#  Config:  D:\Applications\FLow_V2\Birkdale\Birkdale\Configuration\config.ini
#  DB:      Fusion_Flow_Birkdale (Azure SQL)
#  API:     TSS Declaration API v2.9.4
#
#  © 2026 Synovia Digital Ltd. All rights reserved.
# ─────────────────────────────────────────────────────────────────────
__version__ = "1.1.0"
__product__ = "Synovia Flow"
__module__  = "BKD_Populate_StagingENS"

import configparser
import json
import os
import sys
import time
import pyodbc
import requests
from base64 import b64encode
from datetime import datetime, timezone

# ── Rich (graceful fallback) ───────────────────────────────────────
try:
    from rich.console import Console
    from rich.panel import Panel
    from rich.table import Table
    console = Console()
    HAS_RICH = True
except ImportError:
    HAS_RICH = False
    class _FB:
        def print(self, *a, **kw): print(*a)
        def log(self, *a, **kw): print(*a)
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

# ── TSS API ────────────────────────────────────────────────────────
# Loaded at runtime from BKD.AppConfiguration (category = 'TSS_API')
# BASE_URL / TEST_URL already include /api/x_fhmrc_tss_api/v1/tss_api
# so the resource suffix is just the endpoint name.
API_RESOURCE = "/headers"

# Rate limit between API calls (seconds)
RATE_LIMIT = 0.35

# ── Fields to request from GET /headers ────────────────────────────
#    Every readable field — capture full declaration state
READ_FIELDS = [
    "status",
    "error_message",
    "movement_type",
    "type_of_passive_transport",
    "identity_no_of_transport",
    "nationality_of_transport",
    "conveyance_ref",
    "arrival_date_time",
    "arrival_port",
    "place_of_loading",
    "place_of_unloading",
    "place_of_acceptance_same_as_loading",
    "place_of_acceptance",
    "place_of_delivery_same_as_unloading",
    "place_of_delivery",
    "seal_number",
    "route",
    "transport_charges",
    "carrier_eori",
    "carrier_name",
    "carrier_street_number",
    "carrier_city",
    "carrier_postcode",
    "carrier_country",
    "haulier_eori",
    "container_indicator",
]

FIELDS_CSV = ",".join(READ_FIELDS)

# ── Mapping: API response field → BKD.StagingEnsHeaders column ────
API_TO_STAGING = {
    "status":                     "status",
    "carrier_eori":               "carrier_eori",
    "arrival_port":               "port_of_arrival",
    "arrival_date_time":          "arrival_date_time",
    "movement_type":              "transport_mode",
    "identity_no_of_transport":   "vehicle_registration",
    "carrier_name":               "carrier_name",
    "transport_charges":          "transport_charges",
    "container_indicator":        "container_indicator",
}


# ═══════════════════════════════════════════════════════════════════
# HELPERS
# ═══════════════════════════════════════════════════════════════════

def get_connection():
    return pyodbc.connect(CONN_STR, timeout=30)


def load_api_config_from_db(conn):
    """
    Load TSS API config from BKD.AppConfiguration.
    Returns (base_url, username, password) or (None, None, None).

    Reads category='TSS_API' rows:
      ENVIRONMENT  → 'production' or 'test'
      BASE_URL     → production URL (includes /api/…/tss_api)
      TEST_URL     → test URL      (includes /api/…/tss_api)
      USERNAME     → API.TSS0012045
      PASSWORD     → password value
    """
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


def build_auth_header(username, password):
    """HTTP Basic auth header — re-built fresh per call."""
    token = b64encode(f"{username}:{password}".encode()).decode()
    return {
        "Authorization": f"Basic {token}",
        "Accept":        "application/json",
        "Content-Type":  "application/json",
    }


def read_ens_header(session, base_url, reference, headers):
    """
    GET /headers?reference=ENS...&fields=status,movement_type,...
    Returns the result dict or an error dict.
    """
    url = f"{base_url}{API_RESOURCE}"
    params = {
        "reference": reference,
        "fields":    FIELDS_CSV,
    }
    try:
        resp = session.get(url, headers=headers, params=params, timeout=30)
        if resp.status_code != 200:
            return {"_error": f"HTTP {resp.status_code}", "_body": resp.text[:300]}
        data = resp.json()
        result = data.get("result", data)
        return result
    except Exception as e:
        return {"_error": str(e)}


def _convert_tss_date(val):
    """Convert TSS DD/MM/YYYY HH:MM:SS to Python datetime, or return None."""
    if not val or not isinstance(val, str):
        return None
    try:
        return datetime.strptime(val.strip(), "%d/%m/%Y %H:%M:%S")
    except ValueError:
        return None


# Fields that need date conversion before DB write
_DATE_FIELDS = {"arrival_date_time"}


def build_update_params(result):
    """
    From an API result dict, build (set_clause_parts, param_values)
    for a parameterised UPDATE.
    Converts TSS date strings to Python datetime objects.
    """
    sets = []
    vals = []
    for api_field, staging_col in API_TO_STAGING.items():
        val = result.get(api_field)
        if val is not None and val != "":
            # Convert date fields from DD/MM/YYYY HH:MM:SS → datetime
            if api_field in _DATE_FIELDS:
                converted = _convert_tss_date(val)
                if converted is None:
                    continue  # skip unparseable dates
                sets.append(f"[{staging_col}] = ?")
                vals.append(converted)
            else:
                sets.append(f"[{staging_col}] = ?")
                vals.append(str(val))
    # Always stamp updated_at
    sets.append("[updated_at] = GETUTCDATE()")
    return sets, vals


# ═══════════════════════════════════════════════════════════════════
# MAIN
# ═══════════════════════════════════════════════════════════════════

def run():
    utc_now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

    if HAS_RICH:
        console.print(Panel(
            f"[bold white]{__product__}  ·  Populate StagingEnsHeaders from TSS API[/]\n"
            f"[dim]{__module__} v{__version__}  ·  {utc_now}[/]\n\n"
            f"  [cyan]DB[/]    {DB_SERVER} → {DB_NAME}\n"
            f"  [cyan]API[/]   GET /headers per ENS ref → UPDATE staging row\n"
            f"  [cyan]Cfg[/]   BKD.AppConfiguration (category=TSS_API)",
            border_style="cyan",
        ))
    else:
        print(f"=== {__module__} v{__version__} — {utc_now} ===")

    t0 = time.perf_counter()

    # ── Connect ────────────────────────────────────────────────────
    conn = get_connection()
    cursor = conn.cursor()
    console.print("[green]✓[/green] DB connected" if HAS_RICH else "✓ DB connected")

    # ── Resolve API credentials from BKD.AppConfiguration ────────────
    console.print(
        "  [dim]Loading TSS_API config from BKD.AppConfiguration …[/dim]"
        if HAS_RICH else "  Loading TSS_API config from BKD.AppConfiguration..."
    )
    api_base, api_user, api_pass = load_api_config_from_db(conn)

    if not api_base or not api_user or not api_pass:
        console.print(
            "[red]✗ Missing TSS_API rows in BKD.AppConfiguration — "
            "need BASE_URL/TEST_URL, USERNAME, PASSWORD, ENVIRONMENT[/red]"
            if HAS_RICH
            else "✗ Missing TSS_API config in BKD.AppConfiguration"
        )
        conn.close()
        return

    console.print(
        f"  [green]✓[/green] API user: [bold]{api_user}[/bold]\n"
        f"  [green]✓[/green] API base: [bold]{api_base}[/bold]"
        if HAS_RICH else f"  ✓ API user: {api_user}\n  ✓ API base: {api_base}"
    )

    # ── Load ENS references from staging ───────────────────────────
    cursor.execute("""
        SELECT id, tss_ens_reference
        FROM [BKD].[StagingEnsHeaders]
        ORDER BY id
    """)
    rows = cursor.fetchall()
    total = len(rows)

    if total == 0:
        console.print(
            "[yellow]⚠ No rows in BKD.StagingEnsHeaders — nothing to fetch[/yellow]"
            if HAS_RICH else "⚠ No rows"
        )
        conn.close()
        return

    console.print(
        f"\n  [dim]ENS references to fetch:[/dim] [bold]{total}[/bold]\n"
        if HAS_RICH else f"\n  ENS references: {total}\n"
    )

    # ── Call API for each reference ────────────────────────────────
    session = requests.Session()

    updated  = 0
    skipped  = 0
    errors   = 0
    results_log = []  # (id, ref, status, outcome)

    for idx, row in enumerate(rows, 1):
        staging_id  = row.id
        ens_ref     = row.tss_ens_reference

        if HAS_RICH:
            console.print(
                f"  [{idx}/{total}] [cyan]{ens_ref}[/cyan] … ",
                end=""
            )
        else:
            print(f"  [{idx}/{total}] {ens_ref} … ", end="", flush=True)

        # Fresh auth header each call
        auth_headers = build_auth_header(api_user, api_pass)

        result = read_ens_header(session, api_base, ens_ref, auth_headers)

        if result is None or "_error" in result:
            err_msg = result.get("_error", "Unknown") if result else "No response"
            console.print(
                f"[red]✗ {err_msg}[/red]" if HAS_RICH else f"✗ {err_msg}"
            )
            errors += 1
            results_log.append((staging_id, ens_ref, "—", f"ERROR: {err_msg}"))
            time.sleep(RATE_LIMIT)
            continue

        api_status = result.get("status", "—")

        # Build parameterised UPDATE
        set_parts, param_vals = build_update_params(result)

        if len(set_parts) <= 1:
            # Only updated_at — API returned no useful fields
            console.print(
                f"[yellow]⚠ no data returned ({api_status})[/yellow]"
                if HAS_RICH else f"⚠ no data ({api_status})"
            )
            skipped += 1
            results_log.append((staging_id, ens_ref, api_status, "SKIPPED: no data"))
            time.sleep(RATE_LIMIT)
            continue

        # Execute UPDATE
        sql = f"""
            UPDATE [BKD].[StagingEnsHeaders]
            SET {', '.join(set_parts)}
            WHERE id = ?
        """
        param_vals.append(staging_id)

        try:
            cursor.execute(sql, param_vals)
            conn.commit()
            updated += 1
            console.print(
                f"[green]✓[/green] {api_status}"
                if HAS_RICH else f"✓ {api_status}"
            )
            results_log.append((staging_id, ens_ref, api_status, "UPDATED"))
        except Exception as e:
            conn.rollback()
            errors += 1
            console.print(
                f"[red]✗ DB error: {e}[/red]" if HAS_RICH else f"✗ DB: {e}"
            )
            results_log.append((staging_id, ens_ref, api_status, f"DB ERROR: {e}"))

        time.sleep(RATE_LIMIT)

    elapsed = time.perf_counter() - t0

    # ── Verification: show updated rows ────────────────────────────
    cursor.execute("""
        SELECT TOP 5
            id, tss_ens_reference, status,
            carrier_eori, port_of_arrival, arrival_date_time,
            transport_mode, vehicle_registration, carrier_name,
            transport_charges, container_indicator, updated_at
        FROM [BKD].[StagingEnsHeaders]
        WHERE updated_at IS NOT NULL
        ORDER BY updated_at DESC
    """)
    sample = cursor.fetchall()
    col_names = [d[0] for d in cursor.description]

    if HAS_RICH and sample:
        vtbl = Table(title="Verified — Latest Updated Rows", show_lines=True)
        for cn in col_names:
            vtbl.add_column(cn, max_width=26, overflow="ellipsis",
                            style="dim" if cn in ("id",) else "white")
        for r in sample:
            vtbl.add_row(*[str(v) if v is not None else "[dim]NULL[/dim]" for v in r])
        console.print(vtbl)

    conn.close()

    # ── Run Log ────────────────────────────────────────────────────
    if HAS_RICH:
        rtbl = Table(title="Run Log", show_lines=False)
        rtbl.add_column("ID", style="dim", width=6)
        rtbl.add_column("ENS Reference", style="cyan")
        rtbl.add_column("API Status", style="white")
        rtbl.add_column("Outcome", style="green")
        for sid, ref, st, outcome in results_log:
            o_style = ("green" if "UPDATED" in outcome
                       else "red" if "ERROR" in outcome
                       else "yellow")
            rtbl.add_row(str(sid), ref, st, f"[{o_style}]{outcome}[/{o_style}]")
        console.print(rtbl)

    # ── Summary Panel ──────────────────────────────────────────────
    if HAS_RICH:
        console.print(Panel(
            f"[green]✓[/green]  [bold]Fetch complete[/bold]  ·  {elapsed:.1f}s\n\n"
            f"  [green]{updated}[/green] updated  ·  "
            f"[yellow]{skipped}[/yellow] skipped  ·  "
            f"[red]{errors}[/red] errors\n"
            f"  {total} ENS references processed\n"
            f"  API: {api_base}\n\n"
            f"[dim]Re-run at any time — idempotent, overwrites with latest API state[/dim]",
            border_style="green",
        ))
    else:
        print(f"\n✓ {updated} updated, {skipped} skipped, {errors} errors in {elapsed:.1f}s")


if __name__ == "__main__":
    run()
