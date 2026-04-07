#!/usr/bin/env python
# ─────────────────────────────────────────────────────────────────────
#  Synovia Digital Ltd — Fusion Flow V2
#  BKD_Populate_StagingSupDec.py
#
#  Populates BKD.StagingSupDecHeaders and BKD.StagingSupDecGoods
#  by calling TSS API for each SUP reference found in
#  BKD.StagingConsignments.
#
#  Per SUP reference:
#    1. GET /supplementary_declarations?reference=SUP…&fields=…
#       → StagingSupDecHeaders (status, deadline, etc.)
#    2. GET /goods?sup_dec_number=SUP…
#       → Goods lookup (SDI-context goods_ids)
#    3. GET /goods?reference=<hex_id>&fields=…  (per goods item)
#       → StagingSupDecGoods (valuation fields)
#
#  Config:  config.ini [database] + BKD.AppConfiguration (TSS_API)
#  DB:      Fusion_Flow_Birkdale (Azure SQL)
#  API:     TSS Declaration API v2.9.4
#
#  © 2026 Synovia Digital Ltd. All rights reserved.
# ─────────────────────────────────────────────────────────────────────
__version__ = "1.0.0"
__product__ = "Synovia Flow"
__module__  = "BKD_Populate_StagingSupDec"

import configparser
import json
import os
import sys
import time
import pyodbc
import requests
from base64 import b64encode
from datetime import datetime, timezone

try:
    from rich.console import Console
    from rich.panel import Panel
    from rich.table import Table
    from rich import box
    console = Console()
    R = True
except ImportError:
    R = False
    class _FB:
        def print(self, *a, **kw): print(*a)
    console = _FB()

# ═══════════════════════════════════════════════════════════════════
# CONFIG
# ═══════════════════════════════════════════════════════════════════
CONFIG_PATH = r"D:\Applications\FLow_V2\Birkdale\Birkdale\Configuration\config.ini"

config = configparser.ConfigParser()
if not os.path.exists(CONFIG_PATH):
    console.print(f"[red]✗ Config not found:[/red] {CONFIG_PATH}" if R
                  else f"✗ Config not found: {CONFIG_PATH}")
    sys.exit(1)
config.read(CONFIG_PATH)

_db = config["database"]
CONN_STR = (
    f"DRIVER={_db.get('driver', '{ODBC Driver 17 for SQL Server}')};"
    f"SERVER={_db.get('server', 'futureworks-sdi-db.database.windows.net')};"
    f"DATABASE={_db.get('database', 'Fusion_Flow_Birkdale')};"
    f"UID={_db.get('user', 'SynFW_DB')};"
    f"PWD={_db.get('password', '')};"
    f"Encrypt=yes;TrustServerCertificate=no;"
)

RATE_LIMIT = 0.30

# ── SDI header read fields ─────────────────────────────────────────
SDI_READ_FIELDS = ",".join([
    "status", "error_message", "error_code",
    "submission_due_date",
    "arrival_date_time", "port_of_arrival",
    "movement_reference_number",
    "trader_reference", "transport_document_number",
    "importer_eori", "total_packages",
    "clear_date_time",
    "duty_totals", "duty_lines",
])

# ── Goods item read fields (SDI context) ───────────────────────────
GOODS_READ_FIELDS = ",".join([
    "goods_description", "commodity_code",
    "procedure_code", "additional_procedure_code",
    "type_of_packages", "number_of_packages",
    "gross_mass_kg", "net_mass_kg",
    "country_of_origin", "item_invoice_amount",
    "ni_additional_information_codes",
    "customs_value", "valuation_method",
    "statistical_value", "nature_of_transaction",
    "preference",
    "item_add_ded",
    "additional_procedures",
])


# ═══════════════════════════════════════════════════════════════════
# HELPERS
# ═══════════════════════════════════════════════════════════════════

def get_conn():
    return pyodbc.connect(CONN_STR, timeout=30)


def load_api_config(conn):
    cur = conn.cursor()
    cur.execute("""
        SELECT config_key, config_value
        FROM [BKD].[AppConfiguration]
        WHERE category = 'TSS_API'
    """)
    cfg = {r.config_key: r.config_value for r in cur.fetchall()}
    if not cfg:
        return None, None, None
    env = (cfg.get("ENVIRONMENT") or "test").strip().lower()
    base = cfg.get("BASE_URL") if env == "production" else cfg.get("TEST_URL")
    return base, cfg.get("USERNAME"), cfg.get("PASSWORD")


def auth(user, pw):
    tok = b64encode(f"{user}:{pw}".encode()).decode()
    return {
        "Authorization": f"Basic {tok}",
        "Accept": "application/json",
        "Content-Type": "application/json",
    }


def api_get(session, base, resource, params, headers):
    url = f"{base}/{resource}"
    try:
        r = session.get(url, headers=headers, params=params, timeout=30)
        if r.status_code != 200:
            return None, f"HTTP {r.status_code}"
        d = r.json()
        return d.get("result", d), None
    except Exception as e:
        return None, str(e)


# ═══════════════════════════════════════════════════════════════════
# API CALLS
# ═══════════════════════════════════════════════════════════════════

def read_sdi(session, base, sup_ref, hdr):
    """GET /supplementary_declarations?reference=SUP…&fields=…"""
    return api_get(session, base, "supplementary_declarations",
                   {"reference": sup_ref, "fields": SDI_READ_FIELDS}, hdr)


def goods_lookup(session, base, sup_ref, hdr):
    """GET /goods?sup_dec_number=SUP… → list of SDI goods items."""
    return api_get(session, base, "goods",
                   {"sup_dec_number": sup_ref}, hdr)


def goods_read(session, base, goods_id, hdr):
    """GET /goods?reference=<hex>&fields=… → full goods detail."""
    return api_get(session, base, "goods",
                   {"reference": goods_id, "fields": GOODS_READ_FIELDS}, hdr)


# ═══════════════════════════════════════════════════════════════════
# DATABASE OPS
# ═══════════════════════════════════════════════════════════════════

def load_sup_refs(conn):
    """
    Load SUP references from StagingConsignments that have a
    tss_sup_dec_reference, joined to get the consignment_id FK.
    """
    cur = conn.cursor()
    cur.execute("""
        SELECT id AS consignment_id, tss_sup_dec_reference
        FROM [BKD].[StagingConsignments]
        WHERE tss_sup_dec_reference IS NOT NULL
          AND tss_sup_dec_reference <> ''
        ORDER BY id
    """)
    return cur.fetchall()


def upsert_sup_dec_header(cursor, consignment_id, sup_ref, data):
    """Upsert into BKD.StagingSupDecHeaders on tss_sup_dec_reference."""
    cursor.execute(
        "SELECT id FROM [BKD].[StagingSupDecHeaders] "
        "WHERE tss_sup_dec_reference = ?", sup_ref
    )
    existing = cursor.fetchone()

    data["tss_sup_dec_reference"] = sup_ref
    data["consignment_id"] = consignment_id

    if existing is None:
        data["created_at"] = datetime.now(timezone.utc)
        cols = list(data.keys())
        vals = list(data.values())
        cursor.execute(
            f"INSERT INTO [BKD].[StagingSupDecHeaders] "
            f"({', '.join(f'[{c}]' for c in cols)}) "
            f"VALUES ({', '.join('?' * len(vals))})",
            vals
        )
        return existing, "inserted"
    else:
        header_id = existing.id
        data["updated_at"] = datetime.now(timezone.utc)
        set_sql = ", ".join(f"[{k}] = ?" for k in data)
        vals = list(data.values()) + [sup_ref]
        cursor.execute(
            f"UPDATE [BKD].[StagingSupDecHeaders] "
            f"SET {set_sql} WHERE tss_sup_dec_reference = ?",
            vals
        )
        return header_id, "updated"


def get_sup_dec_header_id(cursor, sup_ref):
    """Get the StagingSupDecHeaders.id for FK linking."""
    cursor.execute(
        "SELECT id FROM [BKD].[StagingSupDecHeaders] "
        "WHERE tss_sup_dec_reference = ?", sup_ref
    )
    row = cursor.fetchone()
    return row.id if row else None


def upsert_sup_dec_goods(cursor, sup_dec_header_id, goods_id, data):
    """Upsert into BKD.StagingSupDecGoods on tss_goods_id_sdi."""
    cursor.execute(
        "SELECT id FROM [BKD].[StagingSupDecGoods] "
        "WHERE tss_goods_id_sdi = ?", goods_id
    )
    existing = cursor.fetchone()

    data["tss_goods_id_sdi"] = goods_id
    data["sup_dec_header_id"] = sup_dec_header_id

    if existing is None:
        cols = list(data.keys())
        vals = list(data.values())
        cursor.execute(
            f"INSERT INTO [BKD].[StagingSupDecGoods] "
            f"({', '.join(f'[{c}]' for c in cols)}) "
            f"VALUES ({', '.join('?' * len(vals))})",
            vals
        )
        return "inserted"
    else:
        data["updated_at"] = datetime.now(timezone.utc)
        set_sql = ", ".join(f"[{k}] = ?" for k in data)
        vals = list(data.values()) + [goods_id]
        cursor.execute(
            f"UPDATE [BKD].[StagingSupDecGoods] "
            f"SET {set_sql} WHERE tss_goods_id_sdi = ?",
            vals
        )
        return "updated"


# ═══════════════════════════════════════════════════════════════════
# MAIN
# ═══════════════════════════════════════════════════════════════════

def run():
    utc = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

    if R:
        console.print(Panel(
            f"[bold white]{__product__}  ·  Populate SupDec Headers + Goods[/]\n"
            f"[dim]{__module__} v{__version__}  ·  {utc}[/]\n\n"
            f"  [cyan]Src[/]   BKD.StagingConsignments (where tss_sup_dec_reference IS NOT NULL)\n"
            f"  [cyan]Dest[/]  BKD.StagingSupDecHeaders + BKD.StagingSupDecGoods\n"
            f"  [cyan]API[/]   GET /supplementary_declarations + GET /goods (lookup + read)",
            border_style="cyan",
        ))

    t0 = time.perf_counter()
    conn = get_conn()
    cursor = conn.cursor()
    console.print("[green]✓[/green] DB connected" if R else "✓ DB connected")

    # ── API config ─────────────────────────────────────────────────
    api_base, api_user, api_pass = load_api_config(conn)
    if not api_base or not api_user or not api_pass:
        console.print("[red]✗ Missing TSS_API config[/red]" if R
                      else "✗ Missing API config")
        conn.close()
        return

    console.print(
        f"  [green]✓[/green] API: [bold]{api_user}[/bold] → {api_base}"
        if R else f"  ✓ {api_user} → {api_base}"
    )

    # ── Load SUP refs ──────────────────────────────────────────────
    refs = load_sup_refs(conn)
    total = len(refs)
    if total == 0:
        console.print("[yellow]⚠ No SUP references in StagingConsignments[/yellow]"
                      if R else "⚠ No SUP refs")
        conn.close()
        return

    console.print(
        f"\n  [bold]{total}[/bold] SUP references to process\n"
        if R else f"\n  {total} SUP refs\n"
    )

    session = requests.Session()
    hdr_inserted = 0
    hdr_updated  = 0
    goods_inserted = 0
    goods_updated  = 0
    n_errors = 0

    for idx, row in enumerate(refs, 1):
        consignment_id = row.consignment_id
        sup_ref = row.tss_sup_dec_reference
        tag = f"[{idx}/{total}]"

        if R:
            console.print(f"\n  {tag} [cyan]{sup_ref}[/cyan]")
        else:
            print(f"\n  {tag} {sup_ref}")

        hdrs = auth(api_user, api_pass)

        # ── Step 1: Read SDI header ────────────────────────────────
        sdi_result, sdi_err = read_sdi(session, api_base, sup_ref, hdrs)
        time.sleep(RATE_LIMIT)

        if sdi_err or not sdi_result or not isinstance(sdi_result, dict):
            console.print(
                f"    [red]✗ SDI read: {sdi_err}[/red]" if R
                else f"    ✗ SDI: {sdi_err}"
            )
            n_errors += 1
            continue

        sdi_status = sdi_result.get("status", "—")

        header_data = {
            "status":       sdi_result.get("status"),
            "deadline_date": sdi_result.get("submission_due_date"),
        }
        header_data = {k: v for k, v in header_data.items()
                       if v is not None and v != ""}

        try:
            _, outcome = upsert_sup_dec_header(
                cursor, consignment_id, sup_ref, header_data
            )
            conn.commit()
            if outcome == "inserted":
                hdr_inserted += 1
            else:
                hdr_updated += 1
            console.print(
                f"    [green]✓[/green] Header {outcome}  status={sdi_status}"
                if R else f"    ✓ Header {outcome} {sdi_status}"
            )
        except Exception as e:
            conn.rollback()
            n_errors += 1
            console.print(
                f"    [red]✗ Header DB: {e}[/red]" if R else f"    ✗ DB: {e}"
            )
            continue

        # Get the header FK id
        sup_dec_header_id = get_sup_dec_header_id(cursor, sup_ref)

        # ── Step 2: Goods lookup ───────────────────────────────────
        goods_result, goods_err = goods_lookup(
            session, api_base, sup_ref, hdrs
        )
        time.sleep(RATE_LIMIT)

        if goods_err or not goods_result:
            console.print(
                f"    [yellow]⚠ Goods lookup: {goods_err or 'empty'}[/yellow]"
                if R else f"    ⚠ Goods: {goods_err or 'empty'}"
            )
            continue

        # goods_result can be a list of items or a dict with items
        items = []
        if isinstance(goods_result, list):
            items = goods_result
        elif isinstance(goods_result, dict):
            # Could be a single item or contain a list
            if "goods_id" in goods_result:
                items = [goods_result]
            else:
                # Try to find a list in the result
                for v in goods_result.values():
                    if isinstance(v, list):
                        items = v
                        break

        console.print(
            f"    [dim]{len(items)} goods items found[/dim]"
            if R else f"    {len(items)} goods items"
        )

        # ── Step 3: Read each goods item ───────────────────────────
        for gi in items:
            gid = gi.get("goods_id") if isinstance(gi, dict) else None
            if not gid:
                continue

            g_result, g_err = goods_read(session, api_base, gid, hdrs)
            time.sleep(RATE_LIMIT)

            if g_err or not g_result or not isinstance(g_result, dict):
                console.print(
                    f"      [yellow]⚠ {gid[:12]}… read: {g_err}[/yellow]"
                    if R else f"      ⚠ {gid[:12]}… {g_err}"
                )
                continue

            # Map to staging columns
            gd = {
                "ni_additional_information_codes":
                    g_result.get("ni_additional_information_codes"),
                "customs_value":
                    g_result.get("customs_value"),
                "valuation_method":
                    g_result.get("valuation_method"),
                "statistical_value":
                    g_result.get("statistical_value"),
                "nature_of_transaction":
                    g_result.get("nature_of_transaction"),
                "preference":
                    g_result.get("preference"),
                "additional_procedure_codes":
                    g_result.get("additional_procedure_code"),
            }

            # item_add_ded can be a nested array — store total value
            iad = g_result.get("item_add_ded")
            if isinstance(iad, list) and iad:
                # Sum all item_add_ded_value entries
                total_iad = 0
                for entry in iad:
                    if isinstance(entry, dict):
                        val = entry.get("item_add_ded_value")
                        try:
                            total_iad += float(val) if val else 0
                        except (ValueError, TypeError):
                            pass
                gd["item_add_ded_value"] = str(total_iad) if total_iad else None
            elif isinstance(iad, str):
                gd["item_add_ded_value"] = iad

            # Strip nulls/empties
            gd = {k: v for k, v in gd.items()
                  if v is not None and v != ""}

            try:
                g_outcome = upsert_sup_dec_goods(
                    cursor, sup_dec_header_id, gid, gd
                )
                conn.commit()
                if g_outcome == "inserted":
                    goods_inserted += 1
                else:
                    goods_updated += 1
                console.print(
                    f"      [green]✓[/green] {gid[:16]}… {g_outcome}"
                    if R else f"      ✓ {gid[:16]}… {g_outcome}"
                )
            except Exception as e:
                conn.rollback()
                n_errors += 1
                console.print(
                    f"      [red]✗ Goods DB: {e}[/red]"
                    if R else f"      ✗ DB: {e}"
                )

    elapsed = time.perf_counter() - t0
    conn.close()

    # ── Summary ────────────────────────────────────────────────────
    if R:
        console.print(Panel(
            f"[green]✓[/green]  [bold]Complete[/bold]  ·  {elapsed:.1f}s\n\n"
            f"  [bold]StagingSupDecHeaders[/bold]\n"
            f"    [green]{hdr_inserted}[/green] inserted  ·  "
            f"[cyan]{hdr_updated}[/cyan] updated\n\n"
            f"  [bold]StagingSupDecGoods[/bold]\n"
            f"    [green]{goods_inserted}[/green] inserted  ·  "
            f"[cyan]{goods_updated}[/cyan] updated\n\n"
            f"  [red]{n_errors}[/red] errors  ·  "
            f"{total} SUP references processed\n\n"
            f"[dim]Idempotent — upserts on tss_sup_dec_reference / "
            f"tss_goods_id_sdi[/dim]",
            border_style="green",
        ))
    else:
        print(f"\n✓ Headers: {hdr_inserted}i/{hdr_updated}u  "
              f"Goods: {goods_inserted}i/{goods_updated}u  "
              f"Errors: {n_errors}  ({elapsed:.1f}s)")


if __name__ == "__main__":
    run()
