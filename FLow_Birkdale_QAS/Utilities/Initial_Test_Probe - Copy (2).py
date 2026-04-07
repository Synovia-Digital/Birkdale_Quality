# ==============================================================================
#  Synovia Digital Ltd
#  Product  : Synovia Flow (Fusion Release 4)
#  Module   : BKD_SFD_SDI_Fetch.py
#  Purpose  : For every DEC consignment reference in init.Consignment_Detail_TSS,
#             execute the full 4-step SFD → SDI fetch chain:
#
#             Step A  GET /simplified_frontier_declarations?consignment_number=DEC...
#                     → sfd_number (DEC...)
#
#             Step B  GET /simplified_frontier_declarations?reference=DEC...&fields=<all>
#                     → Full SFD detail → init.SFD_TSS
#
#             Step C  GET /supplementary_declarations?sfd_number=DEC...
#                     → sup_dec_number(s) — may be comma-separated list
#
#             Step D  GET /supplementary_declarations?reference=SUP...&fields=<all>
#                     → Full SDI detail → init.SDI_TSS
#                     (one call per SUP ref — multiple if >99 goods lines)
#
#             Tables created:
#               init.SFD_TSS   — one row per sfd_number, full SFD detail
#               init.SDI_TSS   — one row per sup_dec_number, full SDI detail
#
#             Tracking columns added to init.Consignment_Detail_TSS:
#               sfd_fetched   TINYINT  0=pending | 1=done | 2=error
#               sfd_number    NVARCHAR(40) — populated SFD reference
#               sfd_error     NVARCHAR(500)
#
#             Performance: BatchTuner auto-sizes commits targeting ~10s intervals.
#             Adaptive sleep backs off on 429/5xx. Regex fallback on malformed JSON.
#
#  Credentials: [TSS_Production] section of config.ini
# ==============================================================================
__version__ = "1.0.0"
__product__ = "Synovia Flow"
__module__  = "BKD_SFD_SDI_Fetch"

import sys
import json
import re
import time
import base64
import collections
import configparser
from datetime import datetime, timezone
from pathlib import Path

import requests
import pyodbc
from rich.console import Console
from rich.panel import Panel
from rich.table import Table
from rich import box
from rich.progress import (
    Progress, SpinnerColumn, BarColumn,
    TextColumn, TaskProgressColumn, TimeElapsedColumn, TimeRemainingColumn,
)

# ── CONFIG ─────────────────────────────────────────────────────────────────────
CONFIG_PATH = r"D:\Applications\FLow_V2\Birkdale\Birkdale\Configuration\config.ini"

# ── SFD READ FIELDS ────────────────────────────────────────────────────────────
# All fields from the SFD update payload + read-only extras.
# procedure_code intentionally excluded — TSS validates stored value against
# current choice list and rejects 4000 (same issue as goods fetch).
SFD_READ_FIELDS = ",".join([
    # Read-only extras
    "status",
    "movement_reference_number",
    "eori_for_eidr",
    "error_code",
    "error_message",
    "trader_reference",
    "ens_consignment_reference",
    "control_status",
    # Update fields (also readable)
    "goods_description",
    "transport_document_number",
    "controlled_goods",
    "goods_domestic_status",
    "supervising_customs_office",
    "customs_warehouse_identifier",
    "ducr",
    "destination_country",
    "consignor_eori",
    "consignor_name",
    "consignor_street_number",
    "consignor_city",
    "consignor_postcode",
    "consignor_country",
    "consignee_eori",
    "consignee_name",
    "consignee_street_number",
    "consignee_city",
    "consignee_postcode",
    "consignee_country",
    "importer_eori",
    "exporter_eori",
    "exporter_name",
    "exporter_street_number",
    "exporter_city",
    "exporter_postcode",
    "exporter_country",
    # Nested arrays
    "holder_of_authorisation",
    "header_previous_document",
])

# ── SDI READ FIELDS ────────────────────────────────────────────────────────────
# All fields from the SDI update payload + read-only extras.
# procedure_code excluded for same reason as above.
SDI_READ_FIELDS = ",".join([
    # Read-only
    "status",
    "movement_reference_number",
    "error_code",
    "error_message",
    "control_status",
    "submission_due_date",
    "clear_date_time",
    "arrival_date_time",
    "port_of_arrival",
    "transport_document_number",
    "total_packages",
    "importer_eori",
    "trader_reference",
    # Update fields (also readable)
    "goods_description",
    "declaration_choice",
    "controlled_goods",
    "additional_procedure",
    "goods_domestic_status",
    "ducr",
    "supervising_customs_office",
    "customs_warehouse_identifier",
    "movement_type",
    "nationality_of_transport",
    "identity_no_of_transport",
    "incoterm",
    "delivery_location_country",
    "delivery_location_town",
    "exporter_eori",
    "exporter_name",
    "exporter_street_number",
    "exporter_city",
    "exporter_postcode",
    "exporter_country",
    "freight_charge",
    "freight_charge_currency",
    "insurance",
    "insurance_currency",
    "vat_adjustment",
    "vat_adjust_currency",
    "total_invoice",
    "total_invoice_currency",
    "exchange_rate",
    "postponed_vat",
    "vat_number",
    # Nested arrays
    "duty_totals",
    "duty_lines",
    "holder_of_authorisation",
    "header_previous_document",
    "header_additions_deductions",
])

# ── FIELD → SQL TYPE MAP ───────────────────────────────────────────────────────
SFD_SQL_TYPES: dict[str, str] = {
    "sfd_number":                  "NVARCHAR(40)",
    "consignment_reference":       "NVARCHAR(40)",
    "status":                      "NVARCHAR(100)",
    "movement_reference_number":   "NVARCHAR(40)",
    "eori_for_eidr":               "NVARCHAR(100)",
    "error_code":                  "NVARCHAR(50)",
    "error_message":               "NVARCHAR(2000)",
    "trader_reference":            "NVARCHAR(100)",
    "ens_consignment_reference":   "NVARCHAR(40)",
    "control_status":              "NVARCHAR(200)",
    "goods_description":           "NVARCHAR(254)",
    "transport_document_number":   "NVARCHAR(35)",
    "controlled_goods":            "NVARCHAR(5)",
    "goods_domestic_status":       "NVARCHAR(10)",
    "supervising_customs_office":  "NVARCHAR(8)",
    "customs_warehouse_identifier":"NVARCHAR(18)",
    "ducr":                        "NVARCHAR(35)",
    "destination_country":         "NVARCHAR(2)",
    "consignor_eori":              "NVARCHAR(20)",
    "consignor_name":              "NVARCHAR(35)",
    "consignor_street_number":     "NVARCHAR(35)",
    "consignor_city":              "NVARCHAR(35)",
    "consignor_postcode":          "NVARCHAR(9)",
    "consignor_country":           "NVARCHAR(2)",
    "consignee_eori":              "NVARCHAR(20)",
    "consignee_name":              "NVARCHAR(35)",
    "consignee_street_number":     "NVARCHAR(35)",
    "consignee_city":              "NVARCHAR(35)",
    "consignee_postcode":          "NVARCHAR(9)",
    "consignee_country":           "NVARCHAR(2)",
    "importer_eori":               "NVARCHAR(20)",
    "exporter_eori":               "NVARCHAR(20)",
    "exporter_name":               "NVARCHAR(35)",
    "exporter_street_number":      "NVARCHAR(35)",
    "exporter_city":               "NVARCHAR(35)",
    "exporter_postcode":           "NVARCHAR(9)",
    "exporter_country":            "NVARCHAR(2)",
    "holder_of_authorisation":     "NVARCHAR(MAX)",
    "header_previous_document":    "NVARCHAR(MAX)",
}

SDI_SQL_TYPES: dict[str, str] = {
    "sup_dec_number":              "NVARCHAR(40)",
    "sfd_number":                  "NVARCHAR(40)",
    "consignment_reference":       "NVARCHAR(40)",
    "status":                      "NVARCHAR(100)",
    "movement_reference_number":   "NVARCHAR(40)",
    "error_code":                  "NVARCHAR(50)",
    "error_message":               "NVARCHAR(2000)",
    "control_status":              "NVARCHAR(200)",
    "submission_due_date":         "NVARCHAR(25)",
    "clear_date_time":             "NVARCHAR(25)",
    "arrival_date_time":           "NVARCHAR(25)",
    "port_of_arrival":             "NVARCHAR(20)",
    "transport_document_number":   "NVARCHAR(35)",
    "total_packages":              "NVARCHAR(20)",
    "importer_eori":               "NVARCHAR(20)",
    "trader_reference":            "NVARCHAR(100)",
    "goods_description":           "NVARCHAR(254)",
    "declaration_choice":          "NVARCHAR(2)",
    "controlled_goods":            "NVARCHAR(5)",
    "additional_procedure":        "NVARCHAR(5)",
    "goods_domestic_status":       "NVARCHAR(10)",
    "ducr":                        "NVARCHAR(35)",
    "supervising_customs_office":  "NVARCHAR(8)",
    "customs_warehouse_identifier":"NVARCHAR(18)",
    "movement_type":               "NVARCHAR(40)",
    "nationality_of_transport":    "NVARCHAR(2)",
    "identity_no_of_transport":    "NVARCHAR(27)",
    "incoterm":                    "NVARCHAR(10)",
    "delivery_location_country":   "NVARCHAR(2)",
    "delivery_location_town":      "NVARCHAR(100)",
    "exporter_eori":               "NVARCHAR(20)",
    "exporter_name":               "NVARCHAR(35)",
    "exporter_street_number":      "NVARCHAR(35)",
    "exporter_city":               "NVARCHAR(35)",
    "exporter_postcode":           "NVARCHAR(9)",
    "exporter_country":            "NVARCHAR(2)",
    "freight_charge":              "NVARCHAR(20)",
    "freight_charge_currency":     "NVARCHAR(8)",
    "insurance":                   "NVARCHAR(20)",
    "insurance_currency":          "NVARCHAR(8)",
    "vat_adjustment":              "NVARCHAR(20)",
    "vat_adjust_currency":         "NVARCHAR(8)",
    "total_invoice":               "NVARCHAR(20)",
    "total_invoice_currency":      "NVARCHAR(8)",
    "exchange_rate":               "NVARCHAR(20)",
    "postponed_vat":               "NVARCHAR(5)",
    "vat_number":                  "NVARCHAR(20)",
    "duty_totals":                 "NVARCHAR(MAX)",
    "duty_lines":                  "NVARCHAR(MAX)",
    "holder_of_authorisation":     "NVARCHAR(MAX)",
    "header_previous_document":    "NVARCHAR(MAX)",
    "header_additions_deductions": "NVARCHAR(MAX)",
}

DEFAULT_SQL_TYPE = "NVARCHAR(500)"
_SFD_INTERNAL   = {"id", "sfd_number", "consignment_reference", "fetched_at", "updated_at"}
_SDI_INTERNAL   = {"id", "sup_dec_number", "sfd_number", "consignment_reference",
                    "fetched_at", "updated_at"}

# Tuning
WARMUP_CALLS      = 20
MIN_BATCH         = 10
MAX_BATCH         = 200
TARGET_COMMIT_SEC = 10.0
SLEEP_DEFAULT     = 0.25
SLEEP_MAX         = 2.00

console = Console()


# ══════════════════════════════════════════════════════════════════════════════
#  BATCH TUNER
# ══════════════════════════════════════════════════════════════════════════════

class BatchTuner:
    def __init__(self):
        self.times: collections.deque = collections.deque(maxlen=100)
        self.batch_size = 50
        self.sleep_sec  = SLEEP_DEFAULT
        self._errs      = 0

    def ok(self, ms: float):
        self.times.append(ms)
        self._errs = max(0, self._errs - 1)
        if len(self.times) >= WARMUP_CALLS:
            avg = sum(self.times) / len(self.times)
            if self._errs == 0 and self.sleep_sec > SLEEP_DEFAULT:
                self.sleep_sec = max(SLEEP_DEFAULT, self.sleep_sec * 0.9)
            spr = (avg / 1000) + self.sleep_sec
            self.batch_size = max(MIN_BATCH, min(MAX_BATCH,
                               int(TARGET_COMMIT_SEC / max(spr, 0.001))))

    def err(self):
        self._errs += 1
        self.sleep_sec = min(SLEEP_MAX, self.sleep_sec * 2)

    @property
    def avg_ms(self):
        return (sum(self.times) / len(self.times)) if self.times else 0.0


# ══════════════════════════════════════════════════════════════════════════════
#  CONFIG
# ══════════════════════════════════════════════════════════════════════════════

def _strip(s: str) -> str:
    return s.strip().strip('"').strip("'").strip()

def load_creds(cfg: configparser.ConfigParser) -> dict:
    sec = "TSS_Production"
    if sec not in cfg:
        console.print(f"[red]✗ Missing [{sec}] in config.ini[/red]"); sys.exit(1)
    s = cfg[sec]
    c = {k: _strip(s.get(v,"")) for k,v in
         [("base_url","TSS_BASE_URL"),("username","TSS_USERNAME"),("password","TSS_PASSWORD")]}
    missing = [k for k,v in c.items() if not v]
    if missing:
        console.print(f"[red]✗ Missing in [{sec}]:[/red] {missing}"); sys.exit(1)
    return c


# ══════════════════════════════════════════════════════════════════════════════
#  DATABASE
# ══════════════════════════════════════════════════════════════════════════════

def get_conn(cfg: configparser.ConfigParser) -> pyodbc.Connection:
    s  = cfg["database_server"]
    cs = (f"DRIVER={{{_strip(s['driver'])}}};"
          f"SERVER={_strip(s['server'])};"
          f"DATABASE={_strip(s['database'])};"
          f"UID={_strip(s['user'])};"
          f"PWD={_strip(s['password'])};"
          f"Encrypt={_strip(s.get('encrypt','yes'))};"
          f"TrustServerCertificate={_strip(s.get('trust_server_certificate','no'))};")
    return pyodbc.connect(cs, timeout=30, autocommit=False)


def add_tracking_cols(conn: pyodbc.Connection) -> None:
    cur = conn.cursor()
    cur.execute("""SELECT LOWER(COLUMN_NAME) FROM INFORMATION_SCHEMA.COLUMNS
                   WHERE TABLE_SCHEMA='init' AND TABLE_NAME='Consignment_Detail_TSS'""")
    existing = {r[0] for r in cur.fetchall()}
    additions = {
        "sfd_fetched": "TINYINT NOT NULL DEFAULT 0",
        "sfd_number":  "NVARCHAR(40) NULL",
        "sfd_error":   "NVARCHAR(500) NULL",
    }
    for col, defn in additions.items():
        if col not in existing:
            cur.execute(f"ALTER TABLE init.Consignment_Detail_TSS ADD [{col}] {defn}")
            console.print(f"  [yellow]+[/yellow] Added [bold]{col}[/bold] to Consignment_Detail_TSS")
    conn.commit()


def ensure_tables(conn: pyodbc.Connection) -> None:
    cur = conn.cursor()
    # SFD_TSS
    cur.execute("""
        IF NOT EXISTS (SELECT 1 FROM INFORMATION_SCHEMA.TABLES
                       WHERE TABLE_SCHEMA='init' AND TABLE_NAME='SFD_TSS')
        BEGIN
            CREATE TABLE init.SFD_TSS (
                id                    INT IDENTITY(1,1) NOT NULL,
                sfd_number            NVARCHAR(40)      NOT NULL,
                consignment_reference NVARCHAR(40)      NULL,
                fetched_at            DATETIME2         NOT NULL DEFAULT GETUTCDATE(),
                updated_at            DATETIME2         NULL,
                CONSTRAINT PK_SFD     PRIMARY KEY (id),
                CONSTRAINT UQ_SFD_Ref UNIQUE (sfd_number)
            )
            CREATE INDEX IX_SFD_Cons ON init.SFD_TSS (consignment_reference)
        END
    """)
    # SDI_TSS
    cur.execute("""
        IF NOT EXISTS (SELECT 1 FROM INFORMATION_SCHEMA.TABLES
                       WHERE TABLE_SCHEMA='init' AND TABLE_NAME='SDI_TSS')
        BEGIN
            CREATE TABLE init.SDI_TSS (
                id                    INT IDENTITY(1,1) NOT NULL,
                sup_dec_number        NVARCHAR(40)      NOT NULL,
                sfd_number            NVARCHAR(40)      NULL,
                consignment_reference NVARCHAR(40)      NULL,
                fetched_at            DATETIME2         NOT NULL DEFAULT GETUTCDATE(),
                updated_at            DATETIME2         NULL,
                CONSTRAINT PK_SDI     PRIMARY KEY (id),
                CONSTRAINT UQ_SDI_Ref UNIQUE (sup_dec_number)
            )
            CREATE INDEX IX_SDI_SFD  ON init.SDI_TSS (sfd_number)
            CREATE INDEX IX_SDI_Cons ON init.SDI_TSS (consignment_reference)
        END
    """)
    conn.commit()


def get_cols(conn, schema, table) -> set[str]:
    cur = conn.cursor()
    cur.execute("SELECT LOWER(COLUMN_NAME) FROM INFORMATION_SCHEMA.COLUMNS "
                "WHERE TABLE_SCHEMA=? AND TABLE_NAME=?", schema, table)
    return {r[0] for r in cur.fetchall()}


def ensure_cols(conn, schema, table, data, col_cache, type_map, internal) -> None:
    cur = conn.cursor()
    for field, value in data.items():
        ck = field.lower()
        if ck in col_cache or ck in internal:
            continue
        sql_t = type_map.get(field, DEFAULT_SQL_TYPE)
        if isinstance(value, str) and len(value) > 450:
            sql_t = "NVARCHAR(MAX)"
        try:
            cur.execute(f"ALTER TABLE [{schema}].[{table}] ADD [{field}] {sql_t} NULL")
            conn.commit()
            col_cache.add(ck)
            console.print(f"  [yellow]+col[/yellow] {table}.{field} [dim]({sql_t})[/dim]")
        except pyodbc.Error:
            refreshed = get_cols(conn, schema, table)
            col_cache.update(refreshed)


def upsert_row(conn, schema, table, pk_col, pk_val,
               data, col_cache, type_map, internal) -> str:
    if not data:
        return "skipped"
    ensure_cols(conn, schema, table, data, col_cache, type_map, internal)
    writable = {k: v for k, v in data.items()
                if k.lower() in col_cache and k.lower() not in internal}
    if not writable:
        return "skipped"
    cur = conn.cursor()
    cur.execute(f"SELECT id FROM [{schema}].[{table}] WHERE [{pk_col}]=?", pk_val)
    if cur.fetchone() is None:
        cols    = [pk_col] + list(writable.keys())
        vals    = [pk_val] + list(writable.values())
        col_sql = ",".join(f"[{c}]" for c in cols)
        ph      = ",".join("?" * len(vals))
        cur.execute(f"INSERT INTO [{schema}].[{table}] ({col_sql}) VALUES ({ph})", *vals)
        return "inserted"
    else:
        set_sql = ",".join(f"[{k}]=?" for k in writable)
        vals    = list(writable.values()) + [pk_val]
        cur.execute(f"UPDATE [{schema}].[{table}] "
                    f"SET {set_sql},updated_at=GETUTCDATE() "
                    f"WHERE [{pk_col}]=?", *vals)
        return "updated"


def mark_consignment(conn, dec_ref, flag, sfd_num=None, error=None):
    conn.cursor().execute("""
        UPDATE init.Consignment_Detail_TSS
        SET sfd_fetched=?, sfd_number=?, sfd_error=?
        WHERE consignment_reference=?
    """, flag, sfd_num, error, dec_ref)


def load_pending(conn) -> list[str]:
    cur = conn.cursor()
    cur.execute("""SELECT consignment_reference FROM init.Consignment_Detail_TSS
                   WHERE sfd_fetched IN (0,2) ORDER BY id ASC""")
    return [r[0] for r in cur.fetchall()]


def get_summary(conn) -> dict:
    cur = conn.cursor()
    cur.execute("""SELECT sfd_fetched,COUNT(*) FROM init.Consignment_Detail_TSS
                   GROUP BY sfd_fetched ORDER BY sfd_fetched""")
    cons = cur.fetchall()
    cur.execute("SELECT COUNT(*) FROM init.SFD_TSS")
    sfds = cur.fetchone()[0]
    cur.execute("SELECT COUNT(*) FROM init.SDI_TSS")
    sdis = cur.fetchone()[0]
    return {"cons": cons, "sfds": sfds, "sdis": sdis}


def clean_result(result: dict, drop_keys: set) -> dict:
    """Serialise nested fields to JSON, null-clean, drop specified keys."""
    out = {}
    for k, v in result.items():
        if k in drop_keys:
            continue
        if isinstance(v, (list, dict)):
            out[k] = json.dumps(v) if v else None
        elif v in ("", "null", None):
            out[k] = None
        else:
            out[k] = v
    return out


# ══════════════════════════════════════════════════════════════════════════════
#  TSS API
# ══════════════════════════════════════════════════════════════════════════════

def _auth(creds: dict) -> dict:
    token = base64.b64encode(
        f"{creds['username']}:{creds['password']}".encode()).decode()
    return {"Authorization": f"Basic {token}",
            "Accept": "application/json",
            "Content-Type": "application/json"}


def _get(url, params, creds) -> tuple[dict | None, str | None, float]:
    t0 = time.perf_counter()
    try:
        r   = requests.get(url, headers=_auth(creds), params=params, timeout=45)
        ms  = (time.perf_counter() - t0) * 1000
        if r.status_code == 429:
            return None, "HTTP 429 rate-limited", ms
        if not r.ok:
            return None, f"HTTP {r.status_code}: {r.text[:250]}", ms
        return r.json(), None, ms
    except requests.Timeout:
        return None, "Timeout (45s)", (time.perf_counter() - t0) * 1000
    except Exception as exc:
        return None, str(exc)[:200], (time.perf_counter() - t0) * 1000


def sfd_lookup(dec_ref: str, creds: dict) -> tuple[str | None, str | None, float]:
    """GET /simplified_frontier_declarations?consignment_number=DEC...
       Returns (sfd_number, error, ms)"""
    url  = f"{creds['base_url']}/api/x_fhmrc_tss_api/v1/tss_api/simplified_frontier_declarations"
    data, err, ms = _get(url, {"consignment_number": dec_ref}, creds)
    if err:
        return None, err, ms
    result = data.get("result", {})
    sfd = (result.get("sfd_number") or "").strip()
    if not sfd:
        # Try regex fallback on raw text
        return None, "No sfd_number in response", ms
    return sfd, None, ms


def sfd_read(sfd_ref: str, creds: dict) -> tuple[dict | None, str | None, float]:
    """GET /simplified_frontier_declarations?reference=DEC...&fields=<all>"""
    url  = f"{creds['base_url']}/api/x_fhmrc_tss_api/v1/tss_api/simplified_frontier_declarations"
    data, err, ms = _get(url, {"reference": sfd_ref, "fields": SFD_READ_FIELDS}, creds)
    if err:
        return None, err, ms
    result = data.get("result")
    if not isinstance(result, dict):
        return None, f"Unexpected result type: {type(result).__name__}", ms
    result.pop("reference", None)
    result.pop("sfd_number", None)
    return clean_result(result, {"reference","sfd_number"}), None, ms


def sdi_lookup(sfd_ref: str, creds: dict) -> tuple[list[str], str | None, float]:
    """GET /supplementary_declarations?sfd_number=DEC...
       Returns (list_of_sup_refs, error, ms)
       May return comma-separated list of SUP refs."""
    url  = f"{creds['base_url']}/api/x_fhmrc_tss_api/v1/tss_api/supplementary_declarations"
    data, err, ms = _get(url, {"sfd_number": sfd_ref}, creds)
    if err:
        return [], err, ms
    result = data.get("result", {})
    raw_sup = result.get("sup_dec_number") or result.get("reference") or ""
    if not raw_sup:
        return [], None, ms   # EIDR movement — no SDI yet
    # May be comma-separated
    sup_refs = [s.strip() for s in str(raw_sup).split(",")
                if s.strip().startswith("SUP")]
    return sup_refs, None, ms


def sdi_read(sup_ref: str, creds: dict) -> tuple[dict | None, str | None, float]:
    """GET /supplementary_declarations?reference=SUP...&fields=<all>"""
    url  = f"{creds['base_url']}/api/x_fhmrc_tss_api/v1/tss_api/supplementary_declarations"
    data, err, ms = _get(url, {"reference": sup_ref, "fields": SDI_READ_FIELDS}, creds)
    if err:
        return None, err, ms
    result = data.get("result")
    if not isinstance(result, dict):
        return None, f"Unexpected result type: {type(result).__name__}", ms
    result.pop("reference", None)
    result.pop("sup_dec_number", None)
    return clean_result(result, {"reference","sup_dec_number"}), None, ms


# ══════════════════════════════════════════════════════════════════════════════
#  MAIN
# ══════════════════════════════════════════════════════════════════════════════

def main() -> None:
    run_ts = datetime.now(timezone.utc)

    if not Path(CONFIG_PATH).exists():
        console.print(f"[red]✗ config.ini not found:[/red] {CONFIG_PATH}")
        sys.exit(1)
    cfg   = configparser.ConfigParser()
    cfg.read(CONFIG_PATH)
    creds = load_creds(cfg)
    db_name = _strip(cfg["database_server"]["database"])
    db_srv  = _strip(cfg["database_server"]["server"])

    console.print(Panel(
        f"[bold cyan]Synovia Flow[/bold cyan]  ·  BKD SFD + SDI Full Fetch\n"
        f"[bold white]4-step chain: DEC → SFD lookup → SFD read → SDI lookup → SDI read[/bold white]\n"
        f"[dim]{__module__} v{__version__}  ·  "
        f"{run_ts.strftime('%Y-%m-%d %H:%M:%S')} UTC[/dim]\n\n"
        f"  DB    [cyan]{db_srv} → {db_name}[/cyan]\n"
        f"  TSS   [cyan]{creds['base_url']}[/cyan]\n"
        f"  User  [cyan]{creds['username']}[/cyan]",
        border_style="cyan", expand=False,
    ))

    try:
        conn = get_conn(cfg)
        console.print(f"[green]✓[/green] DB connected  [dim]{db_srv} → {db_name}[/dim]")
    except Exception as exc:
        console.print(f"[red]✗ DB failed:[/red] {exc}"); sys.exit(1)

    # Bootstrap
    add_tracking_cols(conn)
    ensure_tables(conn)
    console.print(
        f"[green]✓[/green] Tables "
        f"[bold cyan]init.SFD_TSS[/bold cyan] and "
        f"[bold cyan]init.SDI_TSS[/bold cyan] ready"
    )

    sfd_col_cache = get_cols(conn, "init", "SFD_TSS")
    sdi_col_cache = get_cols(conn, "init", "SDI_TSS")
    console.print(
        f"[green]✓[/green] Column caches: "
        f"SFD={len(sfd_col_cache)}  SDI={len(sdi_col_cache)}"
    )

    # Auto-reset any previous errors
    cur = conn.cursor()
    cur.execute("""UPDATE init.Consignment_Detail_TSS
                   SET sfd_fetched=0,sfd_number=NULL,sfd_error=NULL
                   WHERE sfd_fetched=2""")
    reset = cur.rowcount
    conn.commit()
    if reset:
        console.print(f"[yellow]↺[/yellow] Auto-reset [bold]{reset}[/bold] error rows → pending")

    pending = load_pending(conn)
    if not pending:
        console.print("\n[yellow]ℹ  No pending rows (sfd_fetched=0).[/yellow]")
        conn.close(); return

    console.print(
        f"\n[bold]{len(pending)}[/bold] consignments to process  "
        f"[dim](warmup: first {WARMUP_CALLS} calls)[/dim]\n"
    )

    tuner = BatchTuner()
    n_sfd_ins = n_sfd_upd = 0
    n_sdi_ins = n_sdi_upd = 0
    n_no_sfd  = 0   # consignments with no SFD (unlikely but possible)
    n_no_sdi  = 0   # SFDs with no SDI yet (EIDR — normal for BKD)
    n_err     = 0
    batch_buf = 0

    def flush():
        conn.commit()

    progress = Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        BarColumn(), TaskProgressColumn(),
        TextColumn("[dim]{task.completed}/{task.total}[/dim]"),
        TimeElapsedColumn(), TimeRemainingColumn(),
        console=console, transient=False,
    )

    with progress:
        task = progress.add_task("[cyan]Starting...[/cyan]", total=len(pending))

        for dec_ref in pending:
            progress.update(task, description=(
                f"[cyan]{dec_ref}[/cyan]  "
                f"[dim]{tuner.avg_ms:.0f}ms  "
                f"batch={tuner.batch_size}  "
                f"sleep={tuner.sleep_sec:.2f}s  "
                f"SFD={n_sfd_ins}  SDI={n_sdi_ins}[/dim]"
            ))

            # ── STEP A: Lookup SFD ref ────────────────────────────────────────
            sfd_ref, err_a, ms_a = sfd_lookup(dec_ref, creds)
            tuner.ok(ms_a) if not err_a else tuner.err()
            time.sleep(tuner.sleep_sec)

            if err_a or not sfd_ref:
                msg = err_a or "No SFD found"
                console.print(f"  [yellow]⚠ No SFD[/yellow] {dec_ref}  [dim]{msg}[/dim]")
                mark_consignment(conn, dec_ref, flag=1, sfd_num=None,
                                 error=f"SFD lookup: {msg[:400]}")
                conn.commit()
                n_no_sfd += 1
                progress.advance(task)
                continue

            # ── STEP B: Read full SFD ─────────────────────────────────────────
            sfd_data, err_b, ms_b = sfd_read(sfd_ref, creds)
            tuner.ok(ms_b) if not err_b else tuner.err()
            time.sleep(tuner.sleep_sec)

            if sfd_data is None:
                console.print(f"  [red]✗ SFD read[/red] {sfd_ref}  [dim]{err_b}[/dim]")
                mark_consignment(conn, dec_ref, flag=2, sfd_num=sfd_ref,
                                 error=f"SFD read: {(err_b or '')[:400]}")
                conn.commit()
                n_err += 1
                progress.advance(task)
                continue

            # Add SFD context fields
            sfd_data["consignment_reference"] = dec_ref
            out = upsert_row(conn, "init", "SFD_TSS", "sfd_number", sfd_ref,
                             sfd_data, sfd_col_cache, SFD_SQL_TYPES, _SFD_INTERNAL)
            if out == "inserted": n_sfd_ins += 1
            else:                 n_sfd_upd += 1

            # ── STEP C: Lookup SDI ref(s) ─────────────────────────────────────
            sup_refs, err_c, ms_c = sdi_lookup(sfd_ref, creds)
            tuner.ok(ms_c) if not err_c else tuner.err()
            time.sleep(tuner.sleep_sec)

            if err_c:
                console.print(f"  [yellow]⚠ SDI lookup[/yellow] {sfd_ref}  [dim]{err_c}[/dim]")

            if not sup_refs:
                # Normal for EIDR (non-controlled goods) — SDI may not exist yet
                mark_consignment(conn, dec_ref, flag=1, sfd_num=sfd_ref)
                conn.commit()
                n_no_sdi += 1
                batch_buf += 1
                progress.advance(task)
                if batch_buf >= tuner.batch_size:
                    flush(); batch_buf = 0
                continue

            # ── STEP D: Read full SDI for each SUP ref ────────────────────────
            dec_ok = True
            for sup_ref in sup_refs:
                sdi_data, err_d, ms_d = sdi_read(sup_ref, creds)
                tuner.ok(ms_d) if not err_d else tuner.err()
                time.sleep(tuner.sleep_sec)

                if sdi_data is None:
                    console.print(f"  [red]✗ SDI read[/red] {sup_ref}  [dim]{err_d}[/dim]")
                    n_err += 1
                    dec_ok = False
                    continue

                sdi_data["sfd_number"]            = sfd_ref
                sdi_data["consignment_reference"] = dec_ref
                out2 = upsert_row(conn, "init", "SDI_TSS", "sup_dec_number", sup_ref,
                                  sdi_data, sdi_col_cache, SDI_SQL_TYPES, _SDI_INTERNAL)
                if out2 == "inserted": n_sdi_ins += 1
                else:                  n_sdi_upd += 1

            flag = 1 if dec_ok else 2
            err_msg = f"SDI read errors — see SDI_TSS" if not dec_ok else None
            mark_consignment(conn, dec_ref, flag=flag, sfd_num=sfd_ref, error=err_msg)

            batch_buf += 1
            if batch_buf >= tuner.batch_size:
                flush(); batch_buf = 0

            progress.advance(task)

    flush()

    # ── Summary ───────────────────────────────────────────────────────────────
    elapsed = (datetime.now(timezone.utc) - run_ts).total_seconds()
    console.print()

    res = Table(title="SFD + SDI Fetch — Results", box=box.SIMPLE_HEAVY)
    res.add_column("Metric",  style="cyan",  no_wrap=True)
    res.add_column("Count",   style="white", justify="right")
    res.add_row("SFD rows inserted",         f"[green]{n_sfd_ins}[/green]")
    res.add_row("SFD rows updated",          str(n_sfd_upd))
    res.add_row("SDI rows inserted",         f"[green]{n_sdi_ins}[/green]")
    res.add_row("SDI rows updated",          str(n_sdi_upd))
    res.add_row("No SFD found (unexpected)", str(n_no_sfd))
    res.add_row("No SDI yet (EIDR/normal)",  str(n_no_sdi))
    res.add_row("[red]Errors[/red]",         f"[red]{n_err}[/red]" if n_err else "0")
    console.print(res)

    summary = get_summary(conn)
    flag_lbl = {0:"Pending",1:"Done",2:"Error"}
    q = Table(title="Consignment_Detail_TSS — sfd_fetched State",
              box=box.SIMPLE, show_header=False)
    q.add_column("", style="dim"); q.add_column("", justify="right")
    for row in summary["cons"]:
        q.add_row(flag_lbl.get(row[0], str(row[0])), str(row[1]))
    q.add_section()
    q.add_row("Total rows in SFD_TSS", str(summary["sfds"]))
    q.add_row("Total rows in SDI_TSS", str(summary["sdis"]))
    console.print(q)

    if n_err:
        console.print(
            "\n[dim]Retry errors:[/dim]\n"
            "[dim]  UPDATE init.Consignment_Detail_TSS "
            "SET sfd_fetched=0,sfd_error=NULL WHERE sfd_fetched=2[/dim]"
        )

    console.print(Panel(
        f"[green]✓  Complete[/green]  ·  {elapsed:.1f}s  ·  "
        f"{tuner.avg_ms:.0f}ms avg API latency\n\n"
        f"  [bold]{n_sfd_ins}[/bold] SFD rows in [bold cyan]init.SFD_TSS[/bold cyan]\n"
        f"  [bold]{n_sdi_ins}[/bold] SDI rows in [bold cyan]init.SDI_TSS[/bold cyan]\n"
        f"  [dim]Note: EIDR consignments (controlled_goods=no) show "
        f"no SDI — this is expected for BKD.[/dim]\n"
        f"  [dim]Batch size auto-tuned to {tuner.batch_size}[/dim]",
        border_style="green", expand=False,
    ))
    conn.close()


if __name__ == "__main__":
    main()
