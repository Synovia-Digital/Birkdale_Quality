# ==============================================================================
#  Synovia Digital Ltd
#  Product  : Synovia Flow (Fusion Release 4)
#  Module   : BKD_ENS_Headers_Patch_Nested.py
#  Purpose  : Patch init.ENS_Headers to add the two nested array fields that
#             were missing from the original BKD_ENS_Phase2_Fetch.py:
#
#               holder_of_authorisation   NVARCHAR(MAX)  — auth codes / EORIs
#               header_previous_document  NVARCHAR(MAX)  — previous doc refs
#
#             Strategy:
#               For every ENS_Queue row where Processed=1 (already fetched),
#               call GET /headers?reference=ENS...&fields=holder_of_authorisation,
#               header_previous_document and UPDATE the matching ENS_Headers row.
#
#             Does NOT re-fetch flat fields — only the two missing nested columns.
#             Idempotent — safe to re-run; skips rows where both cols are already
#             non-NULL.
#
#             Tracking: adds patched TINYINT DEFAULT 0 to ENS_Headers.
#               0 = needs patch  |  1 = patched  |  2 = error
#
#  Credentials: [TSS_Production] section of config.ini
# ==============================================================================
__version__ = "1.0.1"
__product__ = "Synovia Flow"
__module__  = "BKD_ENS_Headers_Patch_Nested"

import sys
import json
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

# Only the two fields we missed — nothing else re-fetched
PATCH_FIELDS = "holder_of_authorisation,header_previous_document"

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
    def avg_ms(self) -> float:
        return (sum(self.times) / len(self.times)) if self.times else 0.0


# ══════════════════════════════════════════════════════════════════════════════
#  CONFIG
# ══════════════════════════════════════════════════════════════════════════════

def _strip(s: str) -> str:
    return s.strip().strip('"').strip("'").strip()

def load_creds(cfg: configparser.ConfigParser) -> dict:
    sec = "TSS_Production"
    if sec not in cfg:
        console.print(f"[red]✗ Missing [{sec}] in config.ini[/red]")
        sys.exit(1)
    s = cfg[sec]
    c = {
        "base_url": _strip(s.get("TSS_BASE_URL", "")),
        "username": _strip(s.get("TSS_USERNAME", "")),
        "password": _strip(s.get("TSS_PASSWORD", "")),
    }
    missing = [k for k, v in c.items() if not v]
    if missing:
        console.print(f"[red]✗ Missing in [{sec}]:[/red] {missing}")
        sys.exit(1)
    return c


# ══════════════════════════════════════════════════════════════════════════════
#  DATABASE
# ══════════════════════════════════════════════════════════════════════════════

def get_conn(cfg: configparser.ConfigParser) -> pyodbc.Connection:
    s = cfg["database_server"]
    cs = (
        f"DRIVER={{{_strip(s['driver'])}}};"
        f"SERVER={_strip(s['server'])};"
        f"DATABASE={_strip(s['database'])};"
        f"UID={_strip(s['user'])};"
        f"PWD={_strip(s['password'])};"
        f"Encrypt={_strip(s.get('encrypt','yes'))};"
        f"TrustServerCertificate={_strip(s.get('trust_server_certificate','no'))};"
    )
    return pyodbc.connect(cs, timeout=30, autocommit=False)


def bootstrap_patch_col(conn: pyodbc.Connection) -> None:
    """
    Add four patch columns to init.ENS_Headers if absent.
    Uses a direct SQL approach: IF NOT EXISTS ... ALTER TABLE,
    executed in its own autocommit block so the schema change is
    immediately visible to all subsequent queries on the same session.
    """
    ddl_statements = [
        ("holder_of_authorisation",
         "ALTER TABLE init.ENS_Headers ADD [holder_of_authorisation] NVARCHAR(MAX) NULL"),
        ("header_previous_document",
         "ALTER TABLE init.ENS_Headers ADD [header_previous_document] NVARCHAR(MAX) NULL"),
        ("patched",
         "ALTER TABLE init.ENS_Headers ADD [patched] TINYINT NOT NULL DEFAULT 0"),
        ("patch_error",
         "ALTER TABLE init.ENS_Headers ADD [patch_error] NVARCHAR(500) NULL"),
    ]

    # Execute each DDL individually with autocommit so it is immediately
    # committed and visible — DDL inside an open transaction is not visible
    # to subsequent queries until the transaction commits.
    cur = conn.cursor()
    conn.autocommit = True   # switch to autocommit for DDL

    try:
        for col_name, ddl in ddl_statements:
            # Check existence first
            cur.execute("""
                SELECT COUNT(*) FROM INFORMATION_SCHEMA.COLUMNS
                WHERE TABLE_SCHEMA='init' AND TABLE_NAME='ENS_Headers'
                  AND LOWER(COLUMN_NAME) = ?
            """, col_name.lower())
            already = cur.fetchone()[0]
            if not already:
                cur.execute(ddl)
                console.print(
                    f"  [yellow]+[/yellow] Added [bold]{col_name}[/bold]"
                )

        # Index on patched
        try:
            cur.execute("""
                IF NOT EXISTS (
                    SELECT 1 FROM sys.indexes
                    WHERE object_id=OBJECT_ID('init.ENS_Headers')
                      AND name='IX_ENS_Headers_Patched'
                )
                CREATE INDEX IX_ENS_Headers_Patched
                    ON init.ENS_Headers (patched) INCLUDE (ens_reference)
            """)
        except Exception:
            pass

    finally:
        conn.autocommit = False   # restore transaction mode

    # Verify all four columns are now present
    cur.execute("""
        SELECT LOWER(COLUMN_NAME) FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA='init' AND TABLE_NAME='ENS_Headers'
          AND LOWER(COLUMN_NAME) IN (
              'holder_of_authorisation','header_previous_document',
              'patched','patch_error')
    """)
    verified = {r[0] for r in cur.fetchall()}
    required = {"holder_of_authorisation", "header_previous_document",
                "patched", "patch_error"}
    missing  = required - verified

    if missing:
        manual_sql = "\n".join([
            "ALTER TABLE init.ENS_Headers ADD [holder_of_authorisation] NVARCHAR(MAX) NULL;",
            "ALTER TABLE init.ENS_Headers ADD [header_previous_document] NVARCHAR(MAX) NULL;",
            "ALTER TABLE init.ENS_Headers ADD [patched] TINYINT NOT NULL DEFAULT 0;",
            "ALTER TABLE init.ENS_Headers ADD [patch_error] NVARCHAR(500) NULL;",
        ])
        console.print(
            f"[red]\u2717 Bootstrap failed — columns still missing: {missing}[/red]\n"
            f"[dim]Run this SQL in SSMS first, then re-run this script:[/dim]\n"
            f"[dim]{manual_sql}[/dim]"
        )
        sys.exit(1)

    console.print(
        f"[green]\u2713[/green] ENS_Headers: all 4 patch columns verified"
    )



def auto_reset_errors(conn: pyodbc.Connection) -> int:
    """Reset any patched=2 rows back to 0 for retry."""
    cur = conn.cursor()
    cur.execute("""
        UPDATE init.ENS_Headers
        SET    patched=0, patch_error=NULL
        WHERE  patched=2
    """)
    n = cur.rowcount
    conn.commit()
    return n


def load_pending(conn: pyodbc.Connection) -> list[str]:
    """
    Return ENS refs that need patching.
    A row needs patching when patched=0.
    Both nested cols being non-NULL means it was already patched
    before the tracking column was added — mark those done too.
    """
    cur = conn.cursor()

    # Mark already-populated rows as done (re-run safety)
    cur.execute("""
        UPDATE init.ENS_Headers
        SET    patched = 1
        WHERE  patched = 0
          AND  holder_of_authorisation  IS NOT NULL
          AND  header_previous_document IS NOT NULL
    """)
    pre_done = cur.rowcount
    conn.commit()
    if pre_done:
        console.print(
            f"[dim]  {pre_done} rows already had both nested cols — marked done[/dim]"
        )

    cur.execute("""
        SELECT ens_reference
        FROM   init.ENS_Headers
        WHERE  patched = 0
        ORDER  BY id ASC
    """)
    return [r[0] for r in cur.fetchall()]


def apply_patch(conn: pyodbc.Connection,
                ens_ref: str,
                hoa: str | None,
                hpd: str | None) -> None:
    """
    UPDATE init.ENS_Headers with the two nested fields and mark patched=1.
    Does NOT commit — caller manages batch commits.
    """
    conn.cursor().execute("""
        UPDATE init.ENS_Headers
        SET    holder_of_authorisation  = ?,
               header_previous_document = ?,
               patched                  = 1,
               patch_error              = NULL,
               updated_at               = GETUTCDATE()
        WHERE  ens_reference = ?
    """, hoa, hpd, ens_ref)


def mark_error(conn: pyodbc.Connection,
               ens_ref: str,
               error_msg: str) -> None:
    conn.cursor().execute("""
        UPDATE init.ENS_Headers
        SET    patched     = 2,
               patch_error = ?
        WHERE  ens_reference = ?
    """, error_msg[:450], ens_ref)


def patch_summary(conn: pyodbc.Connection) -> list[tuple]:
    cur = conn.cursor()
    cur.execute("""
        SELECT patched, COUNT(*) AS cnt
        FROM   init.ENS_Headers
        GROUP  BY patched
        ORDER  BY patched
    """)
    return cur.fetchall()


# ══════════════════════════════════════════════════════════════════════════════
#  TSS API
# ══════════════════════════════════════════════════════════════════════════════

def _auth(creds: dict) -> dict:
    token = base64.b64encode(
        f"{creds['username']}:{creds['password']}".encode()
    ).decode()
    return {
        "Authorization": f"Basic {token}",
        "Accept":        "application/json",
        "Content-Type":  "application/json",
    }


def fetch_nested_fields(
    ens_ref: str,
    creds: dict,
) -> tuple[str | None, str | None, str | None, float]:
    """
    GET /headers?reference=ENS...&fields=holder_of_authorisation,header_previous_document

    Returns (hoa_json, hpd_json, error_msg, duration_ms).
    hoa_json / hpd_json are JSON-serialised strings or None.
    """
    url = f"{creds['base_url']}/api/x_fhmrc_tss_api/v1/tss_api/headers"
    t0  = time.perf_counter()

    try:
        resp = requests.get(
            url,
            headers=_auth(creds),
            params={"reference": ens_ref, "fields": PATCH_FIELDS},
            timeout=45,
        )
        ms = (time.perf_counter() - t0) * 1000

        if resp.status_code == 429:
            return None, None, "HTTP 429 rate-limited", ms
        if not resp.ok:
            return None, None, f"HTTP {resp.status_code}: {resp.text[:250]}", ms

        payload = resp.json()
        result  = payload.get("result")

        if not isinstance(result, dict):
            return None, None, f"Unexpected result ({type(result).__name__})", ms

        def serialise(v) -> str | None:
            if v is None or v == "" or v == "null":
                return None
            if isinstance(v, (list, dict)):
                return json.dumps(v) if v else None
            return str(v)  # should not happen for these fields

        hoa = serialise(result.get("holder_of_authorisation"))
        hpd = serialise(result.get("header_previous_document"))

        return hoa, hpd, None, ms

    except requests.Timeout:
        return None, None, "Timeout (45s)", (time.perf_counter() - t0) * 1000
    except requests.RequestException as exc:
        return None, None, f"Network: {exc}", (time.perf_counter() - t0) * 1000
    except (json.JSONDecodeError, ValueError) as exc:
        return None, None, f"Parse: {exc}", (time.perf_counter() - t0) * 1000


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
    creds   = load_creds(cfg)
    db_name = _strip(cfg["database_server"]["database"])
    db_srv  = _strip(cfg["database_server"]["server"])

    console.print(Panel(
        f"[bold cyan]Synovia Flow[/bold cyan]  ·  BKD ENS Headers — Nested Field Patch\n"
        f"[bold white]Backfill: holder_of_authorisation + header_previous_document[/bold white]\n"
        f"[dim]{__module__} v{__version__}  ·  "
        f"{run_ts.strftime('%Y-%m-%d %H:%M:%S')} UTC[/dim]\n\n"
        f"  DB    [cyan]{db_srv} → {db_name}[/cyan]\n"
        f"  TSS   [cyan]{creds['base_url']}[/cyan]\n"
        f"  User  [cyan]{creds['username']}[/cyan]\n"
        f"  Fields [cyan]{PATCH_FIELDS}[/cyan]",
        border_style="cyan",
        expand=False,
    ))

    try:
        conn = get_conn(cfg)
        console.print(f"[green]✓[/green] DB connected  [dim]{db_srv} → {db_name}[/dim]")
    except Exception as exc:
        console.print(f"[red]✗ DB failed:[/red] {exc}")
        sys.exit(1)

    # Bootstrap columns
    bootstrap_patch_col(conn)

    # Auto-reset previous errors for retry
    reset_n = auto_reset_errors(conn)
    if reset_n:
        console.print(
            f"[yellow]↺[/yellow] Auto-reset [bold]{reset_n}[/bold] error rows → pending"
        )

    # Load pending
    pending = load_pending(conn)

    if not pending:
        console.print(
            "\n[green]✓  All ENS_Headers rows already patched.[/green]\n"
            "[dim]  holder_of_authorisation and header_previous_document are populated.[/dim]"
        )
        s = patch_summary(conn)
        t = Table(title="ENS_Headers — Patch State", box=box.SIMPLE, show_header=False)
        t.add_column("", style="dim"); t.add_column("", justify="right")
        lbl = {0:"Pending",1:"Patched ✓",2:"Error"}
        for r in s:
            t.add_row(lbl.get(r[0], str(r[0])), str(r[1]))
        console.print(t)
        conn.close()
        return

    console.print(
        f"\n[bold]{len(pending)}[/bold] ENS_Headers rows to patch  "
        f"[dim](2 API fields each, warmup: first {WARMUP_CALLS} calls)[/dim]\n"
    )

    tuner    = BatchTuner()
    n_ok     = 0
    n_null   = 0    # both fields returned null (no auth set up — valid)
    n_err    = 0
    batch    = 0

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
        task = progress.add_task("[cyan]Patching...[/cyan]", total=len(pending))

        for ens_ref in pending:
            progress.update(task, description=(
                f"[cyan]{ens_ref}[/cyan]  "
                f"[dim]{tuner.avg_ms:.0f}ms  "
                f"batch={tuner.batch_size}  "
                f"ok={n_ok}  null={n_null}  err={n_err}[/dim]"
            ))

            hoa, hpd, err, ms = fetch_nested_fields(ens_ref, creds)

            if err:
                tuner.err()
                console.print(f"  [red]✗[/red] {ens_ref}  [dim]{err}[/dim]")
                mark_error(conn, ens_ref, err)
                n_err += 1
            else:
                tuner.ok(ms)
                apply_patch(conn, ens_ref, hoa, hpd)
                if hoa is None and hpd is None:
                    n_null += 1
                else:
                    n_ok += 1

            batch += 1
            if batch >= tuner.batch_size:
                flush()
                batch = 0

            progress.advance(task)
            time.sleep(tuner.sleep_sec)

    flush()

    # ── Summary ───────────────────────────────────────────────────────────────
    elapsed = (datetime.now(timezone.utc) - run_ts).total_seconds()
    console.print()

    res = Table(title="ENS_Headers Nested Patch — Results", box=box.SIMPLE_HEAVY)
    res.add_column("Outcome",  style="cyan",  no_wrap=True)
    res.add_column("Count",    style="white", justify="right")
    res.add_row("Patched with data",          f"[green]{n_ok}[/green]")
    res.add_row("Patched — both cols NULL",   str(n_null))
    res.add_row("[red]Errors (patched=2)[/red]",
                f"[red]{n_err}[/red]" if n_err else "0")
    res.add_section()
    res.add_row("[bold]TOTAL processed[/bold]", f"[bold]{len(pending)}[/bold]")
    console.print(res)

    s = patch_summary(conn)
    lbl = {0:"Pending (patched=0)",1:"Done    (patched=1)",2:"Error   (patched=2)"}
    q = Table(title="ENS_Headers — Final State", box=box.SIMPLE, show_header=False)
    q.add_column("", style="dim"); q.add_column("", justify="right")
    for r in s:
        q.add_row(lbl.get(r[0], str(r[0])), str(r[1]))
    console.print(q)

    if n_err:
        console.print(
            "\n[dim]Retry errors:[/dim]\n"
            "[dim]  UPDATE init.ENS_Headers "
            "SET patched=0,patch_error=NULL WHERE patched=2[/dim]"
        )

    console.print(Panel(
        f"[green]✓  Patch complete[/green]  ·  {elapsed:.1f}s  ·  "
        f"{tuner.avg_ms:.0f}ms avg API latency\n\n"
        f"  [bold]{n_ok}[/bold] ENS_Headers rows now have "
        f"[bold cyan]holder_of_authorisation[/bold cyan] and "
        f"[bold cyan]header_previous_document[/bold cyan] populated.\n"
        f"  [dim]Batch size auto-tuned to {tuner.batch_size}  "
        f"(range {MIN_BATCH}–{MAX_BATCH})[/dim]",
        border_style="green",
        expand=False,
    ))
    conn.close()


if __name__ == "__main__":
    main()
