# ==============================================================================
#  Synovia Digital Ltd  ·  Synovia Flow (Fusion Release 4)
#  Module   : BKD_Init_Deserialise_Nested.py
#  Purpose  : Deserialise all 18 nested JSON arrays from init schema tables
#             into proper child tables within the SAME init schema.
#
#             Parent rows are UNTOUCHED — JSON columns remain in place.
#             This creates a parallel relational view of the nested data.
#
#  18 child tables created:
#
#  Source: init.ENS_Headers
#    → init.ENS_Auth_Holders        (holder_of_authorisation)
#    → init.ENS_Prev_Docs           (header_previous_document)
#
#  Source: init.Consignment_Detail_TSS
#    → init.Cons_Auth_Holders       (holder_of_authorisation)
#    → init.Cons_Prev_Docs          (header_previous_document)
#
#  Source: init.Goods_Detail_TSS
#    → init.Goods_Add_Procs         (additional_procedures)
#    → init.Goods_Doc_Refs          (document_references)
#    → init.Goods_Add_Info          (additional_information)
#    → init.Goods_Prev_Docs         (detail_previous_document)
#    → init.Goods_Item_Add_Ded      (item_add_ded)
#    → init.Goods_Nat_Add_Codes     (national_additional_codes)
#    → init.Goods_Tax_Bases         (tax_bases)
#
#  Source: init.SFD_TSS
#    → init.SFD_Auth_Holders        (holder_of_authorisation)
#    → init.SFD_Prev_Docs           (header_previous_document)
#
#  Source: init.SDI_TSS
#    → init.SDI_Duty_Totals         (duty_totals)
#    → init.SDI_Duty_Lines          (duty_lines)
#    → init.SDI_Auth_Holders        (holder_of_authorisation)
#    → init.SDI_Prev_Docs           (header_previous_document)
#    → init.SDI_Adds_Deds           (header_additions_deductions)
#
#  All operations:
#    • TRUNCATE + INSERT SELECT via OPENJSON — idempotent, re-runnable
#    • Autocommit=True — each DDL/DML commits immediately
#    • Rich console with per-table row counts and timing
#    • Final summary table showing all 18 child tables + row counts
# ==============================================================================
__version__ = "1.0.0"
__product__  = "Synovia Flow"
__module__   = "BKD_Init_Deserialise_Nested"

import sys
import time
import configparser
from datetime import datetime, timezone
from pathlib import Path

import pyodbc
from rich.console import Console
from rich.panel import Panel
from rich.table import Table
from rich import box

CONFIG_PATH = r"D:\Applications\FLow_V2\Birkdale\Birkdale\Configuration\config.ini"
console = Console()


# ══════════════════════════════════════════════════════════════════════════════
#  HELPERS
# ══════════════════════════════════════════════════════════════════════════════

def _strip(s): return s.strip().strip('"').strip("'").strip()

def get_conn(cfg):
    s  = cfg["database_server"]
    cs = (f"DRIVER={{{_strip(s['driver'])}}};"
          f"SERVER={_strip(s['server'])};"
          f"DATABASE={_strip(s['database'])};"
          f"UID={_strip(s['user'])};"
          f"PWD={_strip(s['password'])};"
          f"Encrypt={_strip(s.get('encrypt','yes'))};"
          f"TrustServerCertificate={_strip(s.get('trust_server_certificate','no'))};")
    return pyodbc.connect(cs, timeout=60, autocommit=True)

def run(conn, sql, label):
    t0  = time.perf_counter()
    cur = conn.cursor()
    try:
        cur.execute(sql)
        ms  = round((time.perf_counter() - t0) * 1000, 1)
        try:   rc = cur.rowcount
        except: rc = -1
        return rc, ms, None
    except Exception as e:
        ms = round((time.perf_counter() - t0) * 1000, 1)
        return -1, ms, str(e)

def row_count(conn, schema, table):
    cur = conn.cursor()
    cur.execute(f"SELECT COUNT(*) FROM [{schema}].[{table}]")
    return cur.fetchone()[0]


# ══════════════════════════════════════════════════════════════════════════════
#  CHILD TABLE DEFINITIONS
#  Each entry: (child_table, ddl, truncate_sql, insert_sql, parent_note)
# ══════════════════════════════════════════════════════════════════════════════

CHILD_TABLES = [

    # ── ENS_Headers ────────────────────────────────────────────────────────────

    ("ENS_Auth_Holders",
     """IF OBJECT_ID('init.ENS_Auth_Holders','U') IS NULL
        CREATE TABLE init.ENS_Auth_Holders (
            id              INT IDENTITY(1,1) NOT NULL,
            ens_reference   NVARCHAR(40)  NOT NULL,
            auth_role_id    NVARCHAR(17)  NULL,
            auth_role_type  NVARCHAR(5)   NULL,
            auth_type_code  NVARCHAR(5)   NULL,
            eori            NVARCHAR(20)  NULL,
            eori_unknown    NVARCHAR(50)  NULL,
            name            NVARCHAR(70)  NULL,
            street_and_number NVARCHAR(35) NULL,
            city            NVARCHAR(35)  NULL,
            postcode        NVARCHAR(9)   NULL,
            country         NVARCHAR(2)   NULL,
            phone_number    NVARCHAR(50)  NULL,
            CONSTRAINT PK_ENS_Auth PRIMARY KEY (id),
            INDEX IX_ENS_Auth_Ref (ens_reference)
        )""",
     "TRUNCATE TABLE init.ENS_Auth_Holders",
     """INSERT INTO init.ENS_Auth_Holders
            (ens_reference, auth_role_id, auth_role_type, auth_type_code,
             eori, eori_unknown, name, street_and_number, city, postcode,
             country, phone_number)
        SELECT h.ens_reference,
               j.auth_role_id, j.auth_role_type, j.auth_type_code,
               j.eori, j.eori_unknown, j.name, j.street_and_number,
               j.city, j.postcode, j.country, j.phone_number
        FROM init.ENS_Headers h
        CROSS APPLY OPENJSON(h.holder_of_authorisation)
            WITH (
                auth_role_id      NVARCHAR(17) '$.auth_role_id',
                auth_role_type    NVARCHAR(5)  '$.auth_role_type',
                auth_type_code    NVARCHAR(5)  '$.auth_type_code',
                eori              NVARCHAR(20) '$.eori',
                eori_unknown      NVARCHAR(50) '$.eori_unknown',
                name              NVARCHAR(70) '$.name',
                street_and_number NVARCHAR(35) '$.street_and_number',
                city              NVARCHAR(35) '$.city',
                postcode          NVARCHAR(9)  '$.postcode',
                country           NVARCHAR(2)  '$.country',
                phone_number      NVARCHAR(50) '$.phone_number'
            ) j
        WHERE h.holder_of_authorisation IS NOT NULL
          AND h.holder_of_authorisation NOT IN ('[]','null','')""",
     "ENS_Headers.holder_of_authorisation"),

    ("ENS_Prev_Docs",
     """IF OBJECT_ID('init.ENS_Prev_Docs','U') IS NULL
        CREATE TABLE init.ENS_Prev_Docs (
            id                      INT IDENTITY(1,1) NOT NULL,
            ens_reference           NVARCHAR(40)   NOT NULL,
            previous_document_ref   NVARCHAR(100)  NULL,
            previous_document_class NVARCHAR(1)    NULL,
            previous_document_type  NVARCHAR(10)   NULL,
            CONSTRAINT PK_ENS_PrevDocs PRIMARY KEY (id),
            INDEX IX_ENS_PrevDocs_Ref (ens_reference)
        )""",
     "TRUNCATE TABLE init.ENS_Prev_Docs",
     """INSERT INTO init.ENS_Prev_Docs
            (ens_reference, previous_document_ref,
             previous_document_class, previous_document_type)
        SELECT h.ens_reference,
               j.previous_document_ref, j.previous_document_class,
               j.previous_document_type
        FROM init.ENS_Headers h
        CROSS APPLY OPENJSON(h.header_previous_document)
            WITH (
                previous_document_ref   NVARCHAR(100) '$.previous_document_ref',
                previous_document_class NVARCHAR(1)   '$.previous_document_class',
                previous_document_type  NVARCHAR(10)  '$.previous_document_type'
            ) j
        WHERE h.header_previous_document IS NOT NULL
          AND h.header_previous_document NOT IN ('[]','null','')""",
     "ENS_Headers.header_previous_document"),

    # ── Consignment_Detail_TSS ─────────────────────────────────────────────────

    ("Cons_Auth_Holders",
     """IF OBJECT_ID('init.Cons_Auth_Holders','U') IS NULL
        CREATE TABLE init.Cons_Auth_Holders (
            id                      INT IDENTITY(1,1) NOT NULL,
            consignment_reference   NVARCHAR(40)  NOT NULL,
            auth_role_id            NVARCHAR(17)  NULL,
            auth_role_type          NVARCHAR(5)   NULL,
            auth_type_code          NVARCHAR(5)   NULL,
            eori                    NVARCHAR(20)  NULL,
            eori_unknown            NVARCHAR(50)  NULL,
            name                    NVARCHAR(70)  NULL,
            street_and_number       NVARCHAR(35)  NULL,
            city                    NVARCHAR(35)  NULL,
            postcode                NVARCHAR(9)   NULL,
            country                 NVARCHAR(2)   NULL,
            phone_number            NVARCHAR(50)  NULL,
            CONSTRAINT PK_Cons_Auth PRIMARY KEY (id),
            INDEX IX_Cons_Auth_Ref (consignment_reference)
        )""",
     "TRUNCATE TABLE init.Cons_Auth_Holders",
     """INSERT INTO init.Cons_Auth_Holders
            (consignment_reference, auth_role_id, auth_role_type, auth_type_code,
             eori, eori_unknown, name, street_and_number, city, postcode,
             country, phone_number)
        SELECT c.consignment_reference,
               j.auth_role_id, j.auth_role_type, j.auth_type_code,
               j.eori, j.eori_unknown, j.name, j.street_and_number,
               j.city, j.postcode, j.country, j.phone_number
        FROM init.Consignment_Detail_TSS c
        CROSS APPLY OPENJSON(c.holder_of_authorisation)
            WITH (
                auth_role_id      NVARCHAR(17) '$.auth_role_id',
                auth_role_type    NVARCHAR(5)  '$.auth_role_type',
                auth_type_code    NVARCHAR(5)  '$.auth_type_code',
                eori              NVARCHAR(20) '$.eori',
                eori_unknown      NVARCHAR(50) '$.eori_unknown',
                name              NVARCHAR(70) '$.name',
                street_and_number NVARCHAR(35) '$.street_and_number',
                city              NVARCHAR(35) '$.city',
                postcode          NVARCHAR(9)  '$.postcode',
                country           NVARCHAR(2)  '$.country',
                phone_number      NVARCHAR(50) '$.phone_number'
            ) j
        WHERE c.holder_of_authorisation IS NOT NULL
          AND c.holder_of_authorisation NOT IN ('[]','null','')""",
     "Consignment_Detail_TSS.holder_of_authorisation"),

    ("Cons_Prev_Docs",
     """IF OBJECT_ID('init.Cons_Prev_Docs','U') IS NULL
        CREATE TABLE init.Cons_Prev_Docs (
            id                      INT IDENTITY(1,1) NOT NULL,
            consignment_reference   NVARCHAR(40)   NOT NULL,
            previous_document_ref   NVARCHAR(100)  NULL,
            previous_document_class NVARCHAR(1)    NULL,
            previous_document_type  NVARCHAR(10)   NULL,
            CONSTRAINT PK_Cons_PrevDocs PRIMARY KEY (id),
            INDEX IX_Cons_PrevDocs_Ref (consignment_reference)
        )""",
     "TRUNCATE TABLE init.Cons_Prev_Docs",
     """INSERT INTO init.Cons_Prev_Docs
            (consignment_reference, previous_document_ref,
             previous_document_class, previous_document_type)
        SELECT c.consignment_reference,
               j.previous_document_ref, j.previous_document_class,
               j.previous_document_type
        FROM init.Consignment_Detail_TSS c
        CROSS APPLY OPENJSON(c.header_previous_document)
            WITH (
                previous_document_ref   NVARCHAR(100) '$.previous_document_ref',
                previous_document_class NVARCHAR(1)   '$.previous_document_class',
                previous_document_type  NVARCHAR(10)  '$.previous_document_type'
            ) j
        WHERE c.header_previous_document IS NOT NULL
          AND c.header_previous_document NOT IN ('[]','null','')""",
     "Consignment_Detail_TSS.header_previous_document"),

    # ── Goods_Detail_TSS ───────────────────────────────────────────────────────

    ("Goods_Add_Procs",
     """IF OBJECT_ID('init.Goods_Add_Procs','U') IS NULL
        CREATE TABLE init.Goods_Add_Procs (
            id                          INT IDENTITY(1,1) NOT NULL,
            goods_id                    NVARCHAR(32)  NOT NULL,
            consignment_reference       NVARCHAR(40)  NULL,
            additional_procedure_code   NVARCHAR(3)   NULL,
            CONSTRAINT PK_Goods_AddProcs PRIMARY KEY (id),
            INDEX IX_Goods_AddProcs (goods_id)
        )""",
     "TRUNCATE TABLE init.Goods_Add_Procs",
     """INSERT INTO init.Goods_Add_Procs
            (goods_id, consignment_reference, additional_procedure_code)
        SELECT g.goods_id, g.consignment_reference, j.additional_procedure_code
        FROM init.Goods_Detail_TSS g
        CROSS APPLY OPENJSON(g.additional_procedures)
            WITH (
                additional_procedure_code NVARCHAR(3) '$.additional_procedure_code'
            ) j
        WHERE g.additional_procedures IS NOT NULL
          AND g.additional_procedures NOT IN ('[]','null','')""",
     "Goods_Detail_TSS.additional_procedures"),

    ("Goods_Doc_Refs",
     """IF OBJECT_ID('init.Goods_Doc_Refs','U') IS NULL
        CREATE TABLE init.Goods_Doc_Refs (
            id                  INT IDENTITY(1,1) NOT NULL,
            goods_id            NVARCHAR(32)   NOT NULL,
            consignment_reference NVARCHAR(40) NULL,
            document_code       NVARCHAR(10)   NULL,
            document_reference  NVARCHAR(100)  NULL,
            document_status     NVARCHAR(5)    NULL,
            document_part       NVARCHAR(5)    NULL,
            document_reason     NVARCHAR(100)  NULL,
            date_of_validity    NVARCHAR(25)   NULL,
            issuing_authority   NVARCHAR(100)  NULL,
            amount              NVARCHAR(20)   NULL,
            currency            NVARCHAR(8)    NULL,
            measurement_unit    NVARCHAR(10)   NULL,
            quantity            NVARCHAR(20)   NULL,
            CONSTRAINT PK_Goods_DocRefs PRIMARY KEY (id),
            INDEX IX_Goods_DocRefs (goods_id, document_code)
        )""",
     "TRUNCATE TABLE init.Goods_Doc_Refs",
     """INSERT INTO init.Goods_Doc_Refs
            (goods_id, consignment_reference, document_code, document_reference,
             document_status, document_part, document_reason, date_of_validity,
             issuing_authority, amount, currency, measurement_unit, quantity)
        SELECT g.goods_id, g.consignment_reference,
               j.document_code, j.document_reference, j.document_status,
               j.document_part, j.document_reason, j.date_of_validity,
               j.issuing_authority, j.amount, j.currency,
               j.measurement_unit, j.quantity
        FROM init.Goods_Detail_TSS g
        CROSS APPLY OPENJSON(g.document_references)
            WITH (
                document_code      NVARCHAR(10)  '$.document_code',
                document_reference NVARCHAR(100) '$.document_reference',
                document_status    NVARCHAR(5)   '$.document_status',
                document_part      NVARCHAR(5)   '$.document_part',
                document_reason    NVARCHAR(100) '$.document_reason',
                date_of_validity   NVARCHAR(25)  '$.date_of_validity',
                issuing_authority  NVARCHAR(100) '$.issuing_authority',
                amount             NVARCHAR(20)  '$.amount',
                currency           NVARCHAR(8)   '$.currency',
                measurement_unit   NVARCHAR(10)  '$.measurement_unit',
                quantity           NVARCHAR(20)  '$.quantity'
            ) j
        WHERE g.document_references IS NOT NULL
          AND g.document_references NOT IN ('[]','null','')""",
     "Goods_Detail_TSS.document_references"),

    ("Goods_Add_Info",
     """IF OBJECT_ID('init.Goods_Add_Info','U') IS NULL
        CREATE TABLE init.Goods_Add_Info (
            id                          INT IDENTITY(1,1) NOT NULL,
            goods_id                    NVARCHAR(32)   NOT NULL,
            consignment_reference       NVARCHAR(40)   NULL,
            additional_info_code        NVARCHAR(10)   NULL,
            additional_info_description NVARCHAR(255)  NULL,
            CONSTRAINT PK_Goods_AddInfo PRIMARY KEY (id),
            INDEX IX_Goods_AddInfo (goods_id)
        )""",
     "TRUNCATE TABLE init.Goods_Add_Info",
     """INSERT INTO init.Goods_Add_Info
            (goods_id, consignment_reference,
             additional_info_code, additional_info_description)
        SELECT g.goods_id, g.consignment_reference,
               j.additional_info_code, j.additional_info_description
        FROM init.Goods_Detail_TSS g
        CROSS APPLY OPENJSON(g.additional_information)
            WITH (
                additional_info_code        NVARCHAR(10)  '$.additional_info_code',
                additional_info_description NVARCHAR(255) '$.additional_info_description'
            ) j
        WHERE g.additional_information IS NOT NULL
          AND g.additional_information NOT IN ('[]','null','')""",
     "Goods_Detail_TSS.additional_information"),

    ("Goods_Prev_Docs",
     """IF OBJECT_ID('init.Goods_Prev_Docs','U') IS NULL
        CREATE TABLE init.Goods_Prev_Docs (
            id                       INT IDENTITY(1,1) NOT NULL,
            goods_id                 NVARCHAR(32)   NOT NULL,
            consignment_reference    NVARCHAR(40)   NULL,
            previous_document_ref    NVARCHAR(100)  NULL,
            previous_document_type   NVARCHAR(10)   NULL,
            previous_document_class  NVARCHAR(1)    NULL,
            previous_item_identifier NVARCHAR(10)   NULL,
            CONSTRAINT PK_Goods_PrevDocs PRIMARY KEY (id),
            INDEX IX_Goods_PrevDocs (goods_id)
        )""",
     "TRUNCATE TABLE init.Goods_Prev_Docs",
     """INSERT INTO init.Goods_Prev_Docs
            (goods_id, consignment_reference, previous_document_ref,
             previous_document_type, previous_document_class,
             previous_item_identifier)
        SELECT g.goods_id, g.consignment_reference,
               j.previous_document_ref, j.previous_document_type,
               j.previous_document_class, j.previous_item_identifier
        FROM init.Goods_Detail_TSS g
        CROSS APPLY OPENJSON(g.detail_previous_document)
            WITH (
                previous_document_ref      NVARCHAR(100) '$.previous_document_ref',
                previous_document_type     NVARCHAR(10)  '$.previous_document_type',
                previous_document_class    NVARCHAR(1)   '$.previous_document_class',
                previous_item_identifier   NVARCHAR(10)  '$.previous_item_identifier'
            ) j
        WHERE g.detail_previous_document IS NOT NULL
          AND g.detail_previous_document NOT IN ('[]','null','')""",
     "Goods_Detail_TSS.detail_previous_document"),

    ("Goods_Item_Add_Ded",
     """IF OBJECT_ID('init.Goods_Item_Add_Ded','U') IS NULL
        CREATE TABLE init.Goods_Item_Add_Ded (
            id                    INT IDENTITY(1,1) NOT NULL,
            goods_id              NVARCHAR(32)  NOT NULL,
            consignment_reference NVARCHAR(40)  NULL,
            item_add_ded_code     NVARCHAR(2)   NULL,
            item_add_ded_value    NVARCHAR(20)  NULL,
            CONSTRAINT PK_Goods_ItemAddDed PRIMARY KEY (id),
            INDEX IX_Goods_ItemAddDed (goods_id)
        )""",
     "TRUNCATE TABLE init.Goods_Item_Add_Ded",
     """INSERT INTO init.Goods_Item_Add_Ded
            (goods_id, consignment_reference, item_add_ded_code, item_add_ded_value)
        SELECT g.goods_id, g.consignment_reference,
               j.item_add_ded_code, j.item_add_ded_value
        FROM init.Goods_Detail_TSS g
        CROSS APPLY OPENJSON(g.item_add_ded)
            WITH (
                item_add_ded_code  NVARCHAR(2)  '$.item_add_ded_code',
                item_add_ded_value NVARCHAR(20) '$.item_add_ded_value'
            ) j
        WHERE g.item_add_ded IS NOT NULL
          AND g.item_add_ded NOT IN ('[]','null','')""",
     "Goods_Detail_TSS.item_add_ded"),

    ("Goods_Nat_Add_Codes",
     """IF OBJECT_ID('init.Goods_Nat_Add_Codes','U') IS NULL
        CREATE TABLE init.Goods_Nat_Add_Codes (
            id                       INT IDENTITY(1,1) NOT NULL,
            goods_id                 NVARCHAR(32)  NOT NULL,
            consignment_reference    NVARCHAR(40)  NULL,
            national_additional_code NVARCHAR(4)   NULL,
            CONSTRAINT PK_Goods_NatAddCodes PRIMARY KEY (id),
            INDEX IX_Goods_NatAddCodes (goods_id)
        )""",
     "TRUNCATE TABLE init.Goods_Nat_Add_Codes",
     """INSERT INTO init.Goods_Nat_Add_Codes
            (goods_id, consignment_reference, national_additional_code)
        SELECT g.goods_id, g.consignment_reference, j.national_additional_code
        FROM init.Goods_Detail_TSS g
        CROSS APPLY OPENJSON(g.national_additional_codes)
            WITH (
                national_additional_code NVARCHAR(4) '$.national_additional_code'
            ) j
        WHERE g.national_additional_codes IS NOT NULL
          AND g.national_additional_codes NOT IN ('[]','null','')""",
     "Goods_Detail_TSS.national_additional_codes"),

    ("Goods_Tax_Bases",
     """IF OBJECT_ID('init.Goods_Tax_Bases','U') IS NULL
        CREATE TABLE init.Goods_Tax_Bases (
            id                       INT IDENTITY(1,1) NOT NULL,
            goods_id                 NVARCHAR(32)  NOT NULL,
            consignment_reference    NVARCHAR(40)  NULL,
            tax_base_unit            NVARCHAR(4)   NULL,
            tax_base_quantity        NVARCHAR(16)  NULL,
            payable_tax_amount       NVARCHAR(9)   NULL,
            payable_tax_currency     NVARCHAR(3)   NULL,
            tax_type                 NVARCHAR(16)  NULL,
            CONSTRAINT PK_Goods_TaxBases PRIMARY KEY (id),
            INDEX IX_Goods_TaxBases (goods_id)
        )""",
     "TRUNCATE TABLE init.Goods_Tax_Bases",
     """INSERT INTO init.Goods_Tax_Bases
            (goods_id, consignment_reference, tax_base_unit, tax_base_quantity,
             payable_tax_amount, payable_tax_currency, tax_type)
        SELECT g.goods_id, g.consignment_reference,
               j.tax_base_unit, j.tax_base_quantity, j.payable_tax_amount,
               j.payable_tax_currency, j.tax_type
        FROM init.Goods_Detail_TSS g
        CROSS APPLY OPENJSON(g.tax_bases)
            WITH (
                tax_base_unit        NVARCHAR(4)  '$.tax_base_unit',
                tax_base_quantity    NVARCHAR(16) '$.tax_base_quantity',
                payable_tax_amount   NVARCHAR(9)  '$.payable_tax_amount',
                payable_tax_currency NVARCHAR(3)  '$.payable_tax_currency',
                tax_type             NVARCHAR(16) '$.tax_type'
            ) j
        WHERE g.tax_bases IS NOT NULL
          AND g.tax_bases NOT IN ('[]','null','')""",
     "Goods_Detail_TSS.tax_bases"),

    # ── SFD_TSS ────────────────────────────────────────────────────────────────

    ("SFD_Auth_Holders",
     """IF OBJECT_ID('init.SFD_Auth_Holders','U') IS NULL
        CREATE TABLE init.SFD_Auth_Holders (
            id              INT IDENTITY(1,1) NOT NULL,
            sfd_number      NVARCHAR(40)  NOT NULL,
            auth_role_id    NVARCHAR(17)  NULL,
            auth_role_type  NVARCHAR(5)   NULL,
            auth_type_code  NVARCHAR(5)   NULL,
            eori            NVARCHAR(20)  NULL,
            eori_unknown    NVARCHAR(50)  NULL,
            name            NVARCHAR(70)  NULL,
            street_and_number NVARCHAR(35) NULL,
            city            NVARCHAR(35)  NULL,
            postcode        NVARCHAR(9)   NULL,
            country         NVARCHAR(2)   NULL,
            phone_number    NVARCHAR(50)  NULL,
            CONSTRAINT PK_SFD_Auth PRIMARY KEY (id),
            INDEX IX_SFD_Auth_Ref (sfd_number)
        )""",
     "TRUNCATE TABLE init.SFD_Auth_Holders",
     """INSERT INTO init.SFD_Auth_Holders
            (sfd_number, auth_role_id, auth_role_type, auth_type_code,
             eori, eori_unknown, name, street_and_number, city, postcode,
             country, phone_number)
        SELECT s.sfd_number,
               j.auth_role_id, j.auth_role_type, j.auth_type_code,
               j.eori, j.eori_unknown, j.name, j.street_and_number,
               j.city, j.postcode, j.country, j.phone_number
        FROM init.SFD_TSS s
        CROSS APPLY OPENJSON(s.holder_of_authorisation)
            WITH (
                auth_role_id      NVARCHAR(17) '$.auth_role_id',
                auth_role_type    NVARCHAR(5)  '$.auth_role_type',
                auth_type_code    NVARCHAR(5)  '$.auth_type_code',
                eori              NVARCHAR(20) '$.eori',
                eori_unknown      NVARCHAR(50) '$.eori_unknown',
                name              NVARCHAR(70) '$.name',
                street_and_number NVARCHAR(35) '$.street_and_number',
                city              NVARCHAR(35) '$.city',
                postcode          NVARCHAR(9)  '$.postcode',
                country           NVARCHAR(2)  '$.country',
                phone_number      NVARCHAR(50) '$.phone_number'
            ) j
        WHERE s.holder_of_authorisation IS NOT NULL
          AND s.holder_of_authorisation NOT IN ('[]','null','')""",
     "SFD_TSS.holder_of_authorisation"),

    ("SFD_Prev_Docs",
     """IF OBJECT_ID('init.SFD_Prev_Docs','U') IS NULL
        CREATE TABLE init.SFD_Prev_Docs (
            id                      INT IDENTITY(1,1) NOT NULL,
            sfd_number              NVARCHAR(40)   NOT NULL,
            previous_document_ref   NVARCHAR(100)  NULL,
            previous_document_class NVARCHAR(1)    NULL,
            previous_document_type  NVARCHAR(10)   NULL,
            CONSTRAINT PK_SFD_PrevDocs PRIMARY KEY (id),
            INDEX IX_SFD_PrevDocs_Ref (sfd_number)
        )""",
     "TRUNCATE TABLE init.SFD_Prev_Docs",
     """INSERT INTO init.SFD_Prev_Docs
            (sfd_number, previous_document_ref,
             previous_document_class, previous_document_type)
        SELECT s.sfd_number,
               j.previous_document_ref, j.previous_document_class,
               j.previous_document_type
        FROM init.SFD_TSS s
        CROSS APPLY OPENJSON(s.header_previous_document)
            WITH (
                previous_document_ref   NVARCHAR(100) '$.previous_document_ref',
                previous_document_class NVARCHAR(1)   '$.previous_document_class',
                previous_document_type  NVARCHAR(10)  '$.previous_document_type'
            ) j
        WHERE s.header_previous_document IS NOT NULL
          AND s.header_previous_document NOT IN ('[]','null','')""",
     "SFD_TSS.header_previous_document"),

    # ── SDI_TSS ────────────────────────────────────────────────────────────────

    ("SDI_Duty_Totals",
     """IF OBJECT_ID('init.SDI_Duty_Totals','U') IS NULL
        CREATE TABLE init.SDI_Duty_Totals (
            id                  INT IDENTITY(1,1) NOT NULL,
            sup_dec_number      NVARCHAR(40)  NOT NULL,
            tot_number          NVARCHAR(40)  NULL,
            duty                DECIMAL(18,2) NULL,
            excise              DECIMAL(18,2) NULL,
            vat                 DECIMAL(18,2) NULL,
            total               DECIMAL(18,2) NULL,
            subsidy_total       DECIMAL(18,2) NULL,
            payment_reference   NVARCHAR(50)  NULL,
            hmrc_payment_ref    NVARCHAR(50)  NULL,
            state               NVARCHAR(20)  NULL,
            CONSTRAINT PK_SDI_DutyTotals PRIMARY KEY (id),
            INDEX IX_SDI_DutyTotals (sup_dec_number)
        )""",
     "TRUNCATE TABLE init.SDI_Duty_Totals",
     """INSERT INTO init.SDI_Duty_Totals
            (sup_dec_number, tot_number, duty, excise, vat, total,
             subsidy_total, payment_reference, hmrc_payment_ref, state)
        SELECT s.sup_dec_number,
               j.tot_number,
               TRY_CAST(j.duty          AS DECIMAL(18,2)),
               TRY_CAST(j.excise        AS DECIMAL(18,2)),
               TRY_CAST(j.vat           AS DECIMAL(18,2)),
               TRY_CAST(j.total         AS DECIMAL(18,2)),
               TRY_CAST(j.subsidy_total AS DECIMAL(18,2)),
               j.payment_reference, j.hmrc_payment_ref, j.state
        FROM init.SDI_TSS s
        CROSS APPLY OPENJSON(s.duty_totals)
            WITH (
                tot_number        NVARCHAR(40) '$.number',
                duty              NVARCHAR(20) '$.duty',
                excise            NVARCHAR(20) '$.excise',
                vat               NVARCHAR(20) '$.vat',
                total             NVARCHAR(20) '$.total',
                subsidy_total     NVARCHAR(20) '$.subsidy_total',
                payment_reference NVARCHAR(50) '$.payment_reference',
                hmrc_payment_ref  NVARCHAR(50) '$.hmrc_payment_ref',
                state             NVARCHAR(20) '$.state'
            ) j
        WHERE s.duty_totals IS NOT NULL
          AND s.duty_totals NOT IN ('[]','null','')""",
     "SDI_TSS.duty_totals"),

    ("SDI_Duty_Lines",
     """IF OBJECT_ID('init.SDI_Duty_Lines','U') IS NULL
        CREATE TABLE init.SDI_Duty_Lines (
            id                  INT IDENTITY(1,1) NOT NULL,
            sup_dec_number      NVARCHAR(40)   NOT NULL,
            duty_number         NVARCHAR(20)   NULL,
            duty_total_ref      NVARCHAR(40)   NULL,
            hmrc_payment_ref    NVARCHAR(50)   NULL,
            type_code           NVARCHAR(5)    NULL,
            tax_type            NVARCHAR(20)   NULL,
            payment_amount      DECIMAL(18,2)  NULL,
            state               NVARCHAR(20)   NULL,
            payment_reference   NVARCHAR(50)   NULL,
            response_id         NVARCHAR(20)   NULL,
            CONSTRAINT PK_SDI_DutyLines PRIMARY KEY (id),
            INDEX IX_SDI_DutyLines       (sup_dec_number),
            INDEX IX_SDI_DutyLines_Type  (type_code, tax_type)
        )""",
     "TRUNCATE TABLE init.SDI_Duty_Lines",
     """INSERT INTO init.SDI_Duty_Lines
            (sup_dec_number, duty_number, duty_total_ref, hmrc_payment_ref,
             type_code, tax_type, payment_amount, state, payment_reference,
             response_id)
        SELECT s.sup_dec_number,
               j.duty_number, j.duty_total, j.hmrc_payment_ref,
               j.type_code, j.tax_type,
               TRY_CAST(j.payment_amount AS DECIMAL(18,2)),
               j.state, j.payment_reference, j.response_id
        FROM init.SDI_TSS s
        CROSS APPLY OPENJSON(s.duty_lines)
            WITH (
                duty_number       NVARCHAR(20) '$.duty_number',
                duty_total        NVARCHAR(40) '$.duty_total',
                hmrc_payment_ref  NVARCHAR(50) '$.hmrc_payment_ref',
                type_code         NVARCHAR(5)  '$.type_code',
                tax_type          NVARCHAR(20) '$.tax_type',
                payment_amount    NVARCHAR(20) '$.payment_amount',
                state             NVARCHAR(20) '$.state',
                payment_reference NVARCHAR(50) '$.payment_reference',
                response_id       NVARCHAR(20) '$.response_id'
            ) j
        WHERE s.duty_lines IS NOT NULL
          AND s.duty_lines NOT IN ('[]','null','')""",
     "SDI_TSS.duty_lines"),

    ("SDI_Auth_Holders",
     """IF OBJECT_ID('init.SDI_Auth_Holders','U') IS NULL
        CREATE TABLE init.SDI_Auth_Holders (
            id                INT IDENTITY(1,1) NOT NULL,
            sup_dec_number    NVARCHAR(40)  NOT NULL,
            auth_role_id      NVARCHAR(17)  NULL,
            auth_role_type    NVARCHAR(5)   NULL,
            auth_type_code    NVARCHAR(5)   NULL,
            eori              NVARCHAR(20)  NULL,
            eori_unknown      NVARCHAR(50)  NULL,
            name              NVARCHAR(70)  NULL,
            street_and_number NVARCHAR(35)  NULL,
            city              NVARCHAR(35)  NULL,
            postcode          NVARCHAR(9)   NULL,
            country           NVARCHAR(2)   NULL,
            phone_number      NVARCHAR(50)  NULL,
            CONSTRAINT PK_SDI_Auth PRIMARY KEY (id),
            INDEX IX_SDI_Auth_Ref (sup_dec_number),
            INDEX IX_SDI_Auth_Code (auth_type_code)
        )""",
     "TRUNCATE TABLE init.SDI_Auth_Holders",
     """INSERT INTO init.SDI_Auth_Holders
            (sup_dec_number, auth_role_id, auth_role_type, auth_type_code,
             eori, eori_unknown, name, street_and_number, city, postcode,
             country, phone_number)
        SELECT s.sup_dec_number,
               j.auth_role_id, j.auth_role_type, j.auth_type_code,
               j.eori, j.eori_unknown, j.name, j.street_and_number,
               j.city, j.postcode, j.country, j.phone_number
        FROM init.SDI_TSS s
        CROSS APPLY OPENJSON(s.holder_of_authorisation)
            WITH (
                auth_role_id      NVARCHAR(17) '$.auth_role_id',
                auth_role_type    NVARCHAR(5)  '$.auth_role_type',
                auth_type_code    NVARCHAR(5)  '$.auth_type_code',
                eori              NVARCHAR(20) '$.eori',
                eori_unknown      NVARCHAR(50) '$.eori_unknown',
                name              NVARCHAR(70) '$.name',
                street_and_number NVARCHAR(35) '$.street_and_number',
                city              NVARCHAR(35) '$.city',
                postcode          NVARCHAR(9)  '$.postcode',
                country           NVARCHAR(2)  '$.country',
                phone_number      NVARCHAR(50) '$.phone_number'
            ) j
        WHERE s.holder_of_authorisation IS NOT NULL
          AND s.holder_of_authorisation NOT IN ('[]','null','')""",
     "SDI_TSS.holder_of_authorisation"),

    ("SDI_Prev_Docs",
     """IF OBJECT_ID('init.SDI_Prev_Docs','U') IS NULL
        CREATE TABLE init.SDI_Prev_Docs (
            id                      INT IDENTITY(1,1) NOT NULL,
            sup_dec_number          NVARCHAR(40)   NOT NULL,
            previous_document_ref   NVARCHAR(100)  NULL,
            previous_document_class NVARCHAR(1)    NULL,
            previous_document_type  NVARCHAR(10)   NULL,
            CONSTRAINT PK_SDI_PrevDocs PRIMARY KEY (id),
            INDEX IX_SDI_PrevDocs (sup_dec_number),
            INDEX IX_SDI_PrevDocs_Type (previous_document_type)
        )""",
     "TRUNCATE TABLE init.SDI_Prev_Docs",
     """INSERT INTO init.SDI_Prev_Docs
            (sup_dec_number, previous_document_ref,
             previous_document_class, previous_document_type)
        SELECT s.sup_dec_number,
               j.previous_document_ref, j.previous_document_class,
               j.previous_document_type
        FROM init.SDI_TSS s
        CROSS APPLY OPENJSON(s.header_previous_document)
            WITH (
                previous_document_ref   NVARCHAR(100) '$.previous_document_ref',
                previous_document_class NVARCHAR(1)   '$.previous_document_class',
                previous_document_type  NVARCHAR(10)  '$.previous_document_type'
            ) j
        WHERE s.header_previous_document IS NOT NULL
          AND s.header_previous_document NOT IN ('[]','null','')""",
     "SDI_TSS.header_previous_document"),

    ("SDI_Adds_Deds",
     """IF OBJECT_ID('init.SDI_Adds_Deds','U') IS NULL
        CREATE TABLE init.SDI_Adds_Deds (
            id                       INT IDENTITY(1,1) NOT NULL,
            sup_dec_number           NVARCHAR(40)  NOT NULL,
            addition_deduction_code  NVARCHAR(2)   NULL,
            addition_deduction_value DECIMAL(18,2) NULL,
            CONSTRAINT PK_SDI_AddsDeds PRIMARY KEY (id),
            INDEX IX_SDI_AddsDeds (sup_dec_number)
        )""",
     "TRUNCATE TABLE init.SDI_Adds_Deds",
     """INSERT INTO init.SDI_Adds_Deds
            (sup_dec_number, addition_deduction_code, addition_deduction_value)
        SELECT s.sup_dec_number,
               j.addition_deduction_code,
               TRY_CAST(j.addition_deduction_value AS DECIMAL(18,2))
        FROM init.SDI_TSS s
        CROSS APPLY OPENJSON(s.header_additions_deductions)
            WITH (
                addition_deduction_code  NVARCHAR(2)  '$.addition_deduction_code',
                addition_deduction_value NVARCHAR(20) '$.addition_deduction_value'
            ) j
        WHERE s.header_additions_deductions IS NOT NULL
          AND s.header_additions_deductions NOT IN ('[]','null','')""",
     "SDI_TSS.header_additions_deductions"),
]


# ══════════════════════════════════════════════════════════════════════════════
#  MAIN
# ══════════════════════════════════════════════════════════════════════════════

def main():
    run_ts = datetime.now(timezone.utc)

    if not Path(CONFIG_PATH).exists():
        console.print(f"[red]✗ config.ini not found[/red]"); sys.exit(1)

    cfg = configparser.ConfigParser()
    cfg.read(CONFIG_PATH)
    db  = _strip(cfg["database_server"]["database"])
    srv = _strip(cfg["database_server"]["server"])

    console.print(Panel(
        f"[bold cyan]Synovia Flow[/bold cyan]  ·  init Schema — Nested JSON Deserialisation\n"
        f"[bold white]18 child tables created in init schema  ·  "
        f"Parent rows untouched[/bold white]\n"
        f"[dim]{__module__} v{__version__}  ·  "
        f"{run_ts.strftime('%Y-%m-%d %H:%M:%S')} UTC[/dim]\n\n"
        f"  DB   [cyan]{srv} → {db}[/cyan]\n"
        f"  Mode [cyan]TRUNCATE + OPENJSON INSERT (idempotent)[/cyan]",
        border_style="cyan", expand=False,
    ))

    conn = get_conn(cfg)
    console.print(f"[green]✓[/green] Connected\n")

    summary = []

    for child_table, ddl, trunc, insert, source_note in CHILD_TABLES:

        # ── DDL ────────────────────────────────────────────────────────────────
        rc, ms, err = run(conn, ddl, child_table)
        if err:
            console.print(f"  [red]✗ DDL {child_table}:[/red] {err[:100]}")
            summary.append((child_table, source_note, -1, "DDL ERROR"))
            continue

        # ── Truncate ───────────────────────────────────────────────────────────
        run(conn, trunc, child_table)

        # ── Insert via OPENJSON ────────────────────────────────────────────────
        rc, ms, err = run(conn, insert, child_table)
        if err:
            console.print(
                f"  [red]✗[/red] [bold]{child_table}[/bold]  "
                f"[dim]{err[:120]}[/dim]"
            )
            summary.append((child_table, source_note, -1, f"ERR: {err[:60]}"))
        else:
            # Get actual row count
            try:
                actual = row_count(conn, "init", child_table)
            except Exception:
                actual = rc

            colour = "green" if actual > 0 else "yellow"
            note   = "" if actual > 0 else " ⚠ 0 rows — JSON field empty in source"
            console.print(
                f"  [green]✓[/green] [bold cyan]{child_table}[/bold cyan]  "
                f"[{colour}]{actual:,} rows[/{colour}]  "
                f"[dim]{ms:.0f}ms  ←  {source_note}[/dim]{note}"
            )
            summary.append((child_table, source_note, actual, "OK"))

    # ── Final summary ─────────────────────────────────────────────────────────
    elapsed = (datetime.now(timezone.utc) - run_ts).total_seconds()
    console.print()

    tbl = Table(
        title="init Schema — Deserialised Child Tables",
        box=box.SIMPLE_HEAVY,
    )
    tbl.add_column("Child Table",   style="cyan",  no_wrap=True)
    tbl.add_column("Source JSON Column",   style="dim",   no_wrap=True)
    tbl.add_column("Rows",          style="white", justify="right")
    tbl.add_column("Status",        justify="center")

    total = 0
    for child, source, rc, status in summary:
        colour  = "green" if status == "OK" and rc > 0 else \
                  "yellow" if status == "OK" and rc == 0 else "red"
        total  += max(rc, 0)
        status_str = (f"[green]✓ {rc:,}[/green]" if rc > 0 else
                      f"[yellow]⚠ empty[/yellow]" if rc == 0 else
                      f"[red]✗ error[/red]")
        tbl.add_row(f"init.{child}", source, f"{max(rc,0):,}", status_str)

    console.print(tbl)
    console.print(Panel(
        f"[green]✓  Deserialisation complete[/green]  ·  {elapsed:.1f}s\n\n"
        f"  [bold]18[/bold] child tables in [bold cyan]init[/bold cyan] schema\n"
        f"  [bold]{total:,}[/bold] total rows deserialised\n"
        f"  Parent JSON columns [bold]untouched[/bold]\n\n"
        f"[dim]Re-run at any time — all tables TRUNCATE before re-insert[/dim]\n\n"
        f"[dim]Numeric fields (duty_totals, duty_lines, SDI_Adds_Deds):[/dim]\n"
        f"[dim]  Stored as DECIMAL(18,2) via TRY_CAST — invalid values → NULL[/dim]",
        border_style="green", expand=False,
    ))
    conn.close()


if __name__ == "__main__":
    main()
