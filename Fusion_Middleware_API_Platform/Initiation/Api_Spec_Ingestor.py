
#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Fusion Integration Platform — API Spec Ingester  v1.0.0
========================================================

Watches an incoming folder for API specification files, detects the format,
normalises to OpenAPI 3.0 JSON, and inserts the full spec catalogue into
Fusion_Integration_Platform.[CFG.ApiSpecCatalogue] and related tables.

Can also build a spec from live API probing when no spec file is available.

Supported input formats
-----------------------
  OpenAPI 3.0 / 3.1  (JSON or YAML)
  Swagger 2.0         (JSON or YAML)
  Postman Collection  v2.0 / v2.1
  RAML 1.0            (YAML)
  Live Probe          (constructs spec by calling the API directly)

Usage
-----
  # Watch a folder (blocking)
  python ApiSpecIngester.py --watch D:\\Incoming\\ApiSpecs --app SMR

  # Process a single file
  python ApiSpecIngester.py --file D:\\Incoming\\SmartRoutes.json --app SMR

  # Build from live API probe (no spec file needed)
  python ApiSpecIngester.py --probe --app SMR --env PRD --principal PLE

  # Promote all spec endpoints to live CFG.Endpoints
  python ApiSpecIngester.py --promote --spec-id 1

Config
------
  DB:   Fusion_Integration_Platform on futureworks-sdi-db.database.windows.net
  INI:  D:\\Configuration\\Fusion.ini  [database] section

"""
from __future__ import annotations

import abc
import argparse
import configparser
import hashlib
import json
import logging
import os
import re
import sys
import time
import urllib.request
import urllib.error
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import pyodbc

try:
    import yaml
    YAML_OK = True
except ImportError:
    YAML_OK = False

# =============================================================================
#  CONFIG
# =============================================================================

INI_PATH     = r"D:\Configuration\Fusion.ini"
TARGET_DB    = "Fusion_Integration_Platform"
WATCH_SLEEP  = 5   # seconds between folder scans
SPEC_INBOX   = Path(r"D:\Incoming\ApiSpecs")
SPEC_DONE    = SPEC_INBOX / "_processed"
SPEC_ERROR   = SPEC_INBOX / "_error"

LOG_FORMAT   = "%(asctime)s | %(levelname)-7s | %(message)s"
APP_VERSION  = "1.0.0"


# =============================================================================
#  DATA CLASSES
# =============================================================================

@dataclass
class NormalisedEndpoint:
    method:           str
    path:             str
    operation_id:     Optional[str]
    endpoint_code:    str
    summary:          Optional[str]
    description:      Optional[str]
    tags:             list[str]
    requires_auth:    bool
    is_paginated:     bool
    consumed_types:   str
    produced_types:   str
    response_wrap_key: Optional[str]
    ref_json_path:    Optional[str]
    parameters:       list[dict]
    responses:        list[dict]
    spec_fragment:    dict


@dataclass
class NormalisedSchema:
    name:         str
    schema_ref:   Optional[str]
    schema_type:  Optional[str]
    description:  Optional[str]
    schema_json:  dict
    example:      Optional[dict]
    used_request: bool
    used_response: bool


@dataclass
class NormalisedSpec:
    app_code:         str
    spec_code:        str
    title:            str
    version:          str
    source_format:    str
    base_url:         str
    contact_email:    Optional[str]
    license_name:     Optional[str]
    external_docs_url: Optional[str]
    endpoints:        list[NormalisedEndpoint]
    schemas:          list[NormalisedSchema]
    raw_text:         str
    normalised_json:  dict   # always OpenAPI 3.0 dict
    ingest_source:    str
    ingest_path:      str


# =============================================================================
#  DATABASE
# =============================================================================

class Database:
    def __init__(self):
        ini = configparser.ConfigParser()
        ini.read(INI_PATH, encoding="utf-8")
        db = ini["database"]
        g  = lambda k, d="": db.get(k, d).strip().strip('"').strip("'")
        conn_str = (
            f"DRIVER={{{g('driver','ODBC Driver 17 for SQL Server')}}};"
            f"SERVER={g('server')};DATABASE={TARGET_DB};"
            f"UID={g('user')};PWD={g('password')};"
            "Encrypt=yes;TrustServerCertificate=no;Connection Timeout=30;"
        )
        self._conn = pyodbc.connect(conn_str, autocommit=False)
        logging.info("DB connected: %s / %s", g('server'), TARGET_DB)

    @property
    def conn(self): return self._conn

    def execute(self, sql, params=()):
        self._conn.cursor().execute(sql, params)

    def execute_scalar(self, sql, params=()):
        cur = self._conn.cursor()
        cur.execute(sql, params)
        row = cur.fetchone()
        return row[0] if row else None

    def commit(self): self._conn.commit()
    def rollback(self): self._conn.rollback()

    def get_credential(self, app_code: str, env_code: str,
                       principal_code: Optional[str] = None) -> Optional[dict]:
        where = "AppCode=? AND EnvCode=? AND Active=1"
        params: list = [app_code, env_code]
        if principal_code:
            where += " AND PrincipalCode=?"
            params.append(principal_code)
        cur = self._conn.cursor()
        cur.execute(
            f"SELECT TOP 1 PrincipalCode,Username,Password,ApiKey,"
            f"ClientId,ClientSecret,TokenUrl,ActAs,ActAsCustomer "
            f"FROM CFG.Credentials WHERE {where}",
            params)
        row = cur.fetchone()
        if not row: return None
        return dict(zip(
            ["principal","username","password","api_key",
             "client_id","client_secret","token_url","act_as","act_as_customer"],
            row))

    def get_base_url(self, app_code: str, env_code: str) -> Optional[str]:
        return self.execute_scalar(
            "SELECT BaseUrl FROM CFG.Environments WHERE AppCode=? AND EnvCode=?",
            (app_code, env_code))


# =============================================================================
#  BASE SPEC PARSER  (abstract)
# =============================================================================

class BaseSpecParser(abc.ABC):
    """Abstract base for all spec format parsers."""

    @abc.abstractmethod
    def can_parse(self, data: Any, raw_text: str) -> bool:
        """Return True if this parser handles the given data."""

    @abc.abstractmethod
    def source_format(self) -> str:
        """Return the SourceFormat string for CFG.ApiSpecCatalogue."""

    @abc.abstractmethod
    def to_openapi3(self, data: Any, app_code: str,
                    base_url: str) -> tuple[dict, NormalisedSpec]:
        """
        Convert parsed data to NormalisedSpec.
        Returns (openapi3_dict, NormalisedSpec).
        """

    # ── Shared helpers ────────────────────────────────────────────────────────

    @staticmethod
    def _endpoint_code(method: str, path: str) -> str:
        """Generate a normalised code from HTTP method + path."""
        clean = re.sub(r'\{[^}]+\}', 'BY_ID', path)
        parts = [p for p in clean.split('/') if p]
        code  = '_'.join([method.upper()] + [p.upper() for p in parts[-3:]])
        code  = re.sub(r'[^A-Z0-9_]', '_', code)
        return re.sub(r'_+', '_', code).strip('_')

    @staticmethod
    def _extract_params(op: dict, path_params: list[dict]) -> list[dict]:
        """Merge path-level and operation-level parameters."""
        merged = {p.get('name'): p for p in path_params}
        for p in op.get('parameters', []):
            merged[p.get('name')] = p
        return list(merged.values())

    @staticmethod
    def _extract_responses(op: dict) -> list[dict]:
        out = []
        for status, resp in (op.get('responses') or {}).items():
            content  = resp.get('content', {})
            ctype    = next(iter(content), None)
            schema   = (content.get(ctype) or {}).get('schema', {}) if ctype else {}
            example  = (content.get(ctype) or {}).get('example') if ctype else None
            out.append({
                'status':      str(status),
                'description': resp.get('description'),
                'content_type': ctype,
                'schema_ref':  schema.get('$ref'),
                'example':     json.dumps(example) if example else None,
            })
        return out

    @staticmethod
    def _schema_ref_name(ref: str) -> Optional[str]:
        if ref and '#/components/schemas/' in ref:
            return ref.split('/')[-1]
        if ref and '#/definitions/' in ref:
            return ref.split('/')[-1]
        return None

    @staticmethod
    def _infer_response_key(op: dict) -> Optional[str]:
        """Try to identify the JSON key that wraps the response payload."""
        for status, resp in (op.get('responses') or {}).items():
            if str(status).startswith('2'):
                for _, media in (resp.get('content') or {}).items():
                    schema = media.get('schema', {})
                    props  = schema.get('properties', {})
                    if len(props) == 1:
                        return next(iter(props))
                    if 'items' in schema and schema.get('type') == 'array':
                        return None
        return None

    @staticmethod
    def _param_to_dict(p: dict) -> dict:
        schema = p.get('schema', {})
        return {
            'name':          p.get('name'),
            'location':      p.get('in'),
            'data_type':     schema.get('type'),
            'data_format':   schema.get('format'),
            'required':      p.get('required', False),
            'nullable':      schema.get('nullable', True),
            'default':       schema.get('default'),
            'enum':          json.dumps(schema.get('enum')) if schema.get('enum') else None,
            'pattern':       schema.get('pattern'),
            'min_length':    schema.get('minLength'),
            'max_length':    schema.get('maxLength'),
            'minimum':       schema.get('minimum'),
            'maximum':       schema.get('maximum'),
            'description':   p.get('description'),
            'example':       str(p.get('example', '')) if p.get('example') is not None else None,
            'schema_ref':    schema.get('$ref'),
            'schema_json':   json.dumps(schema) if schema else None,
        }


# =============================================================================
#  OPENAPI 3.x PARSER
# =============================================================================

class OpenApi3Parser(BaseSpecParser):

    def can_parse(self, data: Any, raw_text: str) -> bool:
        if not isinstance(data, dict): return False
        ver = str(data.get('openapi', ''))
        return ver.startswith('3.')

    def source_format(self) -> str:
        return 'OPENAPI_3'

    def to_openapi3(self, data: dict, app_code: str,
                    base_url: str) -> tuple[dict, NormalisedSpec]:
        info    = data.get('info', {})
        servers = data.get('servers', [])
        sv_url  = servers[0].get('url', base_url) if servers else base_url

        endpoints = []
        schemas   = []

        # Extract endpoints
        for path, path_item in (data.get('paths') or {}).items():
            path_params = path_item.get('parameters', [])
            for method in ('get','post','put','patch','delete','head','options'):
                op = path_item.get(method)
                if not op or op.get('x-internal'): continue

                params    = self._extract_params(op, path_params)
                responses = self._extract_responses(op)
                tags      = op.get('tags', [])
                consumes  = list((op.get('requestBody', {})
                                  .get('content', {'application/json': {}}).keys()))
                produces  = list(set(
                    ct for r in (op.get('responses') or {}).values()
                    for ct in (r.get('content') or {}).keys()))

                # Detect pagination
                param_names = [p.get('name','').lower() for p in params]
                is_paged = any(p in param_names
                               for p in ('page','page_info','limit','offset','per_page'))

                ep = NormalisedEndpoint(
                    method=method.upper(),
                    path=path,
                    operation_id=op.get('operationId'),
                    endpoint_code=op.get('operationId') or self._endpoint_code(method, path),
                    summary=op.get('summary'),
                    description=op.get('description'),
                    tags=tags,
                    requires_auth=bool(op.get('security', data.get('security'))),
                    is_paginated=is_paged,
                    consumed_types=','.join(consumes),
                    produced_types=','.join(produces),
                    response_wrap_key=self._infer_response_key(op),
                    ref_json_path=None,
                    parameters=[self._param_to_dict(p) for p in params],
                    responses=responses,
                    spec_fragment=op,
                )
                endpoints.append(ep)

        # Extract schemas from components
        for name, schema in (data.get('components', {})
                             .get('schemas', {}) or {}).items():
            used_req = any(
                self._schema_ref_name(
                    (op.get('requestBody', {})
                     .get('content', {})
                     .get('application/json', {})
                     .get('schema', {}) or {}).get('$ref','')) == name
                for _, pi in (data.get('paths') or {}).items()
                for m in ('get','post','put','patch','delete')
                for op in [pi.get(m) or {}])
            schemas.append(NormalisedSchema(
                name=name,
                schema_ref=f'#/components/schemas/{name}',
                schema_type=schema.get('type'),
                description=schema.get('description'),
                schema_json=schema,
                example=schema.get('example'),
                used_request=used_req,
                used_response=True,
            ))

        spec = NormalisedSpec(
            app_code=app_code,
            spec_code=f"{app_code}_V{info.get('version','1').replace('.','_')}",
            title=info.get('title', app_code),
            version=info.get('version', '1.0'),
            source_format='OPENAPI_3',
            base_url=sv_url,
            contact_email=(info.get('contact') or {}).get('email'),
            license_name=(info.get('license') or {}).get('name'),
            external_docs_url=(data.get('externalDocs') or {}).get('url'),
            endpoints=endpoints,
            schemas=schemas,
            raw_text='',
            normalised_json=data,
            ingest_source='',
            ingest_path='',
        )
        return data, spec


# =============================================================================
#  SWAGGER 2.0 PARSER  (converts to OpenAPI 3.0)
# =============================================================================

class Swagger2Parser(BaseSpecParser):

    def can_parse(self, data: Any, raw_text: str) -> bool:
        if not isinstance(data, dict): return False
        return str(data.get('swagger', '')).startswith('2.')

    def source_format(self) -> str:
        return 'OPENAPI_2'

    def to_openapi3(self, data: dict, app_code: str,
                    base_url: str) -> tuple[dict, NormalisedSpec]:
        """Convert Swagger 2.0 to OpenAPI 3.0 dict, then delegate."""
        host     = data.get('host', '')
        schemes  = data.get('schemes', ['https'])
        base_path = data.get('basePath', '/')
        sv_url   = f"{schemes[0]}://{host}{base_path}" if host else base_url

        oa3: dict = {
            'openapi': '3.0.3',
            'info':    data.get('info', {}),
            'servers': [{'url': sv_url}],
            'paths':   {},
            'components': {'schemas': data.get('definitions', {}), 'securitySchemes': {}},
        }

        # Convert securityDefinitions
        for name, sec in (data.get('securityDefinitions') or {}).items():
            if sec.get('type') == 'basic':
                oa3['components']['securitySchemes'][name] = {'type': 'http', 'scheme': 'basic'}
            elif sec.get('type') == 'apiKey':
                oa3['components']['securitySchemes'][name] = {
                    'type': 'apiKey', 'in': sec.get('in'), 'name': sec.get('name')}

        # Convert paths
        for path, path_item in (data.get('paths') or {}).items():
            oa3['paths'][path] = {}
            for method, op in path_item.items():
                if method == 'parameters' or not isinstance(op, dict):
                    oa3['paths'][path][method] = op
                    continue
                oa3_op: dict = {k: v for k, v in op.items()
                                if k not in ('consumes','produces','parameters','responses')}
                # Parameters
                oa3_op['parameters'] = []
                for p in (op.get('parameters') or []):
                    if p.get('in') == 'body':
                        oa3_op['requestBody'] = {
                            'content': {
                                'application/json': {'schema': p.get('schema', {})}
                            },
                            'required': p.get('required', False)
                        }
                    else:
                        oa3_op['parameters'].append(p)
                # Responses
                oa3_op['responses'] = {}
                for status, resp in (op.get('responses') or {}).items():
                    schema = resp.get('schema')
                    oa3_op['responses'][str(status)] = {
                        'description': resp.get('description',''),
                        'content': {
                            'application/json': {'schema': schema}
                        } if schema else {}
                    }
                oa3['paths'][path][method] = oa3_op

        return OpenApi3Parser().to_openapi3(oa3, app_code, base_url)


# =============================================================================
#  POSTMAN COLLECTION PARSER
# =============================================================================

class PostmanParser(BaseSpecParser):

    def can_parse(self, data: Any, raw_text: str) -> bool:
        if not isinstance(data, dict): return False
        return 'info' in data and 'item' in data and '_postman_id' in (data.get('info') or {})

    def source_format(self) -> str:
        return 'POSTMAN'

    def to_openapi3(self, data: dict, app_code: str,
                    base_url: str) -> tuple[dict, NormalisedSpec]:
        info  = data.get('info', {})
        paths: dict = {}

        def walk(items, prefix=''):
            for item in items:
                if 'item' in item:
                    walk(item['item'], prefix + '/' + re.sub(r'[^a-z0-9]','',
                                                              item.get('name','').lower()))
                    continue
                req = item.get('request', {})
                if not req: continue
                method = req.get('method','GET').lower()
                url    = req.get('url', {})
                if isinstance(url, str):
                    path_str = '/' + '/'.join(url.split('/')[3:]).split('?')[0]
                else:
                    path_parts = url.get('path', [])
                    path_str   = '/' + '/'.join(
                        f"{{{p[1:]}}}" if p.startswith(':') else p
                        for p in path_parts)
                path_str = path_str or '/'
                paths.setdefault(path_str, {})[method] = {
                    'summary':     item.get('name'),
                    'description': (item.get('request') or {}).get('description'),
                    'parameters':  [
                        {'in': 'query', 'name': q.get('key'), 'schema': {'type':'string'},
                         'description': q.get('description')}
                        for q in (url.get('query') or []) if isinstance(url, dict)
                    ],
                    'responses':   {'200': {'description': 'OK'}}
                }

        walk(data.get('item', []))
        oa3 = {
            'openapi': '3.0.3',
            'info':    {'title': info.get('name', app_code), 'version': '1.0.0'},
            'servers': [{'url': base_url}],
            'paths':   paths,
            'components': {'schemas': {}}
        }
        return OpenApi3Parser().to_openapi3(oa3, app_code, base_url)


# =============================================================================
#  LIVE PROBE PARSER  — builds spec by calling the API
# =============================================================================

class LiveProbeParser(BaseSpecParser):
    """
    Constructs an OpenAPI 3.0 spec by making real API calls and
    introspecting the response shapes.  Used when no spec file is available.
    """

    PROBE_ENDPOINTS = [
        ('GET',  '/orders',    {'limit': 2}),
        ('GET',  '/routes',    {'limit': 2}),
        ('GET',  '/customers', {'limit': 2}),
        ('GET',  '/vehicles',  {'limit': 2}),
        ('GET',  '/plans',     {'limit': 2}),
        ('GET',  '/depots',    {}),
        ('GET',  '/zone-groups', {}),
    ]

    def __init__(self, base_url: str, api_key: str):
        self._base = base_url.rstrip('/')
        self._key  = api_key

    def can_parse(self, data: Any, raw_text: str) -> bool:
        return False  # Only used explicitly via build_from_probe()

    def source_format(self) -> str:
        return 'LIVE_PROBE'

    def _call(self, method: str, path: str, params: dict) -> Optional[dict]:
        qs = ('?' + '&'.join(f"{k}={v}" for k, v in params.items())) if params else ''
        url = self._base + path + qs
        try:
            req = urllib.request.Request(url, method=method, headers={
                'x-access-key': self._key, 'Accept': 'application/json'})
            with urllib.request.urlopen(req, timeout=15) as r:
                return json.loads(r.read())
        except Exception as e:
            logging.warning("Probe %s %s: %s", method, path, e)
            return None

    @staticmethod
    def _infer_schema(obj: Any, name: str = 'Schema') -> dict:
        """Recursively infer JSON Schema from a Python value."""
        if obj is None:       return {'type': 'string', 'nullable': True}
        if isinstance(obj, bool):   return {'type': 'boolean'}
        if isinstance(obj, int):    return {'type': 'integer'}
        if isinstance(obj, float):  return {'type': 'number'}
        if isinstance(obj, str):
            # Detect common formats
            if re.match(r'\d{4}-\d{2}-\d{2}T', obj):
                return {'type': 'string', 'format': 'date-time'}
            if re.match(r'\d{4}-\d{2}-\d{2}$', obj):
                return {'type': 'string', 'format': 'date'}
            return {'type': 'string'}
        if isinstance(obj, list):
            items = LiveProbeParser._infer_schema(obj[0]) if obj else {}
            return {'type': 'array', 'items': items}
        if isinstance(obj, dict):
            return {
                'type': 'object',
                'properties': {
                    k: LiveProbeParser._infer_schema(v, k)
                    for k, v in obj.items()
                }
            }
        return {'type': 'string'}

    def build_spec(self, app_code: str, title: str = 'SmartRoutes API') -> tuple[dict, NormalisedSpec]:
        logging.info("  Live probe: %s %s", app_code, self._base)
        schemas: dict  = {}
        paths:   dict  = {}

        for method, path, params in self.PROBE_ENDPOINTS:
            resp = self._call(method, path, params)
            if not resp: continue

            # The top-level key is the entity name (orders, routes, etc.)
            entity_key = next(
                (k for k, v in resp.items() if isinstance(v, list)), None)

            # Build schema from first item
            schema_name = None
            if entity_key and resp[entity_key]:
                item        = resp[entity_key][0]
                schema_name = entity_key.rstrip('s').capitalize()
                schemas[schema_name] = {
                    **self._infer_schema(item, schema_name),
                    'x-probe-sample': item
                }

            # Build query params from known pagination keys
            probe_params = [
                {'in': 'query', 'name': 'limit',     'schema': {'type': 'integer'},
                 'description': 'Maximum results per page'},
                {'in': 'query', 'name': 'page_info', 'schema': {'type': 'string'},
                 'description': 'Pagination cursor'},
            ]

            response_schema = ({'$ref': f'#/components/schemas/{schema_name}'}
                               if schema_name else {})

            paths[path] = {
                method.lower(): {
                    'operationId': self._endpoint_code(method, path),
                    'summary':     f'List {entity_key or path.strip("/")}',
                    'tags':        [entity_key or path.strip('/').split('/')[0]],
                    'parameters':  probe_params,
                    'security':    [{'apiKey': []}],
                    'responses':   {
                        '200': {
                            'description': 'Success',
                            'content': {
                                'application/json': {
                                    'schema': {
                                        'type': 'object',
                                        'properties': {
                                            entity_key: {
                                                'type': 'array',
                                                'items': response_schema
                                            }
                                        } if entity_key else {'type': 'object'}
                                    }
                                }
                            }
                        },
                        '401': {'description': 'Unauthorised'},
                        '429': {'description': 'Rate limit exceeded'}
                    }
                }
            }

        oa3 = {
            'openapi': '3.0.3',
            'info': {'title': title, 'version': '2.0', 'description':
                     'Auto-generated by Fusion ApiSpecIngester via live probing.'},
            'servers': [{'url': self._base, 'description': 'Live API'}],
            'components': {
                'schemas': schemas,
                'securitySchemes': {
                    'apiKey': {
                        'type': 'apiKey',
                        'in': 'header',
                        'name': 'x-access-key'
                    }
                }
            },
            'security': [{'apiKey': []}],
            'paths': paths
        }

        return OpenApi3Parser().to_openapi3(oa3, app_code, self._base)


# =============================================================================
#  API SPEC INGESTER  — orchestrates everything
# =============================================================================

class ApiSpecIngester:
    """
    Main entry point.  Detects format, parses, normalises, and persists.
    """

    PARSERS: list[BaseSpecParser] = [
        OpenApi3Parser(),
        Swagger2Parser(),
        PostmanParser(),
    ]

    def __init__(self, db: Database):
        self._db = db

    # ── Public API ────────────────────────────────────────────────────────────

    def process_file(self, file_path: Path, app_code: str,
                     ingest_source: str = 'FOLDER_WATCH') -> int:
        """Parse a spec file and persist. Returns SpecId."""
        logging.info("Processing: %s", file_path.name)
        raw_text = file_path.read_text(encoding='utf-8', errors='replace')
        data     = self._load_data(raw_text, file_path.suffix)
        parser   = self._detect_parser(data, raw_text)
        base_url = self._db.get_base_url(app_code, 'PRD') or ''
        _, spec  = parser.to_openapi3(data, app_code, base_url)
        spec.raw_text     = raw_text
        spec.ingest_source = ingest_source
        spec.ingest_path  = str(file_path)
        return self._persist(spec)

    def build_from_probe(self, app_code: str, env_code: str,
                         principal_code: Optional[str] = None) -> int:
        """Probe live API and construct spec. Returns SpecId."""
        cred     = self._db.get_credential(app_code, env_code, principal_code)
        base_url = self._db.get_base_url(app_code, env_code) or ''
        if not cred:
            raise ValueError(f"No credentials for {app_code}/{env_code}")

        api_key = cred.get('api_key') or ''
        logging.info("Building spec from live probe: %s %s", app_code, base_url)

        prober   = LiveProbeParser(base_url, api_key)
        _, spec  = prober.build_spec(app_code)
        spec.raw_text      = json.dumps(spec.normalised_json, indent=2)
        spec.ingest_source = 'LIVE_PROBE'
        spec.ingest_path   = base_url
        return self._persist(spec)

    def promote_endpoints(self, spec_id: int) -> int:
        """
        Promote CFG.ApiSpecEndpoints → CFG.Endpoints for live execution.
        Returns count of promoted endpoints.
        """
        cur = self._db.conn.cursor()
        cur.execute(
            "SELECT SpecEndpointId, AppCode, EndpointCode, HttpMethod, "
            "Path, Summary, IsPaginated, ResponseWrapKey, RefJsonPath "
            "FROM CFG.ApiSpecEndpoints WHERE SpecId=? AND PromotedEndpointId IS NULL",
            spec_id)
        rows = cur.fetchall()
        count = 0
        for r in rows:
            (sep_id, app, code, method, path,
             summary, paged, wrap_key, ref_path) = r
            # Insert to CFG.Endpoints if not already present
            ep_id = self._db.execute_scalar(
                "SELECT EndpointId FROM CFG.Endpoints "
                "WHERE AppCode=? AND EndpointCode=?", (app, code))
            if not ep_id:
                ep_id = self._db.execute_scalar(
                    "INSERT INTO CFG.Endpoints "
                    "(AppCode, EndpointCode, HttpMethod, PathTemplate, Description, "
                    "IsPaginated, ResponseKey, RefJsonPath, RequiresAuth, Active) "
                    "OUTPUT INSERTED.EndpointId "
                    "VALUES (?,?,?,?,?,?,?,?,1,1)",
                    (app, code, method, path, summary,
                     1 if paged else 0, wrap_key, ref_path))
            # Mark as promoted
            cur.execute(
                "UPDATE CFG.ApiSpecEndpoints SET PromotedEndpointId=?, PromotedAt=SYSUTCDATETIME() "
                "WHERE SpecEndpointId=?", (ep_id, sep_id))
            count += 1

        self._db.commit()
        logging.info("Promoted %d endpoints from spec %d to CFG.Endpoints", count, spec_id)
        return count

    def watch_folder(self, folder: Path, app_code: str):
        """Block and watch folder for new spec files."""
        folder.mkdir(parents=True, exist_ok=True)
        SPEC_DONE.mkdir(parents=True, exist_ok=True)
        SPEC_ERROR.mkdir(parents=True, exist_ok=True)
        logging.info("Watching: %s  (app=%s)", folder, app_code)

        seen: set[str] = set()
        while True:
            for f in sorted(folder.glob('*')):
                if not f.is_file(): continue
                if f.suffix.lower() not in ('.json','.yaml','.yml'): continue
                if f.name in seen: continue
                seen.add(f.name)
                try:
                    spec_id = self.process_file(f, app_code)
                    logging.info("  OK: %s → SpecId=%d", f.name, spec_id)
                    f.rename(SPEC_DONE / f.name)
                except Exception as e:
                    logging.exception("  FAIL: %s → %s", f.name, e)
                    f.rename(SPEC_ERROR / f.name)
            time.sleep(WATCH_SLEEP)

    # ── Internal ──────────────────────────────────────────────────────────────

    @staticmethod
    def _load_data(raw_text: str, suffix: str) -> Any:
        if suffix.lower() in ('.yaml', '.yml'):
            if not YAML_OK:
                raise ImportError("pyyaml required for YAML specs: pip install pyyaml")
            return yaml.safe_load(raw_text)
        return json.loads(raw_text)

    def _detect_parser(self, data: Any, raw_text: str) -> BaseSpecParser:
        for parser in self.PARSERS:
            if parser.can_parse(data, raw_text):
                logging.info("  Format detected: %s", parser.source_format())
                return parser
        raise ValueError(
            f"Unrecognised spec format. "
            f"Top-level keys: {list(data.keys()) if isinstance(data, dict) else type(data)}")

    def _persist(self, spec: NormalisedSpec) -> int:
        norm_json_str = json.dumps(spec.normalised_json, indent=2)
        spec_hash     = hashlib.sha256(norm_json_str.encode()).hexdigest()

        # Check for existing spec (same hash = no change)
        existing_id = self._db.execute_scalar(
            "SELECT SpecId FROM CFG.ApiSpecCatalogue "
            "WHERE AppCode=? AND SpecCode=?",
            (spec.app_code, spec.spec_code))
        existing_hash = self._db.execute_scalar(
            "SELECT SpecHash FROM CFG.ApiSpecCatalogue WHERE SpecId=?",
            (existing_id,)) if existing_id else None

        if existing_id and existing_hash == spec_hash:
            logging.info("  Spec unchanged (hash match) — skipping insert. SpecId=%d", existing_id)
            return existing_id

        db = self._db

        if existing_id:
            # Update existing spec
            db.execute(
                "UPDATE CFG.ApiSpecCatalogue SET "
                "SpecTitle=?,SpecVersion=?,SourceFormat=?,BaseUrl=?,"
                "NormalisedSpec=?,SpecHash=?,RawSpec=?,"
                "EndpointCount=?,ParameterCount=?,SchemaCount=?,"
                "IngestSource=?,IngestSourcePath=?,IngestedAt=SYSUTCDATETIME() "
                "WHERE SpecId=?",
                (spec.title, spec.version, spec.source_format,
                 spec.base_url, norm_json_str, spec_hash,
                 spec.raw_text[:max(0, len(spec.raw_text)-1)],
                 len(spec.endpoints),
                 sum(len(e.parameters) for e in spec.endpoints),
                 len(spec.schemas),
                 spec.ingest_source, spec.ingest_path,
                 existing_id))
            spec_id = existing_id
            # Clear old child rows for re-insert
            db.execute("DELETE FROM CFG.ApiSpecResponses  WHERE SpecId=?", (spec_id,))
            db.execute("DELETE FROM CFG.ApiSpecParameters WHERE SpecId=?", (spec_id,))
            db.execute("DELETE FROM CFG.ApiSpecEndpoints  WHERE SpecId=?", (spec_id,))
            db.execute("DELETE FROM CFG.ApiSpecSchemas    WHERE SpecId=?", (spec_id,))
        else:
            spec_id = db.execute_scalar(
                "INSERT INTO CFG.ApiSpecCatalogue "
                "(AppCode,SpecCode,SpecTitle,SpecVersion,SourceFormat,SpecFormat,"
                "BaseUrl,ContactEmail,LicenseName,ExternalDocsUrl,"
                "NormalisedSpec,SpecHash,RawSpec,"
                "EndpointCount,ParameterCount,SchemaCount,"
                "IngestSource,IngestSourcePath) "
                "OUTPUT INSERTED.SpecId "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (spec.app_code, spec.spec_code, spec.title,
                 spec.version, spec.source_format, 'OPENAPI_3',
                 spec.base_url, spec.contact_email,
                 spec.license_name, spec.external_docs_url,
                 norm_json_str, spec_hash,
                 spec.raw_text,
                 len(spec.endpoints),
                 sum(len(e.parameters) for e in spec.endpoints),
                 len(spec.schemas),
                 spec.ingest_source, spec.ingest_path))

        logging.info("  SpecId=%d  endpoints=%d  schemas=%d",
                     spec_id, len(spec.endpoints), len(spec.schemas))

        # ── Endpoints ─────────────────────────────────────────────────────────
        for ep in spec.endpoints:
            ep_id = db.execute_scalar(
                "INSERT INTO CFG.ApiSpecEndpoints "
                "(SpecId,AppCode,HttpMethod,Path,OperationId,EndpointCode,"
                "Summary,Description,Tags,RequiresAuth,IsPaginated,"
                "ConsumedTypes,ProducedTypes,ResponseWrapKey,RefJsonPath,"
                "SpecFragment,ParamCount) "
                "OUTPUT INSERTED.SpecEndpointId "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (spec_id, spec.app_code,
                 ep.method, ep.path, ep.operation_id, ep.endpoint_code,
                 ep.summary, ep.description, ','.join(ep.tags),
                 1 if ep.requires_auth else 0,
                 1 if ep.is_paginated else 0,
                 ep.consumed_types, ep.produced_types,
                 ep.response_wrap_key, ep.ref_json_path,
                 json.dumps(ep.spec_fragment)[:4000],
                 len(ep.parameters)))

            # Parameters
            for p in ep.parameters:
                db.execute(
                    "INSERT INTO CFG.ApiSpecParameters "
                    "(SpecEndpointId,SpecId,AppCode,ParamName,ParamLocation,"
                    "DataType,DataFormat,Required,Nullable,DefaultValue,"
                    "EnumValues,Pattern,MinLength,MaxLength,Minimum,Maximum,"
                    "Description,Example,SchemaRef,SchemaJson) "
                    "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (ep_id, spec_id, spec.app_code,
                     p.get('name'), p.get('location'),
                     p.get('data_type'), p.get('data_format'),
                     1 if p.get('required') else 0,
                     1 if p.get('nullable', True) else 0,
                     p.get('default'), p.get('enum'),
                     p.get('pattern'),
                     p.get('min_length'), p.get('max_length'),
                     p.get('minimum'), p.get('maximum'),
                     p.get('description'),
                     str(p.get('example',''))[:500] if p.get('example') is not None else None,
                     p.get('schema_ref'), p.get('schema_json')))

            # Responses
            for r in ep.responses:
                db.execute(
                    "INSERT INTO CFG.ApiSpecResponses "
                    "(SpecEndpointId,SpecId,HttpStatus,Description,ContentType,"
                    "SchemaRef,ExampleResponse) "
                    "VALUES (?,?,?,?,?,?,?)",
                    (ep_id, spec_id,
                     r.get('status'), r.get('description'),
                     r.get('content_type'), r.get('schema_ref'),
                     r.get('example')))

        # ── Schemas ───────────────────────────────────────────────────────────
        for sc in spec.schemas:
            db.execute(
                "INSERT INTO CFG.ApiSpecSchemas "
                "(SpecId,AppCode,SchemaName,SchemaRef,SchemaType,Description,"
                "SchemaJson,Example,UsedAsRequest,UsedAsResponse) "
                "VALUES (?,?,?,?,?,?,?,?,?,?)",
                (spec_id, spec.app_code,
                 sc.name, sc.schema_ref, sc.schema_type, sc.description,
                 json.dumps(sc.schema_json),
                 json.dumps(sc.example) if sc.example else None,
                 1 if sc.used_request else 0,
                 1 if sc.used_response else 0))

        db.commit()
        logging.info("  Committed SpecId=%d to DB", spec_id)
        return spec_id


# =============================================================================
#  CLI
# =============================================================================

def setup_logging():
    logging.basicConfig(level=logging.INFO, format=LOG_FORMAT,
        handlers=[logging.StreamHandler()])
    logging.info("Fusion ApiSpecIngester v%s", APP_VERSION)


def main():
    setup_logging()
    ap = argparse.ArgumentParser(description="Fusion API Spec Ingester")
    ap.add_argument('--app',       required=True,  help="AppCode e.g. SMR, TSS")
    ap.add_argument('--watch',     metavar='FOLDER', help="Watch folder for incoming specs")
    ap.add_argument('--file',      metavar='FILE',   help="Process a single spec file")
    ap.add_argument('--probe',     action='store_true', help="Build spec from live API probe")
    ap.add_argument('--env',       default='PRD',   help="EnvCode for probe (default: PRD)")
    ap.add_argument('--principal', default=None,    help="PrincipalCode for credentials")
    ap.add_argument('--promote',   action='store_true', help="Promote spec endpoints to live CFG.Endpoints")
    ap.add_argument('--spec-id',   type=int, default=None, help="SpecId for --promote")
    args = ap.parse_args()

    db      = Database()
    ingester = ApiSpecIngester(db)

    if args.file:
        spec_id = ingester.process_file(
            Path(args.file), args.app, ingest_source='MANUAL')
        logging.info("Done: SpecId=%d", spec_id)

    elif args.probe:
        spec_id = ingester.build_from_probe(
            args.app, args.env, args.principal)
        logging.info("Done: SpecId=%d", spec_id)

    elif args.watch:
        ingester.watch_folder(Path(args.watch), args.app)  # blocks

    elif args.promote:
        if not args.spec_id:
            ap.error("--promote requires --spec-id")
        count = ingester.promote_endpoints(args.spec_id)
        logging.info("Promoted %d endpoints", count)

    else:
        ap.print_help()


if __name__ == '__main__':
    main()
