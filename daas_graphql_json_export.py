# Copyright (c) 2026, Oracle and/or its affiliates.
# Licensed under the Universal Permissive License v 1.0 as shown at https://oss.oracle.com/licenses/upl/.

import argparse
import copy
import concurrent.futures
from collections import deque
import json
import logging
import os
import re
import sys
import threading
import time
import tracemalloc
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import requests
from requests.auth import HTTPBasicAuth
import csv

try:
    import resource
except ImportError:  # pragma: no cover
    resource = None


DEFAULT_ISSUER_URL = (
    "https://idcs-XXXX.identity.oraclecloud.com"
    "/oauth2/v1/token"
)
DEFAULT_GRAPHQL_URL = "https://textura-data.prod.construction.ocs.oraclecloud.com/api/graphql"
DEFAULT_SCOPE = "texturadaas:read"
DEFAULT_TIMEOUT = 120
DEFAULT_PAGE_SIZE = 1000
TOKEN_REFRESH_SKEW_SECONDS = 60
RETRYABLE_STATUS_CODES = {408, 502, 503}
DEFAULT_PREFETCH_MULTIPLIER = 4

DEFAULT_QUERY = """
query Payments {
    payment(organizationID: XXXX, offset: 0, next: 10) {
        id
        paymentAmount
        remainingAmount
        invoicePaidToDate
        paymentMethod
        paymentStatus
        checkNumber
        bankUploadDateTime
        paidDate
        settlementDate
        disbursementDateTime
        tpaFunderReferenceID
        tpaMaturityDate
        tpaEffectiveDate
        tpaTransmissionDate
        tpaSubFeeAmount
        tpaFundingAccount
        tpaMaturityAccount
        discount
        tax
        dateModified
        exportDate
        isDeleted
        disburserName {
            firstName
            lastName
        }
    }
}
""".strip()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Export paged GraphQL results to JSON with token refresh and resume support."
    )
    parser.add_argument("--client-id", default=os.getenv("DAAS_CLIENT_ID"))
    parser.add_argument("--client-secret", default=os.getenv("DAAS_CLIENT_SECRET"))
    parser.add_argument("--issuer-url", default=os.getenv("DAAS_ISSUER_URL", DEFAULT_ISSUER_URL))
    parser.add_argument("--scope", default=os.getenv("DAAS_SCOPE", DEFAULT_SCOPE))
    parser.add_argument("--graphql-url", default=os.getenv("DAAS_GRAPHQL_URL", DEFAULT_GRAPHQL_URL))
    parser.add_argument("--query-file", type=Path, help="Path to a file containing the GraphQL query.")
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="Output JSON Lines file.",
    )
    parser.add_argument(
        "--state-file",
        type=Path,
        default=None,
        help="Resume state file.",
    )
    parser.add_argument(
        "--profile-output",
        type=Path,
        default=None,
        help="Optional profiling CSV output file.",
    )
    parser.add_argument("--page-size", type=int, default=DEFAULT_PAGE_SIZE)
    parser.add_argument("--concurrency", type=int, default=1, help="Number of concurrent page requests.")
    parser.add_argument(
        "--prefetch-pages",
        type=int,
        help="Max number of scheduled plus buffered pages to keep in flight. Defaults to 4x concurrency.",
    )
    parser.add_argument("--offset", type=int, default=0)
    parser.add_argument("--organization-id", type=int, help="Optional replacement for organizationID.")
    parser.add_argument("--root-field", help="Override the top-level GraphQL data field to export.")
    parser.add_argument("--timeout", type=int, default=DEFAULT_TIMEOUT)
    parser.add_argument("--max-retries", type=int, default=5)
    parser.add_argument("--retry-delay", type=float, default=2.0)
    parser.add_argument("--max-pages", type=int, help="Stop after this many successful pages.")
    parser.add_argument("--log-file", type=Path, default=None)
    parser.add_argument("--log-level", default="INFO")
    parser.add_argument("--profile", action="store_true", help="Capture per-page timing and memory usage.")
    parser.add_argument("--overwrite", action="store_true", help="Replace any existing output and state.")
    parser.add_argument(
        "--no-resume",
        action="store_true",
        help="Ignore any previous state file and start from the requested offset.",
    )
    parser.add_argument(
        "--insecure",
        action="store_true",
        help="Disable TLS certificate verification.",
    )
    return parser.parse_args()


def configure_logging(log_level: str, log_file: Path) -> logging.Logger:
    logger = logging.getLogger("daas_export")
    logger.setLevel(getattr(logging, log_level.upper(), logging.INFO))
    logger.handlers.clear()

    formatter = logging.Formatter(
        fmt="%(asctime)s %(levelname)s %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setFormatter(formatter)
    logger.addHandler(console_handler)

    file_handler = logging.FileHandler(log_file, encoding="utf-8")
    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)
    return logger


def load_query(query_file: Path | None) -> str:
    if query_file:
        return query_file.read_text(encoding="utf-8").strip()
    return DEFAULT_QUERY


def infer_root_field_from_query(query: str) -> str | None:
    normalized = re.sub(r"#.*", "", query)
    normalized = re.sub(r"\b(query|mutation|subscription)\b\s+\w+", r"\1", normalized)
    match = re.search(r"\{\s*([A-Za-z_][A-Za-z0-9_]*)\s*(?:\(|\{)", normalized, re.DOTALL)
    if match:
        return match.group(1)
    return None


def slugify_root_field(root_field: str) -> str:
    return re.sub(r"[^a-zA-Z0-9_]+", "_", root_field).strip("_") or "graphql_export"


def apply_default_output_paths(args: argparse.Namespace, query: str) -> argparse.Namespace:
    root_field = args.root_field or infer_root_field_from_query(query) or "graphql_export"
    base_name = slugify_root_field(root_field)

    if args.output is None:
        args.output = Path(f"{base_name}_export.jsonl")
    if args.state_file is None:
        args.state_file = Path(f"{base_name}_export.state.json")
    if args.profile_output is None:
        args.profile_output = Path(f"{base_name}_export.profile.csv")
    if args.log_file is None:
        args.log_file = Path(f"{base_name}_export.log")
    return args


def build_query(query_template: str, offset: int, page_size: int, organization_id: int | None) -> str:
    query = query_template
    query = query.replace("{offset}", str(offset))
    query = query.replace("{page_size}", str(page_size))
    query = query.replace("{next}", str(page_size))
    if organization_id is not None:
        query = query.replace("{organization_id}", str(organization_id))

    query = re.sub(r"offset\s*:\s*\d+", f"offset: {offset}", query, count=1)
    query = re.sub(r"next\s*:\s*\d+", f"next: {page_size}", query, count=1)

    if organization_id is not None:
        query = re.sub(
            r"organizationID\s*:\s*\d+",
            f"organizationID: {organization_id}",
            query,
            count=1,
        )
    return query


def extract_nested_field_pagination(query: str, field_name: str) -> tuple[int, int] | None:
    match = re.search(rf"{field_name}\s*\((?P<args>[^)]*)\)", query, re.DOTALL)
    if not match:
        return None

    args = match.group("args")
    offset_match = re.search(r"offset\s*:\s*(\d+)", args)
    next_match = re.search(r"next\s*:\s*(\d+)", args)
    if not offset_match or not next_match:
        return None
    return int(offset_match.group(1)), int(next_match.group(1))


def apply_nested_field_pagination(query: str, field_name: str, offset: int, page_size: int) -> str:
    def replace(match: re.Match[str]) -> str:
        args = match.group("args")
        updated_args = re.sub(r"offset\s*:\s*\d+", f"offset: {offset}", args, count=1)
        updated_args = re.sub(r"next\s*:\s*\d+", f"next: {page_size}", updated_args, count=1)
        return f"{field_name}({updated_args})"

    return re.sub(
        rf"{field_name}\s*\((?P<args>[^)]*)\)",
        replace,
        query,
        count=1,
        flags=re.DOTALL,
    )


def graphql_literal(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if value is None:
        return "null"
    if isinstance(value, (int, float)):
        return str(value)
    return json.dumps(str(value))


def apply_root_field_filters(query: str, field_name: str, filters: dict[str, Any]) -> str:
    def replace(match: re.Match[str]) -> str:
        args = match.group("args")
        updated_args = args
        for filter_name, filter_value in filters.items():
            if filter_value is None:
                continue
            pattern = rf"{filter_name}\s*:\s*(?:\"(?:\\.|[^\"])*\"|[^,\)]+)"
            replacement = f"{filter_name}: {graphql_literal(filter_value)}"
            if re.search(pattern, updated_args):
                updated_args = re.sub(pattern, replacement, updated_args, count=1)
            else:
                updated_args = updated_args.strip()
                if updated_args:
                    updated_args = f"{updated_args}, {replacement}"
                else:
                    updated_args = replacement
        return f"{field_name}({updated_args})"

    return re.sub(
        rf"{field_name}\s*\((?P<args>[^)]*)\)",
        replace,
        query,
        count=1,
        flags=re.DOTALL,
    )


def ensure_parent(path: Path) -> None:
    if path.parent and path.parent != Path("."):
        path.parent.mkdir(parents=True, exist_ok=True)


def read_state(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    with path.open("r", encoding="utf-8") as handle:
        return json.load(handle)


def write_state(path: Path, state: dict[str, Any]) -> None:
    ensure_parent(path)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    with tmp_path.open("w", encoding="utf-8") as handle:
        json.dump(state, handle, indent=2, sort_keys=True)
    tmp_path.replace(path)


def get_rss_mb() -> float | None:
    if resource is None:
        return None
    usage = resource.getrusage(resource.RUSAGE_SELF)
    # Linux reports KiB, macOS reports bytes.
    if sys.platform == "darwin":
        return usage.ru_maxrss / (1024 * 1024)
    return usage.ru_maxrss / 1024


@dataclass
class PageProfile:
    page_number: int
    offset: int
    row_count: int
    elapsed_seconds: float
    rss_before_mb: float | None
    rss_after_mb: float | None
    rss_delta_mb: float | None
    tracemalloc_current_mb: float | None
    tracemalloc_peak_mb: float | None


@dataclass
class PageResult:
    page_number: int
    offset: int
    payload: dict[str, Any]
    elapsed_seconds: float
    rss_before_mb: float | None
    rss_after_mb: float | None
    tracemalloc_current_mb: float | None
    tracemalloc_peak_mb: float | None


class ProfileWriter:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.fieldnames = [
            "page_number",
            "offset",
            "row_count",
            "elapsed_seconds",
            "rss_before_mb",
            "rss_after_mb",
            "rss_delta_mb",
            "tracemalloc_current_mb",
            "tracemalloc_peak_mb",
        ]

    def write(self, profile: PageProfile) -> None:
        ensure_parent(self.path)
        write_header = not self.path.exists() or self.path.stat().st_size == 0
        with self.path.open("a", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=self.fieldnames)
            if write_header:
                writer.writeheader()
            writer.writerow(profile.__dict__)


class JsonSpooler:
    def __init__(self, path: Path) -> None:
        self.path = path

    def write_rows(self, rows: list[dict[str, Any]], page_number: int, offset: int) -> int:
        if not rows:
            return 0

        ensure_parent(self.path)
        with self.path.open("a", encoding="utf-8") as handle:
            for row in rows:
                payload = {
                    "_page_number": page_number,
                    "_offset": offset,
                    "data": row,
                }
                handle.write(json.dumps(payload, ensure_ascii=True))
                handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        return len(rows)


class TokenManager:
    def __init__(
        self,
        issuer_url: str,
        client_id: str,
        client_secret: str,
        scope: str,
        verify: bool,
        logger: logging.Logger,
    ) -> None:
        self.issuer_url = issuer_url
        self.client_id = client_id
        self.client_secret = client_secret
        self.scope = scope
        self.verify = verify
        self.logger = logger
        self._token: str | None = None
        self._expiry_epoch = 0.0
        self._lock = threading.Lock()

    def get_token(self, force_refresh: bool = False) -> str:
        now = time.time()
        if not force_refresh:
            with self._lock:
                if self._token and now < self._expiry_epoch:
                    return self._token

        with self._lock:
            now = time.time()
            if not force_refresh and self._token and now < self._expiry_epoch:
                return self._token

            self.logger.info("Requesting JWT token from IDCS issuer.")
            response = requests.post(
                self.issuer_url,
                auth=HTTPBasicAuth(self.client_id, self.client_secret),
                headers={"Content-Type": "application/x-www-form-urlencoded"},
                data={"grant_type": "client_credentials", "scope": self.scope},
                timeout=30,
                verify=self.verify,
            )
            response.raise_for_status()
            payload = response.json()
            expires_in = int(payload.get("expires_in", 3600))
            self._token = payload["access_token"]
            self._expiry_epoch = now + max(expires_in - TOKEN_REFRESH_SKEW_SECONDS, 1)
            self.logger.info("Obtained JWT token; expires in %ss.", expires_in)
            return self._token


class GraphQLExporter:
    def __init__(self, args: argparse.Namespace, logger: logging.Logger) -> None:
        self.args = args
        self.logger = logger
        self.verify = not args.insecure
        self._thread_local = threading.local()
        self._invoice_position_cache: dict[tuple[str, int], dict[Any, int]] = {}
        self._invoice_position_cache_lock = threading.Lock()
        self.token_manager = TokenManager(
            issuer_url=args.issuer_url,
            client_id=args.client_id,
            client_secret=args.client_secret,
            scope=args.scope,
            verify=self.verify,
            logger=logger,
        )
        self.query_template = load_query(args.query_file)
        self.root_field = args.root_field
        self.json_spooler = JsonSpooler(args.output)
        self.profile_writer = ProfileWriter(args.profile_output) if args.profile else None
        self.prefetch_pages = args.prefetch_pages or max(
            self.args.concurrency,
            self.args.concurrency * DEFAULT_PREFETCH_MULTIPLIER,
        )
        detected_root_field = self.root_field or infer_root_field_from_query(self.query_template)
        self.invoice_lines_pagination = None
        if detected_root_field == "invoice":
            self.invoice_lines_pagination = extract_nested_field_pagination(
                self.query_template,
                "invoiceLines",
            )

    def _get_session(self) -> requests.Session:
        session = getattr(self._thread_local, "session", None)
        if session is None:
            session = requests.Session()
            self._thread_local.session = session
        return session

    def infer_root_field(self, payload: dict[str, Any]) -> str:
        if self.root_field:
            return self.root_field
        data = payload.get("data")
        if not isinstance(data, dict) or not data:
            raise RuntimeError("GraphQL response does not contain a top-level 'data' object.")
        self.root_field = next(iter(data.keys()))
        self.logger.info("Detected root field '%s'.", self.root_field)
        return self.root_field

    def extract_rows(self, payload: dict[str, Any]) -> list[dict[str, Any]]:
        root_field = self.infer_root_field(payload)
        data = payload["data"][root_field]
        if data is None:
            return []
        if isinstance(data, list):
            rows = []
            for row in data:
                if isinstance(row, dict):
                    rows.append(row)
                else:
                    rows.append({"value": row})
            return rows
        if isinstance(data, dict):
            return [data]
        return [{"value": data}]

    def is_auth_error(self, response: requests.Response | None, payload: dict[str, Any] | None) -> bool:
        if response is not None and response.status_code in {401, 403}:
            return True
        if not payload:
            return False
        for error in payload.get("errors", []):
            message = str(error.get("message", "")).lower()
            if "token" in message and ("expired" in message or "invalid" in message or "unauthorized" in message):
                return True
        return False

    def _request_label(self, offset: int, page_number: int, nested_offset: int | None) -> str:
        if nested_offset is None:
            return f"page {page_number} at offset {offset}"
        return f"page {page_number} at offset {offset} with invoiceLines offset {nested_offset}"

    def _is_retryable_status(self, status_code: int) -> bool:
        return status_code in RETRYABLE_STATUS_CODES

    def _is_last_attempt(self, attempt: int) -> bool:
        return attempt > self.args.max_retries

    def _raise_graphql_errors(self, response_payload: dict[str, Any], request_label: str) -> None:
        errors = response_payload.get("errors")
        if errors:
            raise RuntimeError(
                f"GraphQL returned errors for {request_label}: "
                + json.dumps(errors, ensure_ascii=True)
            )

    def _handle_retryable_status(
        self,
        *,
        response: requests.Response,
        request_label: str,
        attempt: int,
    ) -> bool:
        if not self._is_retryable_status(response.status_code):
            return False
        self.logger.warning("Retryable HTTP status %s for %s.", response.status_code, request_label)
        if self._is_last_attempt(attempt):
            response.raise_for_status()
        self._backoff(attempt)
        return True

    def _handle_auth_refresh(
        self,
        *,
        response: requests.Response | None,
        response_payload: dict[str, Any] | None,
        request_label: str,
        attempt: int,
    ) -> bool:
        if not self.is_auth_error(response, response_payload):
            return False
        self.logger.warning("Token appears expired or invalid while requesting %s.", request_label)
        self.token_manager.get_token(force_refresh=True)
        if self._is_last_attempt(attempt):
            raise RuntimeError(f"Authentication failed after token refresh for {request_label}.")
        return True

    def _handle_request_exception(
        self,
        *,
        exc: requests.RequestException,
        response: requests.Response | None,
        request_label: str,
        attempt: int,
    ) -> bool:
        if response is not None and self.is_auth_error(response, None):
            self.logger.warning("HTTP auth failure for %s; refreshing token.", request_label)
            self.token_manager.get_token(force_refresh=True)
            if not self._is_last_attempt(attempt):
                return True

        if self._is_last_attempt(attempt):
            raise RuntimeError(f"{request_label} failed after retries.") from exc

        self.logger.warning("Request failed for %s: %s", request_label, exc)
        self._backoff(attempt)
        return True

    def _request_payload(self, query: str, offset: int, page_number: int, nested_offset: int | None = None) -> dict[str, Any]:
        payload = {"query": query, "variables": {}}
        request_label = self._request_label(offset, page_number, nested_offset)

        for attempt in range(1, self.args.max_retries + 2):
            token = self.token_manager.get_token()
            headers = {
                "Content-Type": "application/json",
                "Authorization": f"Bearer {token}",
            }
            self.logger.info("Requesting %s (attempt %s).", request_label, attempt)

            response = None
            try:
                response = self._get_session().post(
                    self.args.graphql_url,
                    headers=headers,
                    json=payload,
                    timeout=self.args.timeout,
                    verify=self.verify,
                )

                if self._handle_retryable_status(
                    response=response,
                    request_label=request_label,
                    attempt=attempt,
                ):
                    continue

                response.raise_for_status()
                response_payload = response.json()

                if self._handle_auth_refresh(
                    response=response,
                    response_payload=response_payload,
                    request_label=request_label,
                    attempt=attempt,
                ):
                    continue

                self._raise_graphql_errors(response_payload, request_label)
                return response_payload
            except requests.RequestException as exc:
                if self._handle_request_exception(
                    exc=exc,
                    response=response,
                    request_label=request_label,
                    attempt=attempt,
                ):
                    continue

        raise RuntimeError(f"{request_label} exhausted all retries.")

    def _append_invoice_lines(self, invoice: dict[str, Any], invoice_lines: list[dict[str, Any]]) -> None:
        base_invoice_lines = invoice.setdefault("invoiceLines", [])
        if isinstance(base_invoice_lines, list):
            base_invoice_lines.extend(invoice_lines)
        else:
            invoice["invoiceLines"] = list(invoice_lines)

    def _prepare_invoice_rows(
        self,
        invoices: list[Any],
        nested_page_size: int,
    ) -> tuple[list[Any], list[int], bool, dict[Any, int]]:
        aggregated_rows = copy.deepcopy(invoices)
        overflow_indexes: list[int] = []
        targeted_fetch_possible = True
        aggregated_row_positions: dict[Any, int] = {}

        for index, invoice in enumerate(aggregated_rows):
            if not isinstance(invoice, dict):
                continue

            invoice_id = invoice.get("id")
            if invoice_id is not None:
                aggregated_row_positions[invoice_id] = index

            invoice_lines = invoice.get("invoiceLines")
            if not isinstance(invoice_lines, list):
                invoice["invoiceLines"] = []
                continue

            if len(invoice_lines) == nested_page_size:
                overflow_indexes.append(index)
                contract = invoice.get("contract")
                draw = invoice.get("draw")
                if not isinstance(contract, dict) or not contract.get("contractNumber"):
                    targeted_fetch_possible = False
                if not isinstance(draw, dict) or draw.get("number") is None:
                    targeted_fetch_possible = False

        return aggregated_rows, overflow_indexes, targeted_fetch_possible, aggregated_row_positions

    def _build_targeted_invoice_query(
        self,
        contract_number: str,
        draw_number: int,
        root_offset: int,
        root_page_size: int,
        nested_offset: int,
        nested_page_size: int,
    ) -> str:
        query = build_query(
            query_template=self.query_template,
            offset=root_offset,
            page_size=root_page_size,
            organization_id=self.args.organization_id,
        )
        query = apply_root_field_filters(
            query,
            "invoice",
            {
                "contractNumber": contract_number,
                "drawNumber": draw_number,
            },
        )
        return apply_nested_field_pagination(
            query,
            "invoiceLines",
            nested_offset,
            nested_page_size,
        )

    def _find_target_invoice_position(
        self,
        invoice_id: Any,
        contract_number: str,
        draw_number: int,
        page_number: int,
        offset: int,
    ) -> int:
        cache_key = (contract_number, draw_number)
        with self._invoice_position_cache_lock:
            cached_positions = self._invoice_position_cache.get(cache_key, {})
            cached_position = cached_positions.get(invoice_id)
        if cached_position is not None:
            return cached_position

        search_page_size = max(1, min(self.args.page_size, 25))
        search_offset = 0

        while True:
            query = self._build_targeted_invoice_query(
                contract_number=contract_number,
                draw_number=draw_number,
                root_offset=search_offset,
                root_page_size=search_page_size,
                nested_offset=self.invoice_lines_pagination[0],
                nested_page_size=self.invoice_lines_pagination[1],
            )
            payload = self._request_payload(
                query,
                offset=offset,
                page_number=page_number,
                nested_offset=search_offset,
            )
            invoices = payload.get("data", {}).get("invoice")
            if not isinstance(invoices, list):
                raise RuntimeError("Targeted invoice search did not return an invoice list.")

            discovered_positions: dict[Any, int] = {}
            for index, invoice in enumerate(invoices):
                if not isinstance(invoice, dict):
                    continue
                discovered_invoice_id = invoice.get("id")
                if discovered_invoice_id is None:
                    continue
                discovered_positions[discovered_invoice_id] = search_offset + index

            if discovered_positions:
                with self._invoice_position_cache_lock:
                    cached_positions = self._invoice_position_cache.setdefault(cache_key, {})
                    cached_positions.update(discovered_positions)
                    cached_position = cached_positions.get(invoice_id)
                if cached_position is not None:
                    return cached_position

            if len(invoices) < search_page_size:
                raise RuntimeError(
                    f"Unable to locate invoice {invoice_id} using targeted filters "
                    f"contractNumber={contract_number}, drawNumber={draw_number}."
                )

            search_offset += search_page_size

    def _fetch_targeted_invoice_lines(
        self,
        invoice: dict[str, Any],
        page_number: int,
        offset: int,
        nested_page_size: int,
    ) -> list[dict[str, Any]]:
        invoice_id = invoice.get("id")
        contract = invoice.get("contract")
        draw = invoice.get("draw")
        contract_number = contract.get("contractNumber") if isinstance(contract, dict) else None
        draw_number = draw.get("number") if isinstance(draw, dict) else None

        if invoice_id is None or contract_number is None or draw_number is None:
            raise RuntimeError(
                "Targeted invoiceLines fetch requires invoice.id, contract.contractNumber, and draw.number."
            )

        absolute_index = self._find_target_invoice_position(
            invoice_id=invoice_id,
            contract_number=contract_number,
            draw_number=draw_number,
            page_number=page_number,
            offset=offset,
        )

        additional_lines: list[dict[str, Any]] = []
        current_nested_offset = self.invoice_lines_pagination[0] + nested_page_size
        while True:
            query = self._build_targeted_invoice_query(
                contract_number=contract_number,
                draw_number=draw_number,
                root_offset=absolute_index,
                root_page_size=1,
                nested_offset=current_nested_offset,
                nested_page_size=nested_page_size,
            )
            payload = self._request_payload(
                query,
                offset=offset,
                page_number=page_number,
                nested_offset=current_nested_offset,
            )
            invoices = payload.get("data", {}).get("invoice")
            if not isinstance(invoices, list) or not invoices:
                raise RuntimeError(f"Targeted invoiceLines fetch returned no invoice for {invoice_id}.")

            target_invoice = None
            for candidate in invoices:
                if isinstance(candidate, dict) and candidate.get("id") == invoice_id:
                    target_invoice = candidate
                    break

            if target_invoice is None:
                raise RuntimeError(f"Targeted invoiceLines fetch did not return invoice {invoice_id}.")

            invoice_lines = target_invoice.get("invoiceLines")
            if not isinstance(invoice_lines, list):
                break

            additional_lines.extend(invoice_lines)
            if len(invoice_lines) < nested_page_size:
                break

            current_nested_offset += nested_page_size

        return additional_lines

    def _expand_invoice_lines_page_full_page(
        self,
        base_payload: dict[str, Any],
        offset: int,
        page_number: int,
    ) -> dict[str, Any]:
        root_field = self.infer_root_field(base_payload)
        invoices = base_payload.get("data", {}).get(root_field)
        if not isinstance(invoices, list) or not invoices:
            return base_payload

        nested_offset, nested_page_size = self.invoice_lines_pagination
        aggregated_rows, overflow_indexes, _, aggregated_row_positions = self._prepare_invoice_rows(
            invoices,
            nested_page_size,
        )
        if not overflow_indexes:
            return base_payload

        self.logger.warning(
            "Falling back to full-page invoiceLines expansion for page %s at offset %s.",
            page_number,
            offset,
        )

        current_nested_offset = nested_offset + nested_page_size
        while True:
            nested_query = build_query(
                query_template=self.query_template,
                offset=offset,
                page_size=self.args.page_size,
                organization_id=self.args.organization_id,
            )
            nested_query = apply_nested_field_pagination(
                nested_query,
                "invoiceLines",
                current_nested_offset,
                nested_page_size,
            )
            nested_payload = self._request_payload(
                nested_query,
                offset=offset,
                page_number=page_number,
                nested_offset=current_nested_offset,
            )
            nested_rows = nested_payload.get("data", {}).get(root_field)
            if not isinstance(nested_rows, list):
                raise RuntimeError("Nested invoiceLines pagination response did not contain an invoice list.")

            next_page_required = False
            for index, invoice in enumerate(nested_rows):
                if not isinstance(invoice, dict):
                    continue

                target_index = index
                invoice_id = invoice.get("id")
                if invoice_id is not None and invoice_id in aggregated_row_positions:
                    target_index = aggregated_row_positions[invoice_id]

                if target_index >= len(aggregated_rows) or not isinstance(aggregated_rows[target_index], dict):
                    continue

                nested_invoice_lines = invoice.get("invoiceLines")
                if not isinstance(nested_invoice_lines, list):
                    continue

                self._append_invoice_lines(aggregated_rows[target_index], nested_invoice_lines)

                if len(nested_invoice_lines) == nested_page_size:
                    next_page_required = True

            if not next_page_required:
                break

            current_nested_offset += nested_page_size

        expanded_payload = copy.deepcopy(base_payload)
        expanded_payload["data"][root_field] = aggregated_rows
        return expanded_payload

    def _expand_invoice_lines_page(
        self,
        base_payload: dict[str, Any],
        offset: int,
        page_number: int,
    ) -> dict[str, Any]:
        if self.invoice_lines_pagination is None:
            return base_payload

        root_field = self.infer_root_field(base_payload)
        if root_field != "invoice":
            return base_payload

        invoices = base_payload.get("data", {}).get(root_field)
        if not isinstance(invoices, list) or not invoices:
            return base_payload

        nested_offset, nested_page_size = self.invoice_lines_pagination
        aggregated_rows, overflow_indexes, targeted_fetch_possible, _ = self._prepare_invoice_rows(
            invoices,
            nested_page_size,
        )
        if not overflow_indexes:
            return base_payload

        if not targeted_fetch_possible:
            return self._expand_invoice_lines_page_full_page(base_payload, offset, page_number)

        self.logger.info(
            "Page %s at offset %s has %s invoice(s) at the invoiceLines cap; expanding only those invoices.",
            page_number,
            offset,
            len(overflow_indexes),
        )

        try:
            for index in overflow_indexes:
                invoice = aggregated_rows[index]
                if not isinstance(invoice, dict):
                    continue
                additional_lines = self._fetch_targeted_invoice_lines(
                    invoice=invoice,
                    page_number=page_number,
                    offset=offset,
                    nested_page_size=nested_page_size,
                )
                self._append_invoice_lines(invoice, additional_lines)
        except RuntimeError as exc:
            self.logger.warning(
                "Targeted invoiceLines expansion failed for page %s at offset %s: %s. Falling back to full-page expansion.",
                page_number,
                offset,
                exc,
            )
            return self._expand_invoice_lines_page_full_page(base_payload, offset, page_number)

        expanded_payload = copy.deepcopy(base_payload)
        expanded_payload["data"][root_field] = aggregated_rows
        return expanded_payload

    def request_page(self, offset: int, page_number: int) -> PageResult:
        query = build_query(
            query_template=self.query_template,
            offset=offset,
            page_size=self.args.page_size,
            organization_id=self.args.organization_id,
        )

        started = time.perf_counter()
        rss_before = get_rss_mb() if self.args.profile else None
        response_payload = self._request_payload(query, offset=offset, page_number=page_number)
        response_payload = self._expand_invoice_lines_page(
            response_payload,
            offset=offset,
            page_number=page_number,
        )
        elapsed = time.perf_counter() - started
        rss_after = get_rss_mb() if self.args.profile else None
        current_after, peak_after = (
            tracemalloc.get_traced_memory() if self.args.profile else (None, None)
        )
        return PageResult(
            page_number=page_number,
            offset=offset,
            payload=response_payload,
            elapsed_seconds=elapsed,
            rss_before_mb=rss_before,
            rss_after_mb=rss_after,
            tracemalloc_current_mb=(
                None if current_after is None else current_after / (1024 * 1024)
            ),
            tracemalloc_peak_mb=(
                None if peak_after is None else peak_after / (1024 * 1024)
            ),
        )

    def _backoff(self, attempt: int) -> None:
        delay = self.args.retry_delay * (2 ** (attempt - 1))
        self.logger.info("Sleeping %.2fs before retry.", delay)
        time.sleep(delay)

    def _schedule_ready_work(
        self,
        executor: concurrent.futures.ThreadPoolExecutor,
        pending: dict[concurrent.futures.Future[PageResult], tuple[int, int]],
        next_page_to_schedule: int,
        next_offset_to_schedule: int,
        scheduled_pages: int,
        stop_scheduling: bool,
        last_contiguous_page: int,
        flushed_pages_ahead: set[int],
        terminal_page_number: int | None,
    ) -> tuple[int, int, int, bool]:
        while not stop_scheduling and len(pending) < self.prefetch_pages:
            if self.args.max_pages and scheduled_pages >= self.args.max_pages:
                stop_scheduling = True
                self.logger.info("Reached max-pages scheduling limit of %s.", self.args.max_pages)
                break

            while (
                next_page_to_schedule <= last_contiguous_page
                or next_page_to_schedule in flushed_pages_ahead
            ):
                next_page_to_schedule += 1
                next_offset_to_schedule += self.args.page_size

            if terminal_page_number is not None and next_page_to_schedule > terminal_page_number:
                stop_scheduling = True
                break

            future = executor.submit(
                self.request_page,
                next_offset_to_schedule,
                next_page_to_schedule,
            )
            pending[future] = (next_page_to_schedule, next_offset_to_schedule)
            self.logger.info(
                "Scheduled page %s at offset %s.",
                next_page_to_schedule,
                next_offset_to_schedule,
            )
            next_page_to_schedule += 1
            next_offset_to_schedule += self.args.page_size
            scheduled_pages += 1
        return next_page_to_schedule, next_offset_to_schedule, scheduled_pages, stop_scheduling

    def _page_offset(self, start_offset: int, start_page_number: int, page_number: int) -> int:
        return start_offset + ((page_number - start_page_number) * self.args.page_size)

    def _state_timestamp(self) -> str:
        return time.strftime("%Y-%m-%dT%H:%M:%S%z")

    def _make_state_model(
        self,
        *,
        completed: bool,
        pages_completed: int,
        started_at: str,
        updated_at: str,
        start_offset: int,
        start_page_number: int,
        last_contiguous_flushed_page_number: int,
        last_contiguous_flushed_offset: int | None,
        flushed_pages_ahead: list[int],
        terminal_page_number: int | None,
        next_page_hint: int,
        page_size: int | None = None,
    ) -> dict[str, Any]:
        page_size_value = self.args.page_size if page_size is None else page_size
        return {
            "completed": completed,
            "graphql_url": self.args.graphql_url,
            "output": str(self.args.output),
            "page_size": page_size_value,
            "pages_completed": pages_completed,
            "query_file": str(self.args.query_file) if self.args.query_file else None,
            "root_field": self.root_field,
            "started_at": started_at,
            "updated_at": updated_at,
            "start_offset": start_offset,
            "start_page_number": start_page_number,
            "last_contiguous_flushed_page_number": last_contiguous_flushed_page_number,
            "last_contiguous_flushed_offset": last_contiguous_flushed_offset,
            "flushed_pages_ahead": flushed_pages_ahead,
            "terminal_page_number": terminal_page_number,
            "next_page_hint": next_page_hint,
        }

    def _build_state_snapshot(
        self,
        state: dict[str, Any],
        last_contiguous_page: int,
        flushed_pages_ahead: set[int],
        terminal_page_number: int | None,
        updated_at: str,
    ) -> dict[str, Any]:
        start_page_number = state["start_page_number"]
        pages_completed = max(0, last_contiguous_page - start_page_number + 1) + len(flushed_pages_ahead)
        last_contiguous_flushed_offset = (
            None
            if last_contiguous_page < start_page_number
            else self._page_offset(state["start_offset"], start_page_number, last_contiguous_page)
        )
        return self._make_state_model(
            completed=terminal_page_number is not None and last_contiguous_page >= terminal_page_number,
            pages_completed=pages_completed,
            started_at=state["started_at"],
            updated_at=updated_at,
            start_offset=state["start_offset"],
            start_page_number=start_page_number,
            last_contiguous_flushed_page_number=last_contiguous_page,
            last_contiguous_flushed_offset=last_contiguous_flushed_offset,
            flushed_pages_ahead=sorted(flushed_pages_ahead),
            terminal_page_number=terminal_page_number,
            next_page_hint=last_contiguous_page + 1,
            page_size=state.get("page_size", self.args.page_size),
        )

    def _base_state(self) -> dict[str, Any]:
        timestamp = self._state_timestamp()
        return self._make_state_model(
            completed=False,
            pages_completed=0,
            started_at=timestamp,
            updated_at=timestamp,
            start_offset=self.args.offset,
            start_page_number=1,
            last_contiguous_flushed_page_number=0,
            last_contiguous_flushed_offset=None,
            flushed_pages_ahead=[],
            terminal_page_number=None,
            next_page_hint=1,
        )

    def _handle_overwrite_files(self) -> None:
        if not self.args.overwrite:
            return
        for path in [self.args.output, self.args.state_file, self.args.profile_output]:
            if path and path.exists():
                path.unlink()

    def _merge_state(
        self,
        persisted_values: dict[str, Any],
        base_state: dict[str, Any],
    ) -> dict[str, Any]:
        updated_at = self._state_timestamp()
        last_contiguous = persisted_values.get("last_contiguous_flushed_page_number", 0)
        flushed_pages = sorted(persisted_values.get("flushed_pages_ahead", []))
        next_page_hint = persisted_values.get("next_page_hint", last_contiguous + 1)
        return self._make_state_model(
            completed=persisted_values.get("completed", False),
            pages_completed=persisted_values.get("pages_completed", 0),
            started_at=persisted_values.get("started_at", base_state["started_at"]),
            updated_at=updated_at,
            start_offset=persisted_values.get("start_offset", base_state["start_offset"]),
            start_page_number=persisted_values.get("start_page_number", base_state["start_page_number"]),
            last_contiguous_flushed_page_number=last_contiguous,
            last_contiguous_flushed_offset=persisted_values.get("last_contiguous_flushed_offset"),
            flushed_pages_ahead=flushed_pages,
            terminal_page_number=persisted_values.get("terminal_page_number"),
            next_page_hint=next_page_hint,
            page_size=persisted_values.get("page_size", base_state.get("page_size", self.args.page_size)),
        )

    def _legacy_state_from(self, legacy_state: dict[str, Any]) -> dict[str, Any]:
        legacy_page_number = legacy_state.get("page_number", 1)
        last_contiguous = max(0, legacy_page_number - 1)
        next_offset = legacy_state.get("next_offset", self.args.offset)
        legacy_flushed_offset = None
        if last_contiguous > 0:
            legacy_flushed_offset = next_offset - self.args.page_size
        return {
            "completed": legacy_state.get("completed", False),
            "page_size": legacy_state.get("page_size", self.args.page_size),
            "pages_completed": legacy_state.get("pages_completed", 0),
            "started_at": legacy_state.get("started_at"),
            "start_offset": legacy_state.get("start_offset", self.args.offset),
            "start_page_number": legacy_state.get("start_page_number", 1),
            "last_contiguous_flushed_page_number": last_contiguous,
            "last_contiguous_flushed_offset": legacy_flushed_offset,
            "flushed_pages_ahead": [],
            "terminal_page_number": legacy_state.get("terminal_page_number"),
            "next_page_hint": legacy_page_number,
        }

    def _normalize_resume_state(
        self,
        persisted_state: dict[str, Any],
        base_state: dict[str, Any],
    ) -> dict[str, Any]:
        self.root_field = persisted_state.get("root_field") or self.root_field
        if "last_contiguous_flushed_page_number" not in persisted_state:
            migrated_state = self._legacy_state_from(persisted_state)
            return self._merge_state(migrated_state, base_state)
        return self._merge_state(persisted_state, base_state)

    def _persist_state_snapshot(
        self,
        state: dict[str, Any],
        last_contiguous_page: int,
        flushed_pages_ahead: set[int],
        terminal_page_number: int | None,
    ) -> dict[str, Any]:
        snapshot = self._build_state_snapshot(
            state=state,
            last_contiguous_page=last_contiguous_page,
            flushed_pages_ahead=flushed_pages_ahead,
            terminal_page_number=terminal_page_number,
            updated_at=self._state_timestamp(),
        )
        write_state(self.args.state_file, snapshot)
        return snapshot

    def _build_page_profile(self, result: PageResult, row_count: int) -> PageProfile:
        return PageProfile(
            page_number=result.page_number,
            offset=result.offset,
            row_count=row_count,
            elapsed_seconds=result.elapsed_seconds,
            rss_before_mb=result.rss_before_mb,
            rss_after_mb=result.rss_after_mb,
            rss_delta_mb=(
                None
                if result.rss_before_mb is None or result.rss_after_mb is None
                else result.rss_after_mb - result.rss_before_mb
            ),
            tracemalloc_current_mb=result.tracemalloc_current_mb,
            tracemalloc_peak_mb=result.tracemalloc_peak_mb,
        )

    def _update_flush_tracking(
        self,
        *,
        result_page_number: int,
        row_count: int,
        last_contiguous_page: int,
        flushed_pages_ahead: set[int],
        terminal_page_number: int | None,
    ) -> tuple[int, set[int], int | None, bool]:
        stop_scheduling = False

        if result_page_number > last_contiguous_page:
            if result_page_number == last_contiguous_page + 1:
                last_contiguous_page += 1
                while (last_contiguous_page + 1) in flushed_pages_ahead:
                    flushed_pages_ahead.remove(last_contiguous_page + 1)
                    last_contiguous_page += 1
            else:
                flushed_pages_ahead.add(result_page_number)

        if row_count < self.args.page_size:
            terminal_page_number = (
                result_page_number
                if terminal_page_number is None
                else min(terminal_page_number, result_page_number)
            )
            flushed_pages_ahead = {
                page_number
                for page_number in flushed_pages_ahead
                if page_number <= terminal_page_number
            }
            stop_scheduling = True

        return last_contiguous_page, flushed_pages_ahead, terminal_page_number, stop_scheduling

    def _flush_ready_results(
        self,
        *,
        ready_to_flush: list[PageResult],
        state: dict[str, Any],
        last_contiguous_page: int,
        flushed_pages_ahead: set[int],
        terminal_page_number: int | None,
        stop_scheduling: bool,
    ) -> tuple[int, set[int], int | None, bool, bool]:
        should_exit = False

        while ready_to_flush:
            result = ready_to_flush.pop(0)
            rows = self.extract_rows(result.payload)
            row_count = self.json_spooler.write_rows(
                rows,
                page_number=result.page_number,
                offset=result.offset,
            )

            (
                last_contiguous_page,
                flushed_pages_ahead,
                terminal_page_number,
                should_stop_for_terminal,
            ) = self._update_flush_tracking(
                result_page_number=result.page_number,
                row_count=row_count,
                last_contiguous_page=last_contiguous_page,
                flushed_pages_ahead=flushed_pages_ahead,
                terminal_page_number=terminal_page_number,
            )
            stop_scheduling = stop_scheduling or should_stop_for_terminal

            self.logger.info(
                "Flushed page %s at offset %s with %s row(s) in %.3fs.",
                result.page_number,
                result.offset,
                row_count,
                result.elapsed_seconds,
            )

            if self.profile_writer:
                self.profile_writer.write(self._build_page_profile(result, row_count))

            snapshot = self._persist_state_snapshot(
                state=state,
                last_contiguous_page=last_contiguous_page,
                flushed_pages_ahead=flushed_pages_ahead,
                terminal_page_number=terminal_page_number,
            )
            if snapshot["completed"]:
                self.logger.info(
                    "All pages through terminal page %s have been flushed.",
                    terminal_page_number,
                )
                should_exit = True
                break

        return last_contiguous_page, flushed_pages_ahead, terminal_page_number, stop_scheduling, should_exit

    def run(self) -> None:
        self._handle_overwrite_files()
        base_state = self._base_state()
        state = base_state

        if not self.args.no_resume:
            persisted_state = read_state(self.args.state_file)
            if persisted_state:
                state = self._normalize_resume_state(persisted_state, base_state)

        if state.get("completed"):
            self.logger.info(
                "Export is already marked complete; exiting without additional requests."
            )
            return

        last_contiguous_page = state["last_contiguous_flushed_page_number"]
        flushed_pages_ahead = set(state.get("flushed_pages_ahead", []))
        terminal_page_number = state.get("terminal_page_number")
        next_page_number_to_schedule = max(
            state.get("next_page_hint", last_contiguous_page + 1),
            last_contiguous_page + 1,
        )
        next_offset_for_schedule = self._page_offset(
            state["start_offset"],
            state["start_page_number"],
            next_page_number_to_schedule,
        )
        scheduled_page_count = 0
        stop_scheduling = False
        pending: dict[concurrent.futures.Future[PageResult], tuple[int, int]] = {}
        ready_to_flush: list[PageResult] = []

        if self.args.profile:
            tracemalloc.start()

        executor = concurrent.futures.ThreadPoolExecutor(max_workers=self.args.concurrency)
        shutdown_wait = True
        try:
            while True:
                (
                    next_page_number_to_schedule,
                    next_offset_for_schedule,
                    scheduled_page_count,
                    stop_scheduling,
                ) = self._schedule_ready_work(
                    executor=executor,
                    pending=pending,
                    next_page_to_schedule=next_page_number_to_schedule,
                    next_offset_to_schedule=next_offset_for_schedule,
                    scheduled_pages=scheduled_page_count,
                    stop_scheduling=stop_scheduling,
                    last_contiguous_page=last_contiguous_page,
                    flushed_pages_ahead=flushed_pages_ahead,
                    terminal_page_number=terminal_page_number,
                )

                if ready_to_flush:
                    (
                        last_contiguous_page,
                        flushed_pages_ahead,
                        terminal_page_number,
                        stop_scheduling,
                        should_exit,
                    ) = self._flush_ready_results(
                        ready_to_flush=ready_to_flush,
                        state=state,
                        last_contiguous_page=last_contiguous_page,
                        flushed_pages_ahead=flushed_pages_ahead,
                        terminal_page_number=terminal_page_number,
                        stop_scheduling=stop_scheduling,
                    )
                    if should_exit:
                        shutdown_wait = False
                        executor.shutdown(wait=False, cancel_futures=True)
                        return

                if not pending:
                    break

                done, _ = concurrent.futures.wait(
                    pending.keys(),
                    return_when=concurrent.futures.FIRST_COMPLETED,
                )

                for future in done:
                    page_number, offset = pending.pop(future)
                    ready_to_flush.append(future.result())
                    self.logger.info(
                        "Fetched page %s at offset %s; queued for flush.",
                        page_number,
                        offset,
                    )

                (
                    next_page_number_to_schedule,
                    next_offset_for_schedule,
                    scheduled_page_count,
                    stop_scheduling,
                ) = self._schedule_ready_work(
                    executor=executor,
                    pending=pending,
                    next_page_to_schedule=next_page_number_to_schedule,
                    next_offset_to_schedule=next_offset_for_schedule,
                    scheduled_pages=scheduled_page_count,
                    stop_scheduling=stop_scheduling,
                    last_contiguous_page=last_contiguous_page,
                    flushed_pages_ahead=flushed_pages_ahead,
                    terminal_page_number=terminal_page_number,
                )

                if stop_scheduling and not pending and not ready_to_flush:
                    break
        finally:
            if self.args.profile:
                tracemalloc.stop()
            executor.shutdown(wait=shutdown_wait, cancel_futures=True)


def validate_args(args: argparse.Namespace) -> None:
    missing = []
    if not args.client_id:
        missing.append("--client-id or DAAS_CLIENT_ID")
    if not args.client_secret:
        missing.append("--client-secret or DAAS_CLIENT_SECRET")
    if missing:
        raise SystemExit("Missing required credentials: " + ", ".join(missing))
    if args.concurrency < 1:
        raise SystemExit("--concurrency must be at least 1")
    if args.prefetch_pages is not None and args.prefetch_pages < args.concurrency:
        raise SystemExit("--prefetch-pages must be greater than or equal to --concurrency")


def main() -> int:
    args = parse_args()
    query = load_query(args.query_file)
    args = apply_default_output_paths(args, query)
    validate_args(args)
    logger = configure_logging(args.log_level, args.log_file)
    logger.info("Starting GraphQL JSON export.")
    exporter = GraphQLExporter(args=args, logger=logger)
    exporter.run()
    logger.info("GraphQL JSON export completed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
