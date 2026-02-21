#!/usr/bin/env python3
"""
Oracle Fusion Fixed Assets — Cross-Book Transfer (Native) via 2 Modes
====================================================================

This script supports *native* cross-book transfers in Oracle Fusion Fixed Assets using:

  1) API mode   : erpintegrations processTransaction-bookTransfer
  2) FBDI mode  : FixedAssetMassTransfersImportTemplate (BOOK TRANSFER interface files)
                 → importBulkData → Load Interface File for Import → Post Mass Transfers

It intentionally does NOT use the retirement+addition workaround.

Design goals
------------
- Same input "requests" list for both modes.
- Strong validation and clear errors.
- Deterministic debug artifacts (requests/responses, generated CSV/ZIP).
- Safe by default: requires --execute for mutations.

Authentication
--------------
- Uses Bearer token (JWT) passed via:
    * env  FUSION_BEARER_TOKEN
    * env  FUSION_BEARER_TOKEN_FILE (file containing token)
    * CLI  --bearer-token / --bearer-token-file

Endpoints
---------
POST {base}/fscmRestApi/resources/{api_version}/erpintegrations

Supported operations used in this script:
- importBulkData
- submitESSJobRequest
- getESSJobStatus
- processTransaction-bookTransfer

Typical run
-----------
  # Dry run (build artifacts only)
  python fa_cross_book_transfer_unified.py --config demo_cross_book_xfer_unified.json --dry-run

  # Execute
  python fa_cross_book_transfer_unified.py --config demo_cross_book_xfer_unified.json --execute

Notes / Constraints
-------------------
- API mode requires asset_id in each request (unless you provide a raw ParameterList).
- FBDI mode uses a local template zip exported from Fusion ("Fixed Asset Mass Transfers").
- ESS jobs require the user to have privileges to submit the scheduled process.
  If you see ESS-02002 in UI/API, it is a security role/privilege issue (not code).
"""

from __future__ import annotations

import argparse
import base64
import csv
import datetime as dt
import io
import json
import os
import re
import sys
import time
import traceback
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple

import requests

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

LEVELS = {"DEBUG": 10, "INFO": 20, "WARN": 30, "ERROR": 40}


def _now_ts() -> str:
    return dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def log(level: str, msg: str, **kv: Any) -> None:
    lvl = level.upper()
    extra = " ".join(f"{k}={v}" for k, v in kv.items()) if kv else ""
    line = f"[{_now_ts()}] [{lvl:<5}] {msg}"
    if extra:
        line += f"  {extra}"
    print(line)


def die(msg: str, *, code: int = 2) -> None:
    raise SystemExit(msg if msg.endswith("\n") else msg + "\n")


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

ADF_CONTENT_TYPE = "application/vnd.oracle.adf.resourceitem+json"
REST_HEADERS_BASE: Dict[str, str] = {
    "Content-Type": ADF_CONTENT_TYPE,
    "Accept": "application/json",
    "REST-header-version": "4",
}

ESS_TERMINAL = frozenset({"SUCCEEDED", "ERROR", "WARNING", "CANCELLED"})


def stamp() -> str:
    return dt.datetime.now().strftime("%Y%m%d_%H%M%S")


def ensure_dir(p: Path) -> Path:
    p.mkdir(parents=True, exist_ok=True)
    return p


def read_text(p: Path) -> str:
    return p.read_text(encoding="utf-8").strip()


def write_text(p: Path, s: str) -> None:
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(s, encoding="utf-8")


def write_bytes(p: Path, b: bytes) -> None:
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_bytes(b)


def json_dump(obj: Any) -> str:
    return json.dumps(obj, indent=2, sort_keys=True, default=str)


def norm_header(h: str) -> str:
    return re.sub(r"[^a-z0-9]+", "", (h or "").strip().lower())


def first_present(d: Dict[str, Any], keys: Iterable[str]) -> Any:
    for k in keys:
        if k in d and d[k] is not None and str(d[k]).strip() != "":
            return d[k]
    return None


# ---------------------------------------------------------------------------
# Bearer token resolution
# ---------------------------------------------------------------------------

def load_bearer_token(cli_token: Optional[str], cli_token_file: Optional[str]) -> str:
    raw = (cli_token or os.getenv("FUSION_BEARER_TOKEN") or "").strip()
    if raw:
        return raw.split(" ", 1)[1].strip() if raw.lower().startswith("bearer ") else raw

    path = (cli_token_file or os.getenv("FUSION_BEARER_TOKEN_FILE") or "").strip()
    if path:
        p = Path(path).expanduser().resolve()
        raw2 = read_text(p)
        return raw2.split(" ", 1)[1].strip() if raw2.lower().startswith("bearer ") else raw2

    die(
        "Missing bearer token. Set FUSION_BEARER_TOKEN / FUSION_BEARER_TOKEN_FILE "
        "or pass --bearer-token / --bearer-token-file.",
        code=2,
    )
    return ""


# ---------------------------------------------------------------------------
# Fusion client
# ---------------------------------------------------------------------------

@dataclass
class FusionClient:
    base_url: str
    api_version: str
    bearer_token: str
    verify_tls: bool = True
    timeout_sec: int = 120
    debug_dir: Optional[Path] = None
    debug_http: bool = False
    log_level: str = "INFO"

    def __post_init__(self) -> None:
        self.base_url = self.base_url.rstrip("/")
        self._sess = requests.Session()
        self._sess.headers.update(REST_HEADERS_BASE)
        self._sess.headers["Authorization"] = f"Bearer {self.bearer_token}"

    @property
    def erp_url(self) -> str:
        return f"{self.base_url}/fscmRestApi/resources/{self.api_version}/erpintegrations"

    def _should_debug(self) -> bool:
        return self.debug_dir is not None

    def _dbg_write(self, name: str, content: str) -> None:
        if not self._should_debug():
            return
        p = self.debug_dir / name
        write_text(p, content)

    def _dbg_write_bytes(self, name: str, content: bytes) -> None:
        if not self._should_debug():
            return
        p = self.debug_dir / name
        write_bytes(p, content)

    def post_erpintegrations(self, payload: Dict[str, Any], *, label: str) -> Dict[str, Any]:
        """
        POST to erpintegrations and return parsed JSON.
        Saves request/response under debug_dir when enabled.
        """
        url = self.erp_url
        req_id = f"{stamp()}_{label}"
        if self._should_debug():
            self._dbg_write(f"{req_id}_request.json", json_dump(payload))

        try:
            r = self._sess.post(url, json=payload, timeout=self.timeout_sec, verify=self.verify_tls)
        except Exception as exc:
            raise RuntimeError(f"HTTP error calling {url}: {exc}") from exc

        if self._should_debug() and self.debug_http:
            # Save raw response headers/body as text
            self._dbg_write(
                f"{req_id}_response_raw.txt",
                f"HTTP {r.status_code}\n\n{r.text}",
            )

        if not r.ok:
            raise RuntimeError(
                f"HTTP {r.status_code} calling {url}\n"
                f"OperationName={payload.get('OperationName')}\n"
                f"Response:\n{r.text}"
            )

        try:
            data = r.json()
        except Exception as exc:
            raise RuntimeError(f"Non-JSON response from {url}:\n{r.text}") from exc

        if self._should_debug():
            self._dbg_write(f"{req_id}_response.json", json_dump(data))
        return data


# ---------------------------------------------------------------------------
# ESS helpers
# ---------------------------------------------------------------------------

def ess_submit(
    fusion: FusionClient,
    job_package: str,
    job_def: str,
    ess_params: str,
    *,
    label: str,
) -> int:
    payload = {
        "OperationName": "submitESSJobRequest",
        "JobPackageName": job_package,
        "JobDefName": job_def,
        "ESSParameters": ess_params,
    }
    log("INFO", "ESS submit", job_def=job_def, job_package=job_package)
    resp = fusion.post_erpintegrations(payload, label=label)

    raw_rid = resp.get("ReqstId") or resp.get("RequestId")
    if raw_rid is None:
        raise RuntimeError("submitESSJobRequest returned no ReqstId/RequestId.\n" + json_dump(resp))

    try:
        rid = int(str(raw_rid).strip())
    except Exception:
        rid = -1

    if rid <= 0:
        raise RuntimeError(f"submitESSJobRequest returned invalid request id: {raw_rid}\n{json_dump(resp)}")

    log("INFO", "ESS request submitted", request_id=rid)
    return rid


def ess_status(fusion: FusionClient, rid: int, *, label: str) -> str:
    payload = {"OperationName": "getESSJobStatus", "ReqstId": str(rid)}
    resp = fusion.post_erpintegrations(payload, label=label)
    return str(resp.get("RequestStatus") or "UNKNOWN")


def ess_poll(
    fusion: FusionClient,
    rid: int,
    *,
    poll_interval_sec: int,
    poll_max_attempts: int,
    label: str,
) -> str:
    for n in range(1, poll_max_attempts + 1):
        st = ess_status(fusion, rid, label=f"{label}_status_{n:03d}")
        log("INFO", "ESS status", request_id=rid, poll=n, status=st)
        if st in ESS_TERMINAL:
            return st
        time.sleep(poll_interval_sec)
    raise RuntimeError(f"ESS request {rid} did not finish after {poll_max_attempts} polls.")


# ---------------------------------------------------------------------------
# ParameterList builder for processTransaction-bookTransfer
# ---------------------------------------------------------------------------

def _quote(v: Any) -> str:
    """
    Oracle ParameterList values:
    - Dates should be wrapped in single quotes: 'YYYY-MM-DD'
    - Strings should be wrapped in single quotes: 'ABC'
    - Empty string should be ''
    - #NULL is not used in ParameterList (that's ESSParameters only)
    """
    if v is None:
        return "null"
    if isinstance(v, bool):
        return "'Y'" if v else "'N'"
    s = str(v)
    # already quoted
    if (s.startswith("'") and s.endswith("'")) or (s.startswith('"') and s.endswith('"')):
        return s
    # numeric
    if re.fullmatch(r"-?\d+(\.\d+)?", s.strip()):
        return s.strip()
    # allow explicit null
    if s.strip().lower() in {"null", "none"}:
        return "null"
    return "'" + s.replace("'", "''") + "'"


def build_parameter_list(params: Dict[str, Any], *, sep: str = "; ") -> str:
    """
    Build the `{K: V; K2: V2}` string expected by processTransaction-*.
    Default separator is '; ' to avoid ambiguity with comma-separated list values.
    """
    parts: List[str] = []
    for k, v in params.items():
        if v is None:
            continue
        parts.append(f"{k}: {_quote(v)}")
    return "{" + sep.join(parts) + "}"


def build_book_transfer_payload(req: Dict[str, Any], defaults: Dict[str, Any]) -> Dict[str, Any]:
    """
    Build payload for processTransaction-bookTransfer.

    You can override everything per-request using req["api_params"] or req["raw_parameter_list"].
    """
    # If caller provides raw ParameterList, use it verbatim.
    raw_pl = first_present(req, ["raw_parameter_list", "rawParameterList", "parameter_list"])
    if raw_pl:
        return {"OperationName": "processTransaction-bookTransfer", "ParameterList": str(raw_pl)}

    # Minimal required fields
    asset_id = first_present(req, ["asset_id", "assetId", "P_ASSET_ID"])
    src_book = first_present(req, ["source_book", "src_book", "book_type_code", "P_BOOK_TYPE_CODE"])
    dst_book = first_present(req, ["dest_book", "destination_book", "dst_book", "P_DEST_BOOK_TYPE_CODE"])
    trx_date = first_present(req, ["transaction_date", "trx_date", "P_TRANSACTION_DATE_ENTERED"])

    missing = [k for k, v in [("asset_id", asset_id), ("source_book", src_book), ("dest_book", dst_book), ("transaction_date", trx_date)] if not v]
    if missing:
        raise RuntimeError(f"API mode requires fields: {', '.join(missing)} in request: {req}")

    # Merge defaults + per-request overrides
    api_params = dict(defaults or {})
    api_params.update(req.get("api_params") or req.get("api") or {})

    # Map to ParameterList keys Oracle expects
    pl: Dict[str, Any] = {
        "P_ASSET_ID": asset_id,
        "P_TRANSACTION_DATE_ENTERED": f"'{trx_date}'" if isinstance(trx_date, str) and not str(trx_date).strip().startswith("'") else trx_date,
        "P_BOOK_TYPE_CODE": src_book,
        "P_DEST_BOOK_TYPE_CODE": dst_book,
    }

    # Optional known parameters (only include if present)
    known_map = {
        # codes
        "book_transfer_type_code": "P_BOOK_TRANSFER_TYPE_CODE",
        "cost_basis_code": "P_COST_BASIS_CODE",
        # flags
        "use_dest_cat_deprn_rules_flag": "P_USE_DEST_CAT_DEPRN_RULES_FLAG",
        "use_xfr_date_as_dpis_flag": "P_USE_XFR_DATE_AS_DPIS_FLAG",
        "copy_dff_flag": "P_COPY_DFF_FLAG",
        "copy_asset_key_flag": "P_COPY_ASSET_KEY_FLAG",
        "create_new_asset_flag": "P_CREATE_NEW_ASSET_FLAG",
        "copy_source_lines_flag": "P_COPY_SOURCE_LINES_FLAG",
        # fx
        "conversion_rate_type": "P_CONVERSION_RATE_TYPE",
        # distribution arrays (as comma-delimited strings)
        "transaction_units_tbl": "P_TRANSACTION_UNITS_TBL",
        "expense_ccid_tbl": "P_EXPENSE_CCID_TBL",
        "location_ccid_tbl": "P_LOCATION_CCID_TBL",
        "assigned_to_tbl": "P_ASSIGNED_TO_TBL",
        "src_distribution_id_tbl": "P_SRC_DISTRIBUTION_ID_TBL",
    }

    # Also allow caller to pass the Oracle keys directly.
    for k, v in api_params.items():
        if v is None or str(v).strip() == "":
            continue
        if k.startswith("P_"):
            pl[k] = v
            continue
        if k in known_map:
            pl[known_map[k]] = v

    # Defaults if not supplied
    pl.setdefault("P_BOOK_TRANSFER_TYPE_CODE", "NBV")
    pl.setdefault("P_COST_BASIS_CODE", "COST_RESERVE_SRC")
    pl.setdefault("P_USE_DEST_CAT_DEPRN_RULES_FLAG", "Y")
    pl.setdefault("P_USE_XFR_DATE_AS_DPIS_FLAG", "N")
    pl.setdefault("P_COPY_DFF_FLAG", "Y")
    pl.setdefault("P_COPY_ASSET_KEY_FLAG", "Y")
    pl.setdefault("P_CREATE_NEW_ASSET_FLAG", "Y")
    pl.setdefault("P_COPY_SOURCE_LINES_FLAG", "N")
    pl.setdefault("P_CONVERSION_RATE_TYPE", "")

    # If not copying source lines, these are usually required to create destination distribution.
    if str(pl.get("P_COPY_SOURCE_LINES_FLAG", "")).strip("'").upper() != "Y":
        for req_key in ["P_TRANSACTION_UNITS_TBL", "P_EXPENSE_CCID_TBL", "P_LOCATION_CCID_TBL", "P_SRC_DISTRIBUTION_ID_TBL"]:
            if req_key not in pl:
                raise RuntimeError(
                    f"API mode missing {req_key}. Either supply it, or set copy_source_lines_flag='Y'. "
                    f"Request={req}"
                )

    param_list = build_parameter_list(pl, sep="; ")
    return {"OperationName": "processTransaction-bookTransfer", "ParameterList": param_list}


def parse_return_status(resp: Dict[str, Any]) -> Tuple[str, str]:
    """
    Best-effort extraction of return status from processTransaction response.
    Many Fusion processTransaction operations return ParameterList as JSON.
    """
    pl_raw = resp.get("ParameterList")
    if not pl_raw:
        return ("UNKNOWN", "No ParameterList in response")

    # Try JSON first
    try:
        pl = json.loads(pl_raw)
        st = pl.get("X_RETURN_STATUS") or pl.get("RETURN_STATUS") or pl.get("ReturnStatus") or "UNKNOWN"
        msg = pl.get("X_MESSAGE") or pl.get("MESSAGE") or pl.get("Message") or ""
        return (str(st), str(msg))
    except Exception:
        s = str(pl_raw)
        # Regex fallback
        m = re.search(r"X_RETURN_STATUS['\"]?\s*[:=]\s*['\"]?([A-Z])", s)
        st = m.group(1) if m else "UNKNOWN"
        return (st, s[:2000])


# ---------------------------------------------------------------------------
# FBDI helpers (template zip → generated zip)
# ---------------------------------------------------------------------------

def detect_header_row(lines: List[str]) -> int:
    """
    FBDI export CSVs typically contain a few banner rows, then a header row.
    We detect header by finding a row that contains 'Batch Name' (required).
    """
    for i, ln in enumerate(lines[:50]):
        if "batch name" in ln.lower():
            return i
    return 0


def read_csv_header_and_prefix(csv_bytes: bytes) -> Tuple[List[str], List[str]]:
    """
    Returns:
      headers : list[str] (the detected column headers)
      prefix_lines : all lines up to and including the header line (to preserve template banner rows)
    """
    text = csv_bytes.decode("utf-8-sig", errors="replace")
    lines = text.splitlines()
    hdr_idx = detect_header_row(lines)
    hdr_line = lines[hdr_idx]
    headers = next(csv.reader([hdr_line]))
    prefix = lines[: hdr_idx + 1]
    return headers, prefix


def find_entry(zf: zipfile.ZipFile, candidates: List[str]) -> Optional[str]:
    names = set(zf.namelist())
    for c in candidates:
        if c in names:
            return c
        # Some zips drop folder prefix; try basename match
        base = c.split("/")[-1]
        for n in names:
            if n.endswith("/" + base) or n == base:
                return n
    return None


def build_fbdi_zip(
    cfg: Dict[str, Any],
    *,
    out_dir: Path,
    batch_name: str,
    debug: bool,
) -> Tuple[bytes, Dict[str, Any]]:
    """
    Builds a ready-to-upload FBDI ZIP for native cross-book transfers.
    Uses an Oracle-exported template ZIP and overwrites the BOOK TRANSFER CSV(s).

    Returns (zip_bytes, debug_info)
    """
    fbdi = cfg.get("fbdi") or {}
    template_zip_path = Path(str(fbdi.get("template_zip_path") or "")).expanduser()
    if not template_zip_path.exists():
        raise RuntimeError(f"fbdi.template_zip_path not found: {template_zip_path}")

    reqs = cfg.get("requests") or []
    if not isinstance(reqs, list) or not reqs:
        raise RuntimeError("Config must include non-empty 'requests' list for FBDI mode.")

    # Candidate entries inside the template zip
    transfers_candidates = fbdi.get("transfers_entry_candidates") or [
        "FixedAssetMassTransfersImportTemplate/FA_BOOK_TRANSFERS_INT_T.csv",
        "FixedAssetMassTransfersImportTemplate/FA_BOOK_TRANSFERS_INT_T",
        "FA_BOOK_TRANSFERS_INT_T.csv",
        "FA_BOOK_TRANSFERS_INT_T",
    ]
    dists_candidates = fbdi.get("dists_entry_candidates") or [
        "FixedAssetMassTransfersImportTemplate/FA_BOOK_TRANSFER_DISTS_INT_T.csv",
        "FixedAssetMassTransfersImportTemplate/FA_BOOK_TRANSFER_DISTS_INT_T",
        "FixedAssetMassTransfersImportTemplate/FA_TRANSFER_DISTS_T.csv",
        "FixedAssetMassTransfersImportTemplate/FA_TRANSFER_DISTS_T",
        "FA_BOOK_TRANSFER_DISTS_INT_T.csv",
        "FA_BOOK_TRANSFER_DISTS_INT_T",
        "FA_TRANSFER_DISTS_T.csv",
        "FA_TRANSFER_DISTS_T",
    ]

    dbg: Dict[str, Any] = {"batch_name": batch_name, "template_zip_path": str(template_zip_path)}

    with zipfile.ZipFile(template_zip_path, "r") as zin:
        transfers_entry = find_entry(zin, list(transfers_candidates))
        dists_entry = find_entry(zin, list(dists_candidates))
        if not transfers_entry or not dists_entry:
            raise RuntimeError(
                "Template ZIP does not contain required BOOK TRANSFER CSV entries.\n"
                f"Found transfers_entry={transfers_entry}  dists_entry={dists_entry}\n"
                f"Zip entries (first 50): {zin.namelist()[:50]}"
            )

        dbg["transfers_entry"] = transfers_entry
        dbg["dists_entry"] = dists_entry

        transfers_bytes = zin.read(transfers_entry)
        dists_bytes = zin.read(dists_entry)

        transfers_headers, transfers_prefix = read_csv_header_and_prefix(transfers_bytes)
        dists_headers, dists_prefix = read_csv_header_and_prefix(dists_bytes)

        dbg["transfers_headers_first20"] = transfers_headers[:20]
        dbg["dists_headers_first20"] = dists_headers[:20]

        # Map canonical fields to template headers (auto by header text + optional overrides)
        field_map = fbdi.get("field_map") or {}
        dist_field_map = fbdi.get("dist_field_map") or {}

        def bind(hdrs: List[str], syn: List[str]) -> Optional[str]:
            want = {norm_header(x) for x in syn}
            for h in hdrs:
                if norm_header(h) in want:
                    return h
            return None

        # Transfers (cross-book) required
        col_batch = bind(transfers_headers, ["Batch Name", "BATCH_NAME"]) or field_map.get("batch_name")
        col_src_book = bind(transfers_headers, ["Asset Book", "Asset Book Name", "ASSET_BOOK"]) or field_map.get("asset_book")
        col_asset = bind(transfers_headers, ["Asset Number", "ASSET_NUMBER"]) or field_map.get("asset_number")
        col_trx_type = bind(transfers_headers, ["Transaction Type", "TRANSACTION_TYPE"]) or field_map.get("transaction_type")
        col_post_status = bind(transfers_headers, ["Posting Status", "POSTING_STATUS"]) or field_map.get("posting_status")
        col_trx_name = bind(transfers_headers, ["Transaction Name", "TRANSACTION_NAME"]) or field_map.get("transaction_name")
        col_trx_date = bind(transfers_headers, ["Transaction Date", "TRANSACTION_DATE"]) or field_map.get("transaction_date")
        col_dst_book = bind(transfers_headers, ["Destination Asset Book", "To Asset Book", "Destination Book", "DEST_BOOK_TYPE_CODE"]) or field_map.get("dest_book")

        if not (col_batch and col_src_book and col_asset and col_trx_type and col_trx_date and col_dst_book):
            raise RuntimeError(
                "Template transfers CSV is missing required columns for cross-book transfer.\n"
                f"Need headers for: Batch Name, Asset Book, Asset Number, Transaction Type, Transaction Date, Destination Asset Book.\n"
                f"Detected headers (first 30): {transfers_headers[:30]}"
            )

        # Dists required (for destination distribution). Some templates also carry src book/asset.
        d_col_batch = bind(dists_headers, ["Batch Name", "BATCH_NAME"]) or dist_field_map.get("batch_name")
        d_col_book = bind(dists_headers, ["Asset Book", "Asset Book Name", "ASSET_BOOK"]) or dist_field_map.get("asset_book")
        d_col_asset = bind(dists_headers, ["Asset Number", "ASSET_NUMBER"]) or dist_field_map.get("asset_number")
        d_col_trx_type = bind(dists_headers, ["Transaction Type", "TRANSACTION_TYPE"]) or dist_field_map.get("transaction_type")
        d_col_units = bind(dists_headers, ["New Units", "NEW_UNITS"]) or dist_field_map.get("new_units")

        if not (d_col_batch and d_col_book and d_col_asset and d_col_trx_type and d_col_units):
            raise RuntimeError(
                "Template distributions CSV is missing required columns.\n"
                f"Need headers for: Batch Name, Asset Book, Asset Number, Transaction Type, New Units.\n"
                f"Detected headers (first 30): {dists_headers[:30]}"
            )

        # Build output rows
        defaults = cfg.get("defaults") or {}
        dist_defaults = cfg.get("dist_defaults") or {}

        transfers_rows: List[Dict[str, Any]] = []
        dists_rows: List[Dict[str, Any]] = []

        for r in reqs:
            src_book = first_present(r, ["asset_book", "source_book", "src_book"])
            asset_number = first_present(r, ["asset_number", "assetNumber"])
            dst_book = first_present(r, ["dest_book", "destination_book", "dst_book"])
            trx_date = first_present(r, ["transaction_date", "trx_date"])

            if not (src_book and asset_number and dst_book and trx_date):
                raise RuntimeError(f"Each request must have asset_book, asset_number, dest_book, transaction_date. Bad: {r}")

            transaction_type = first_present(r, ["transaction_type"]) or defaults.get("transaction_type") or "BOOK TRANSFER"
            posting_status = first_present(r, ["posting_status"]) or defaults.get("posting_status") or "POST"
            trx_name = first_present(r, ["transaction_name"]) or defaults.get("transaction_name") or "BOOK TRANSFER"
            keep_asset_number = str(first_present(r, ["keep_asset_number"]) or defaults.get("keep_asset_number") or "Y")

            # Transfers row
            trow: Dict[str, Any] = {h: "" for h in transfers_headers}
            trow[col_batch] = batch_name
            trow[col_src_book] = src_book
            trow[col_asset] = asset_number
            trow[col_trx_type] = transaction_type
            if col_post_status:
                trow[col_post_status] = posting_status
            if col_trx_name:
                trow[col_trx_name] = trx_name
            trow[col_trx_date] = trx_date
            trow[col_dst_book] = dst_book

            # Optional: keep asset number column if present
            # Many templates call it "Keep Asset Number"
            keep_col = bind(transfers_headers, ["Keep Asset Number", "KEEP_ASSET_NUMBER"])
            if keep_col:
                trow[keep_col] = keep_asset_number

            transfers_rows.append(trow)

            # Distributions: create one destination distribution line by default (units=1)
            # Source distribution is derived by the transfer engine; destination needs location/expense etc.
            drow: Dict[str, Any] = {h: "" for h in dists_headers}
            drow[d_col_batch] = batch_name
            drow[d_col_book] = src_book  # template expects source book; engine routes to destination using transfers file
            drow[d_col_asset] = asset_number
            drow[d_col_trx_type] = transaction_type
            drow[d_col_units] = str(first_present(r, ["new_units"]) or dist_defaults.get("new_units") or "1")

            # Auto-fill common segments if present in template (Segment1..Segment7, Expense Segment1..)
            # You can also provide exact header-to-value mapping under dist_defaults["by_header"]
            by_header = (dist_defaults.get("by_header") or {}).copy()
            # Per request overrides
            by_header.update((r.get("dist_by_header") or {}))

            for h, v in by_header.items():
                # Only set if header exists
                for actual in dists_headers:
                    if norm_header(actual) == norm_header(h):
                        drow[actual] = v

            dists_rows.append(drow)

        # Convert rows to CSV strings (preserve prefix/banner rows from template)
        def rows_to_csv(prefix_lines: List[str], headers: List[str], rows: List[Dict[str, Any]]) -> str:
            buf = io.StringIO()
            # write prefix lines exactly as template had them (incl header line)
            for ln in prefix_lines:
                buf.write(ln)
                buf.write("\n")
            w = csv.DictWriter(buf, fieldnames=headers, extrasaction="ignore", lineterminator="\n")
            # DO NOT write header again (already in prefix_lines)
            for row in rows:
                w.writerow(row)
            return buf.getvalue()

        transfers_csv = rows_to_csv(transfers_prefix, transfers_headers, transfers_rows)
        dists_csv = rows_to_csv(dists_prefix, dists_headers, dists_rows)

        if debug:
            write_text(out_dir / f"{batch_name}_TRANSFERS.csv", transfers_csv)
            write_text(out_dir / f"{batch_name}_DISTS.csv", dists_csv)

        # Build new zip with same structure; overwrite the two entries
        out_buf = io.BytesIO()
        with zipfile.ZipFile(out_buf, "w", zipfile.ZIP_DEFLATED) as zout:
            for item in zin.infolist():
                name = item.filename
                if name == transfers_entry:
                    zout.writestr(name, transfers_csv.encode("utf-8"))
                elif name == dists_entry:
                    zout.writestr(name, dists_csv.encode("utf-8"))
                else:
                    zout.writestr(name, zin.read(name))

        zip_bytes = out_buf.getvalue()
        if debug:
            write_bytes(out_dir / f"{batch_name}.zip", zip_bytes)

        dbg["generated_transfers_rows"] = len(transfers_rows)
        dbg["generated_dists_rows"] = len(dists_rows)
        dbg["zip_bytes"] = len(zip_bytes)

        return zip_bytes, dbg


def upload_fbdi_zip(
    fusion: FusionClient,
    zip_bytes: bytes,
    *,
    filename: str,
    document_account: str,
    label: str,
) -> Dict[str, Any]:
    payload = {
        "OperationName": "importBulkData",
        "DocumentContent": base64.b64encode(zip_bytes).decode("ascii"),
        "ContentType": "zip",
        "FileName": filename,
        "DocumentAccount": document_account,
        "Comments": "FA cross-book transfer FBDI upload (generated)",
    }
    log("INFO", "Uploading FBDI zip via importBulkData", filename=filename, bytes=len(zip_bytes))
    return fusion.post_erpintegrations(payload, label=label)


# ---------------------------------------------------------------------------
# Runner
# ---------------------------------------------------------------------------

def run_api_mode(
    fusion: FusionClient,
    cfg: Dict[str, Any],
    *,
    execute: bool,
) -> None:
    api_defaults = (cfg.get("api_defaults") or cfg.get("api") or {})
    reqs = cfg.get("requests") or []
    if not reqs:
        raise RuntimeError("No requests in config.")

    for i, r in enumerate(reqs, 1):
        label = f"api_book_transfer_{i:03d}"
        payload = build_book_transfer_payload(r, api_defaults)
        log("INFO", "API bookTransfer payload", idx=i)
        print(json_dump(payload))
        if not execute:
            continue
        resp = fusion.post_erpintegrations(payload, label=label)
        st, msg = parse_return_status(resp)
        log("INFO", "API response", idx=i, return_status=st)
        if msg:
            log("INFO", "API message", idx=i, message=msg[:400])
        if st not in {"S", "SUCCESS", "SUCCEEDED"}:
            raise RuntimeError(f"bookTransfer failed for request #{i}. status={st}. response={json_dump(resp)}")


def run_fbdi_mode(
    fusion: FusionClient,
    cfg: Dict[str, Any],
    *,
    execute: bool,
    out_dir: Path,
    debug: bool,
) -> None:
    fbdi_cfg = cfg.get("fbdi") or {}
    ucm_account = str(fbdi_cfg.get("document_account") or "fin$/assets$/imports$")

    batch_prefix = str((cfg.get("options") or {}).get("batch_prefix") or "BOOK_XFER")
    batch_name = f"{batch_prefix}_{stamp()}"
    zip_bytes, dbg = build_fbdi_zip(cfg, out_dir=out_dir, batch_name=batch_name, debug=debug)

    log("INFO", "FBDI zip built", batch=batch_name, bytes=len(zip_bytes))
    if debug:
        write_text(out_dir / f"{batch_name}_debug.json", json_dump(dbg))

    if not execute:
        log("INFO", "Dry run: skipping upload and ESS jobs.")
        return

    up_resp = upload_fbdi_zip(
        fusion,
        zip_bytes,
        filename=f"{batch_name}.zip",
        document_account=ucm_account,
        label="fbdi_importBulkData",
    )
    log("INFO", "importBulkData response", batch=batch_name)
    print(json_dump(up_resp))

    jobs = cfg.get("jobs") or {}
    poll_interval = int((cfg.get("options") or {}).get("poll_interval_sec") or 15)
    poll_max = int((cfg.get("options") or {}).get("poll_max_attempts") or 120)

    # 1) Load Interface File for Import (recommended)
    load_job = (jobs.get("load_interface") or {})
    if bool(load_job.get("enabled", True)):
        pkg = load_job.get("job_package_name")
        jdef = load_job.get("job_def_name")
        params = load_job.get("ess_parameters")
        if not (pkg and jdef and params):
            raise RuntimeError(
                "jobs.load_interface is enabled but missing job_package_name/job_def_name/ess_parameters.\n"
                "Populate them from UI Scheduled Processes for 'Load Interface File for Import'."
            )
        rid = ess_submit(fusion, str(pkg), str(jdef), str(params), label="ess_load_interface_submit")
        st = ess_poll(fusion, rid, poll_interval_sec=poll_interval, poll_max_attempts=poll_max, label="ess_load_interface")
        if st != "SUCCEEDED":
            raise RuntimeError(f"Load Interface File for Import ended with {st} (rid={rid}).")
        log("INFO", "Load Interface completed", request_id=rid)

    # 2) Post Mass Transfers (required)
    post_job = (jobs.get("post_mass_transfers") or {})
    if not (post_job.get("job_package_name") and post_job.get("job_def_name") and post_job.get("ess_parameters")):
        raise RuntimeError(
            "jobs.post_mass_transfers is required for FBDI mode. Populate job_package_name/job_def_name/ess_parameters."
        )
    rid2 = ess_submit(
        fusion,
        str(post_job["job_package_name"]),
        str(post_job["job_def_name"]),
        str(post_job["ess_parameters"]),
        label="ess_post_mass_transfers_submit",
    )
    st2 = ess_poll(fusion, rid2, poll_interval_sec=poll_interval, poll_max_attempts=poll_max, label="ess_post_mass_transfers")
    if st2 != "SUCCEEDED":
        raise RuntimeError(f"Post Mass Transfers ended with {st2} (rid={rid2}).")
    log("INFO", "Post Mass Transfers completed", request_id=rid2)




def run_post_transfer_jobs(
    fusion: FusionClient,
    cfg: Dict[str, Any],
    *,
    execute: bool,
) -> None:
    """
    Optional: run any additional ESS jobs after the transfer is created
    (works for both API and FBDI modes).

    Configure as:

      "post_transfer_jobs": [
        {
          "enabled": true,
          "name": "Create Accounting - US Ledger",
          "job_package_name": "...",
          "job_def_name": "...",
          "ess_parameters": "...",
          "poll_interval_sec": 15,
          "poll_max_attempts": 120
        }
      ]
    """
    jobs = cfg.get("post_transfer_jobs") or []
    if not jobs:
        return

    opts = cfg.get("options") or {}
    poll_interval_default = int(opts.get("poll_interval_sec") or 15)
    poll_max_default = int(opts.get("poll_max_attempts") or 120)

    for i, j in enumerate(jobs, 1):
        if not bool(j.get("enabled", True)):
            continue

        name = str(j.get("name") or j.get("label") or f"post_job_{i:02d}")
        pkg = j.get("job_package_name")
        jdef = j.get("job_def_name")
        params = j.get("ess_parameters")

        if not (pkg and jdef and params):
            raise RuntimeError(
                f"post_transfer_jobs[{i}] missing job_package_name/job_def_name/ess_parameters.\n"
                f"Entry: {json_dump(j)}"
            )

        poll_interval = int(j.get("poll_interval_sec") or poll_interval_default)
        poll_max = int(j.get("poll_max_attempts") or poll_max_default)

        log("INFO", "Post-transfer ESS job", idx=i, name=name, job_def=jdef)

        if not execute:
            log("INFO", "Dry run: skipping post-transfer ESS submit", name=name)
            continue

        rid = ess_submit(
            fusion,
            str(pkg),
            str(jdef),
            str(params),
            label=f"post_transfer_{i:02d}_submit",
        )
        st = ess_poll(
            fusion,
            rid,
            poll_interval_sec=poll_interval,
            poll_max_attempts=poll_max,
            label=f"post_transfer_{i:02d}",
        )
        if st != "SUCCEEDED":
            raise RuntimeError(f"Post-transfer job '{name}' ended with {st} (rid={rid}).")
        log("INFO", "Post-transfer job completed", name=name, request_id=rid)

def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", required=True, help="Path to JSON config file.")
    ap.add_argument("--dry-run", action="store_true", help="No mutations (build/print only).")
    ap.add_argument("--execute", action="store_true", help="Execute against Fusion.")
    ap.add_argument("--mode", choices=["api", "fbdi"], default=None, help="Override config.mode.")
    ap.add_argument("--out-dir", default=None, help="Override options.out_dir.")
    ap.add_argument("--debug", action="store_true", help="Enable debug artifacts.")
    ap.add_argument("--debug-http", action="store_true", help="Also save raw HTTP bodies.")
    ap.add_argument("--timeout", type=int, default=120)
    ap.add_argument("--poll-interval", type=int, default=None)
    ap.add_argument("--poll-max", type=int, default=None)
    ap.add_argument("--no-verify-tls", action="store_true")
    ap.add_argument("--base-url", default=os.getenv("FUSION_BASE_URL"))
    ap.add_argument("--api-version", default=os.getenv("FUSION_API_VERSION", "11.13.18.05"))
    ap.add_argument("--bearer-token", default=None)
    ap.add_argument("--bearer-token-file", default=None)

    args = ap.parse_args()

    if not args.dry_run and not args.execute:
        die("Specify --dry-run or --execute")

    cfg_path = Path(args.config).expanduser().resolve()
    cfg = json.loads(read_text(cfg_path))

    mode = args.mode or str(cfg.get("mode") or "fbdi").lower().strip()
    if mode not in {"api", "fbdi"}:
        die("config.mode must be 'api' or 'fbdi' (or pass --mode).")

    options = cfg.get("options") or {}
    out_dir = Path(args.out_dir or options.get("out_dir") or "./out").expanduser().resolve()
    ensure_dir(out_dir)

    debug_enabled = bool(args.debug or options.get("debug", False))
    debug_dir = None
    if debug_enabled:
        debug_dir = ensure_dir(out_dir / f"_debug_{stamp()}")

    verify_tls = bool(options.get("verify_tls", True)) and not args.no_verify_tls

    poll_interval = int(args.poll_interval or options.get("poll_interval_sec") or 15)
    poll_max = int(args.poll_max or options.get("poll_max_attempts") or 120)
    # propagate into cfg so fbdi mode sees CLI overrides
    cfg.setdefault("options", {})
    cfg["options"]["poll_interval_sec"] = poll_interval
    cfg["options"]["poll_max_attempts"] = poll_max

    base_url = args.base_url or str((cfg.get("fusion") or {}).get("base_url") or "")
    if not base_url:
        die("Missing base URL. Set FUSION_BASE_URL or pass --base-url or set fusion.base_url in config.")
    api_version = args.api_version or str((cfg.get("fusion") or {}).get("api_version") or "")
    if not api_version:
        die("Missing api_version. Set FUSION_API_VERSION or pass --api-version or set fusion.api_version in config.")

    tok = load_bearer_token(args.bearer_token, args.bearer_token_file)

    fusion = FusionClient(
        base_url=base_url,
        api_version=api_version,
        bearer_token=tok,
        verify_tls=verify_tls,
        timeout_sec=int(args.timeout),
        debug_dir=debug_dir,
        debug_http=bool(args.debug_http),
    )

    log("INFO", "Run config", mode=mode, execute=bool(args.execute), out_dir=str(out_dir), debug=debug_enabled)
    log("INFO", "Fusion", base_url=base_url, api_version=api_version, verify_tls=verify_tls)

    try:
        if mode == "api":
            run_api_mode(fusion, cfg, execute=bool(args.execute))
        else:
            run_fbdi_mode(fusion, cfg, execute=bool(args.execute), out_dir=out_dir, debug=debug_enabled)

        # Optional: any additional ESS jobs after the transfer is created
        run_post_transfer_jobs(fusion, cfg, execute=bool(args.execute))
    except Exception as exc:
        log("ERROR", f"FAILED: {exc}")
        traceback.print_exc()
        return 1

    log("INFO", "DONE")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
