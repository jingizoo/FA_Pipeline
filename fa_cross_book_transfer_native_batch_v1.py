#!/usr/bin/env python3
"""
fa_cross_book_transfer_native_batch_v1.py

Goal:
- Business provides a simple JSON list of assets to transfer (book + asset number + destination book + date)
- Program:
  1) calls Fusion `processTransaction-getAssetInformation` to fetch asset_id + category_id + expense_ccid + location_ccid
  2) auto-populates destination attributes (optionally via mapping tables)
  3) generates the FixedAssetMassTransfersImportTemplate FBDI zip (CSV files)
  4) uploads via `importBulkData`
  5) submits ESS: Post Mass Transfers
  6) submits ESS: Create Accounting for source+destination ledgers
  7) prints requestIds + status payloads

Why still FBDI:
- Oracle documents bulk transfer to another book via the Transfer Assets spreadsheet / FBDI, not a dedicated REST "cross-book transfer" transaction.
"""

from __future__ import annotations

import argparse
import base64
import csv
import dataclasses
from dataclasses import dataclass
import io
import json
import os
import random
import string
import time
import zipfile
from typing import Any, Dict, List, Optional, Tuple

import requests


# ----------------------------
# Utilities
# ----------------------------

def die(msg: str) -> None:
    raise SystemExit(msg)


def make_batch_name(prefix: str) -> str:
    ts = time.strftime("%Y%m%d_%H%M%S")
    rand = "".join(random.choices(string.ascii_uppercase + string.digits, k=4))
    return f"{prefix}_{ts}_{rand}"


def _plkv(kv: Dict[str, Any]) -> str:
    """Build the curly-brace ParameterList string (NOT JSON)."""
    parts = [f"{k}: {v}" for k, v in kv.items() if v is not None]
    return "{" + ", ".join(parts) + "}"


def parse_pl(raw: Optional[str]) -> Dict[str, Any]:
    """Parse the ParameterList that comes back from erpintegrations."""
    if not raw:
        return {}
    try:
        return json.loads(raw)
    except Exception:
        return {"_raw": raw}


def _split_tbl(v: Any) -> List[str]:
    """
    Many *_TBL fields come back as comma-separated strings (sometimes with empty elements).
    Example: "3001,3001" or ",43019" or ","
    """
    if v is None:
        return []
    s = str(v)
    # Some payloads include leading/trailing commas
    parts = [p.strip() for p in s.split(",")]
    return [p for p in parts if p and p.upper() not in ("NULL", "#NULL")]


def _first_int_from_any(v: Any) -> Optional[int]:
    if v is None:
        return None
    if isinstance(v, (int, float)):
        return int(v)
    s = str(v).strip()
    if not s:
        return None
    # sometimes it's a CSV string -> take first non-empty
    parts = _split_tbl(s)
    if parts:
        s = parts[0]
    try:
        return int(s)
    except Exception:
        return None


# ----------------------------
# Config models
# ----------------------------

@dataclass(frozen=True)
class EnvCfg:
    base_url: str                 # ex: https://<pod>.fa.ocs.oraclecloud.com
    api_version: str              # ex: 11.13.18.05
    bearer_token_env: str = "FUSION_JWT"
    verify_tls: bool = True


@dataclass(frozen=True)
class FbdiCfg:
    # UCM document account for FA FBDI uploads
    document_account: str = "fin$/assets$/import$"

    # For generated zip mode (recommended for production): provide headers_json_path + field_map
    headers_json_path: Optional[str] = None

    # Or: use a prebuilt zip skeleton (created once from the XLSM). We'll overwrite the two CSV files inside it.
    # (This avoids having to maintain headers_json/field_map, but you still need ONE template zip.)
    template_zip_path: Optional[str] = None

    transfers_csv_name: str = "FA_TRANSFERS_T.csv"
    transfer_dists_csv_name: str = "FA_TRANSFER_DISTS_T.csv"

    # Map CSV headers -> canonical field keys
    field_map: Dict[str, Dict[str, str]] = dataclasses.field(default_factory=dict)

    posting_status_value: str = "NEW"


@dataclass(frozen=True)
class EssCfg:
    post_mass_transfers_pkg: str = "/oracle/apps/ess/financials/assets/tracking/massTransfers"
    post_mass_transfers_job: str = "PostMassTransfers"
    post_mass_transfers_params_template: str = "{src_book_type_code},{batch_name}"

    create_acctg_pkg: str = "/oracle/apps/ess/financials/subledgerAccounting/shared"
    create_acctg_job: str = "XLAACCPB"
    create_acctg_params_template: str = "Assets,{ledger_name},#NULL,{end_date},F,N,S,Y,Y,#NULL,N"


@dataclass(frozen=True)
class RunOptions:
    poll_seconds: int = 20
    poll_timeout_seconds: int = 60 * 60  # 1h


@dataclass(frozen=True)
class DefaultsCfg:
    src_book_type_code: str
    src_ledger_name: str
    dst_book_type_code: str
    dst_ledger_name: str
    transfer_date: str                         # YYYY-MM-DD
    transfer_type: str = "NET_BOOK_VALUE"
    keep_asset_number: bool = True

    # optional overrides (if not provided, we derive from source via API or mapping)
    dst_category_id: Optional[int] = None
    dst_expense_ccid: Optional[int] = None
    dst_location_id: Optional[int] = None
    dst_assigned_to_person_id: Optional[int] = None


@dataclass(frozen=True)
class TransferItem:
    # Business-facing identifiers
    src_asset_number: str
    # Optional per-item overrides (else defaults used)
    src_book_type_code: Optional[str] = None
    dst_book_type_code: Optional[str] = None
    transfer_date: Optional[str] = None
    transfer_type: Optional[str] = None
    keep_asset_number: Optional[bool] = None
    dst_asset_number: Optional[str] = None

    # Optional destination attribute overrides (else derived)
    dst_category_id: Optional[int] = None
    dst_expense_ccid: Optional[int] = None
    dst_location_id: Optional[int] = None
    dst_assigned_to_person_id: Optional[int] = None


@dataclass(frozen=True)
class MappingsCfg:
    # Optional mapping dictionaries: key is source ID, value is destination ID (both as strings in JSON)
    category_id: Dict[str, int] = dataclasses.field(default_factory=dict)
    expense_ccid: Dict[str, int] = dataclasses.field(default_factory=dict)
    location_id: Dict[str, int] = dataclasses.field(default_factory=dict)


@dataclass(frozen=True)
class AppCfg:
    environment: EnvCfg
    defaults: DefaultsCfg
    requests: List[TransferItem]
    mappings: MappingsCfg
    fbdi: FbdiCfg
    ess: EssCfg
    options: RunOptions


# ----------------------------
# Fusion REST client
# ----------------------------

class FusionClient:
    def __init__(self, env: EnvCfg):
        self.env = env
        token = os.environ.get(env.bearer_token_env)
        if not token:
            die(f"Missing bearer token env var {env.bearer_token_env}. Export it first.")
        self.token = token

    @property
    def base(self) -> str:
        return self.env.base_url.rstrip("/")

    def _headers(self) -> Dict[str, str]:
        return {
            "Authorization": f"Bearer {self.token}",
            "Content-Type": "application/vnd.oracle.adf.resourceitem+json",
            "Accept": "application/json",
        }

    def post(self, resource: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        url = f"{self.base}/fscmRestApi/resources/{self.env.api_version}/{resource}"
        r = requests.post(url, headers=self._headers(), json=payload, timeout=120, verify=self.env.verify_tls)
        if not r.ok:
            raise RuntimeError(f"POST {url} failed {r.status_code}: {r.text[:2000]}")
        return r.json()

    def get(self, path: str) -> Dict[str, Any]:
        # path can be "erpintegrations?finder=..."
        url = f"{self.base}/fscmRestApi/resources/{self.env.api_version}/{path}"
        r = requests.get(url, headers=self._headers(), timeout=120, verify=self.env.verify_tls)
        if not r.ok:
            raise RuntimeError(f"GET {url} failed {r.status_code}: {r.text[:2000]}")
        return r.json()


# ----------------------------
# API: asset info resolver
# ----------------------------

def get_asset_information(client: FusionClient, book_type_code: str, asset_number: str) -> Dict[str, Any]:
    payload = {
        "OperationName": "processTransaction-getAssetInformation",
        "ParameterList": _plkv({
            "P_ASSET_NUMBER": asset_number,
            "P_BOOK_TYPE_CODE": book_type_code,
        }),
    }
    resp = client.post("erpintegrations", payload)
    pl = parse_pl(resp.get("ParameterList"))
    return pl


def resolve_source_values(pl: Dict[str, Any]) -> Dict[str, Any]:
    """
    Extract the source IDs we can reuse:
      - asset_id
      - category_id
      - expense_ccid(s)
      - location_ccid(s)
    """
    asset_id = _first_int_from_any(pl.get("X_ASSET_ID"))
    if asset_id is None:
        # some payloads might use X_ASSET_ID_TBL or similar
        asset_id = _first_int_from_any(pl.get("X_ASSET_ID_TBL"))
    if asset_id is None:
        # fall back: some docs don't show it, but most payloads include it
        raise RuntimeError(f"Could not find asset_id in getAssetInformation ParameterList keys. Keys={list(pl.keys())[:40]}")

    category_id = _first_int_from_any(pl.get("X_CATEGORY_ID"))

    expense_ccids = _split_tbl(pl.get("X_EXPENSE_CCID_TBL")) or _split_tbl(pl.get("X_PAYABLES_CCID_TBL"))
    location_ids = _split_tbl(pl.get("X_LOCATION_CCID_TBL"))

    # If there are no *_TBL values, try non-TBL single values
    if not expense_ccids:
        v = pl.get("X_EXPENSE_CCID")
        if v is not None:
            expense_ccids = [str(v)]
    if not location_ids:
        v = pl.get("X_LOCATION_CCID")
        if v is not None:
            location_ids = [str(v)]

    # Units per distribution (optional)
    units = _split_tbl(pl.get("X_UNITS_ASSIGNED_TBL"))
    if not units:
        # fallback to overall units if present
        u = pl.get("X_UNITS")
        if u is not None:
            units = [str(u)]

    # Normalize list lengths (best-effort)
    n = max(len(expense_ccids), len(location_ids), len(units), 1)
    def pad(lst: List[str]) -> List[str]:
        if not lst:
            return [""] * n
        if len(lst) >= n:
            return lst[:n]
        return lst + [lst[-1]] * (n - len(lst))

    expense_ccids = pad(expense_ccids)
    location_ids = pad(location_ids)
    units = pad(units)

    return {
        "asset_id": asset_id,
        "category_id": category_id,
        "expense_ccids": expense_ccids,
        "location_ids": location_ids,
        "units": units,
    }


# ----------------------------
# FBDI ZIP building
# ----------------------------

def map_fields(header_to_canonical: Dict[str, str], row: Dict[str, Any]) -> Dict[str, Any]:
    """
    Convert canonical row dict -> dict keyed by actual CSV headers.
    header_to_canonical format:
      { "BATCH_NAME": "batch_name", "SRC_ASSET_ID": "src_asset_id", ... }
    """
    out: Dict[str, Any] = {}
    for header, canonical in header_to_canonical.items():
        out[header] = row.get(canonical)
    return out


def write_csv_bytes(headers: List[str], rows: List[Dict[str, Any]]) -> bytes:
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=headers, extrasaction="ignore", lineterminator="\n")
    w.writeheader()
    for r in rows:
        w.writerow(r)
    return buf.getvalue().encode("utf-8")


def build_zip_from_headers(
    *,
    headers_by_file: Dict[str, List[str]],
    transfers_csv_name: str,
    dists_csv_name: str,
    transfer_rows: List[Dict[str, Any]],
    dist_rows: List[Dict[str, Any]],
) -> Tuple[bytes, Dict[str, Any]]:
    """
    Build a minimal zip with just the 2 CSV files (matches what Fusion expects for this FBDI).
    If your pod expects additional manifest/control files, use template_zip_path mode instead.
    """
    zbuf = io.BytesIO()
    with zipfile.ZipFile(zbuf, "w", zipfile.ZIP_DEFLATED) as zf:
        t_hdrs = headers_by_file[transfers_csv_name]
        d_hdrs = headers_by_file[dists_csv_name]
        zf.writestr(transfers_csv_name, write_csv_bytes(t_hdrs, transfer_rows))
        zf.writestr(dists_csv_name, write_csv_bytes(d_hdrs, dist_rows))
    return zbuf.getvalue(), {
        "files": [transfers_csv_name, dists_csv_name],
        "transfer_rows": len(transfer_rows),
        "dist_rows": len(dist_rows),
    }


def build_zip_from_template(
    template_zip_path: str,
    *,
    transfers_csv_name: str,
    dists_csv_name: str,
    transfer_csv_bytes: bytes,
    dist_csv_bytes: bytes,
) -> Tuple[bytes, Dict[str, Any]]:
    """
    Use a prebuilt FBDI zip (created once from the XLSM) and overwrite the two CSV files inside it.
    This is the most robust approach because the template zip contains any required metadata files.
    """
    in_bytes = open(template_zip_path, "rb").read()
    zin = zipfile.ZipFile(io.BytesIO(in_bytes), "r")
    out_buf = io.BytesIO()
    with zipfile.ZipFile(out_buf, "w", zipfile.ZIP_DEFLATED) as zout:
        for item in zin.infolist():
            name = item.filename
            if name == transfers_csv_name:
                zout.writestr(name, transfer_csv_bytes)
            elif name == dists_csv_name:
                zout.writestr(name, dist_csv_bytes)
            else:
                zout.writestr(name, zin.read(name))
    zin.close()
    return out_buf.getvalue(), {
        "template_zip": template_zip_path,
        "overwritten": [transfers_csv_name, dists_csv_name],
    }


def build_fbdi_zip(
    cfg: AppCfg,
    *,
    batch_name: str,
    transfer_rows_canon: List[Dict[str, Any]],
    dist_rows_canon: List[Dict[str, Any]],
) -> Tuple[bytes, Dict[str, Any]]:
    fbdi = cfg.fbdi

    if fbdi.template_zip_path:
        # Build CSV bytes based on template headers (extract from template zip)
        headers_by_file = extract_headers_from_fbdi_zip(fbdi.template_zip_path)
        if fbdi.transfers_csv_name not in headers_by_file or fbdi.transfer_dists_csv_name not in headers_by_file:
            die(
                f"Template zip doesn't contain expected CSV names. "
                f"Need {fbdi.transfers_csv_name} and {fbdi.transfer_dists_csv_name}. "
                f"Found: {list(headers_by_file.keys())}"
            )
        # Map canonical->actual headers if field_map provided, else assume canonical keys already match headers
        if fbdi.field_map:
            transfer_rows = [map_fields(fbdi.field_map["transfers"], r) for r in transfer_rows_canon]
            dist_rows = [map_fields(fbdi.field_map["transfer_dists"], r) for r in dist_rows_canon]
        else:
            transfer_rows = transfer_rows_canon
            dist_rows = dist_rows_canon

        t_bytes = write_csv_bytes(headers_by_file[fbdi.transfers_csv_name], transfer_rows)
        d_bytes = write_csv_bytes(headers_by_file[fbdi.transfer_dists_csv_name], dist_rows)
        return build_zip_from_template(
            fbdi.template_zip_path,
            transfers_csv_name=fbdi.transfers_csv_name,
            dists_csv_name=fbdi.transfer_dists_csv_name,
            transfer_csv_bytes=t_bytes,
            dist_csv_bytes=d_bytes,
        )

    # Generated mode needs headers_json_path + field_map
    if not fbdi.headers_json_path:
        die("fbdi.headers_json_path OR fbdi.template_zip_path must be set.")

    headers_by_file = json.loads(open(fbdi.headers_json_path, "r", encoding="utf-8").read())
    if fbdi.transfers_csv_name not in headers_by_file or fbdi.transfer_dists_csv_name not in headers_by_file:
        die(
            f"headers_json missing expected CSV names. "
            f"Need {fbdi.transfers_csv_name} and {fbdi.transfer_dists_csv_name}. "
            f"Found: {list(headers_by_file.keys())}"
        )
    if not fbdi.field_map:
        die("Generated zip mode requires fbdi.field_map mapping headers->canonical keys.")

    transfer_rows = [map_fields(fbdi.field_map["transfers"], r) for r in transfer_rows_canon]
    dist_rows = [map_fields(fbdi.field_map["transfer_dists"], r) for r in dist_rows_canon]

    return build_zip_from_headers(
        headers_by_file=headers_by_file,
        transfers_csv_name=fbdi.transfers_csv_name,
        dists_csv_name=fbdi.transfer_dists_csv_name,
        transfer_rows=transfer_rows,
        dist_rows=dist_rows,
    )


def extract_headers_from_fbdi_zip(zip_path: str) -> Dict[str, List[str]]:
    """
    Read the first row of each CSV in the zip and return headers.
    """
    out: Dict[str, List[str]] = {}
    with zipfile.ZipFile(zip_path, "r") as zf:
        for name in zf.namelist():
            if not name.lower().endswith(".csv"):
                continue
            raw = zf.read(name)
            # decode best-effort
            txt = raw.decode("utf-8", errors="replace")
            first = txt.splitlines()[0] if txt else ""
            headers = [h.strip() for h in first.split(",")]
            out[name] = headers
    return out


# ----------------------------
# ESS + Import helpers
# ----------------------------

def import_bulk_data(client: FusionClient, zip_bytes: bytes, file_name: str, document_account: str) -> Dict[str, Any]:
    payload = {
        "OperationName": "importBulkData",
        "DocumentContent": base64.b64encode(zip_bytes).decode("ascii"),
        "FileName": file_name,
        "DocumentAccount": document_account,
        "ContentType": "zip",
        "Comments": f"Native cross-book transfer {file_name}",
    }
    return client.post("erpintegrations", payload)


def upload_with_fallback_accounts(client: FusionClient, zip_bytes: bytes, file_name: str, primary_account: str) -> Tuple[Dict[str, Any], str]:
    candidates = [primary_account]
    if primary_account != "fin$/fixedAsset$/import$":
        candidates.append("fin$/fixedAsset$/import$")
    if primary_account != "fin$/assets$/import$":
        candidates.append("fin$/assets$/import$")

    last_err: Optional[Exception] = None
    for acc in candidates:
        try:
            resp = import_bulk_data(client, zip_bytes, file_name, acc)
            return resp, acc
        except Exception as ex:
            last_err = ex
            continue
    raise RuntimeError(f"All DocumentAccount attempts failed: {candidates}. Last error: {last_err}")


def _extract_request_id_from_submit(resp: Dict[str, Any]) -> int:
    """
    Some pods return ReqstId=-1 but embed the real request id inside RequestStatus JSON:
      "RequestStatus": "{\"JOBS\":{\"REQUESTID\":\"3571918\", ...}}"
    """
    # 1) try ReqstId
    try:
        rid = int(resp.get("ReqstId", -1))
    except Exception:
        rid = -1
    if rid and rid > 0:
        return rid

    # 2) try RequestStatus JSON
    rs = resp.get("RequestStatus")
    rs_obj: Any = None
    if isinstance(rs, str) and rs.strip():
        try:
            rs_obj = json.loads(rs)
        except Exception:
            rs_obj = None
    elif isinstance(rs, dict):
        rs_obj = rs

    if isinstance(rs_obj, dict):
        jobs = rs_obj.get("JOBS") or rs_obj.get("jobs") or rs_obj.get("Job") or rs_obj.get("JOB")
        if isinstance(jobs, dict):
            for k in ("REQUESTID", "requestId", "RequestId"):
                if k in jobs:
                    try:
                        return int(jobs[k])
                    except Exception:
                        pass

    return -1


def submit_ess_job(client: FusionClient, job_package: str, job_def: str, ess_params: str) -> int:
    payload = {
        "OperationName": "submitESSJobRequest",
        "JobPackageName": job_package,
        "JobDefName": job_def,
        "ESSParameters": ess_params,
    }
    resp = client.post("erpintegrations", payload)
    return _extract_request_id_from_submit(resp)


FINAL_KEYS = ("SUCCEEDED", "ERROR", "WARNING", "CANCELED", "CANCELLED")


def poll_ess_job(client: FusionClient, request_id: int, poll_seconds: int, timeout_seconds: int) -> Dict[str, Any]:
    deadline = time.time() + timeout_seconds
    last: Dict[str, Any] = {}
    while time.time() < deadline:
        data = client.get(f"erpintegrations?finder=ESSExecutionDetailsRF;requestId={request_id}")
        last = data
        rs_str = ""
        try:
            item0 = data.get("items", [])[0]
            rs = item0.get("RequestStatus")
            rs_str = rs if isinstance(rs, str) else json.dumps(rs)
        except Exception:
            rs_str = ""
        if any(k in rs_str for k in FINAL_KEYS):
            return data
        time.sleep(poll_seconds)
    raise TimeoutError(
        f"ESS request {request_id} did not complete within {timeout_seconds}s. "
        f"Last: {json.dumps(last, indent=2)[:2000]}"
    )


# ----------------------------
# Row building (canonical)
# ----------------------------

def apply_mappings(cfg: AppCfg, *, src_category_id: Optional[int], src_expense_ccid: str, src_location_id: str) -> Tuple[Optional[int], Optional[int], Optional[int]]:
    """
    Return mapped (category_id, expense_ccid, location_id) for destination.
    """
    cat = None
    if src_category_id is not None:
        cat = cfg.mappings.category_id.get(str(src_category_id))

    exp = cfg.mappings.expense_ccid.get(str(src_expense_ccid))
    loc = cfg.mappings.location_id.get(str(src_location_id))
    return cat, exp, loc


def build_rows_for_requests(cfg: AppCfg, client: FusionClient, batch_name: str) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    transfer_rows: List[Dict[str, Any]] = []
    dist_rows: List[Dict[str, Any]] = []

    for item in cfg.requests:
        src_book = item.src_book_type_code or cfg.defaults.src_book_type_code
        dst_book = item.dst_book_type_code or cfg.defaults.dst_book_type_code
        transfer_date = item.transfer_date or cfg.defaults.transfer_date
        transfer_type = item.transfer_type or cfg.defaults.transfer_type
        keep_asset_number = item.keep_asset_number if item.keep_asset_number is not None else cfg.defaults.keep_asset_number

        pl = get_asset_information(client, src_book, item.src_asset_number)
        src_vals = resolve_source_values(pl)

        src_asset_id = src_vals["asset_id"]
        src_category_id = src_vals["category_id"]
        exp_ccids = src_vals["expense_ccids"]
        loc_ids = src_vals["location_ids"]

        # Destination base defaults
        dst_category_id = item.dst_category_id or cfg.defaults.dst_category_id
        dst_expense_ccid_default = item.dst_expense_ccid or cfg.defaults.dst_expense_ccid
        dst_location_id_default = item.dst_location_id or cfg.defaults.dst_location_id
        dst_assigned_to_person_id = item.dst_assigned_to_person_id or cfg.defaults.dst_assigned_to_person_id

        # If not explicitly set, map/derive from source
        mapped_cat, _, _ = apply_mappings(cfg, src_category_id=src_category_id, src_expense_ccid=exp_ccids[0], src_location_id=loc_ids[0])
        if dst_category_id is None:
            dst_category_id = mapped_cat or src_category_id

        # Asset number
        dst_asset_number = item.dst_asset_number
        if dst_asset_number is None and keep_asset_number:
            dst_asset_number = item.src_asset_number

        # Transfer header row (one per asset)
        transfer_rows.append({
            "batch_name": batch_name,
            "src_asset_id": src_asset_id,
            "src_book_type_code": src_book,
            "dst_book_type_code": dst_book,
            "transfer_date": transfer_date,
            "transfer_type": transfer_type,
            "posting_status": cfg.fbdi.posting_status_value,
            "keep_asset_number": "Y" if keep_asset_number else "N",
            "dst_asset_number": dst_asset_number,
        })

        # Distribution rows (one per distribution line, best-effort)
        for (src_exp, src_loc) in zip(exp_ccids, loc_ids):
            mapped_cat, mapped_exp, mapped_loc = apply_mappings(cfg, src_category_id=src_category_id, src_expense_ccid=src_exp, src_location_id=src_loc)

            dst_exp = dst_expense_ccid_default or mapped_exp or _first_int_from_any(src_exp)
            dst_loc = dst_location_id_default or mapped_loc or _first_int_from_any(src_loc)

            dist_rows.append({
                "batch_name": batch_name,
                "src_asset_id": src_asset_id,
                "src_book_type_code": src_book,
                "dst_book_type_code": dst_book,
                "dst_category_id": dst_category_id,
                "dst_expense_ccid": dst_exp,
                "dst_location_id": dst_loc,
                "dst_assigned_to_person_id": dst_assigned_to_person_id,
                "dst_new_units": -1,  # -1 = keep units / transfer all units (template behaviour)
            })

    return transfer_rows, dist_rows


# ----------------------------
# End-to-end flow
# ----------------------------

def run(cfg: AppCfg) -> None:
    client = FusionClient(cfg.environment)
    batch_name = make_batch_name("BOOK_XFER")

    # 0) Build rows
    transfer_rows, dist_rows = build_rows_for_requests(cfg, client, batch_name)

    # 1) Build zip
    zip_bytes, dbg = build_fbdi_zip(cfg, batch_name=batch_name, transfer_rows_canon=transfer_rows, dist_rows_canon=dist_rows)
    print(json.dumps({"batch_name": batch_name, "zip_debug": dbg}, indent=2))

    # 2) Upload zip
    print("=== 1) Upload Mass Transfers (FBDI) zip ===")
    upload_resp, used_acc = upload_with_fallback_accounts(client, zip_bytes, f"{batch_name}.zip", cfg.fbdi.document_account)
    print(json.dumps({"document_account_used": used_acc, "upload_resp": upload_resp}, indent=2)[:4000])

    # 3) Post Mass Transfers
    print("=== 2) Post Mass Transfers ===")
    ess_params = cfg.ess.post_mass_transfers_params_template.format(src_book_type_code=cfg.defaults.src_book_type_code, batch_name=batch_name)
    req_id = submit_ess_job(client, cfg.ess.post_mass_transfers_pkg, cfg.ess.post_mass_transfers_job, ess_params)
    if req_id <= 0:
        die("submitESSJobRequest did not return a requestId (check job path/def + privileges + params).")
    print(f"Post Mass Transfers requestId={req_id}")
    post_status = poll_ess_job(client, req_id, cfg.options.poll_seconds, cfg.options.poll_timeout_seconds)
    print(json.dumps(post_status, indent=2)[:4000])

    # 4) Create Accounting (src + dst ledgers)
    print("=== 3) Create Accounting (Source + Destination ledgers) ===")
    end_date = cfg.defaults.transfer_date
    for ledger in (cfg.defaults.src_ledger_name, cfg.defaults.dst_ledger_name):
        ca_params = cfg.ess.create_acctg_params_template.format(ledger_name=ledger, end_date=end_date)
        ca_req = submit_ess_job(client, cfg.ess.create_acctg_pkg, cfg.ess.create_acctg_job, ca_params)
        if ca_req <= 0:
            die("submitESSJobRequest did not return a requestId for Create Accounting (check privileges + param order).")
        print(f"Create Accounting ledger={ledger} requestId={ca_req}")
        ca_status = poll_ess_job(client, ca_req, cfg.options.poll_seconds, cfg.options.poll_timeout_seconds)
        print(json.dumps(ca_status, indent=2)[:4000])

    print("DONE. Batch:", batch_name)


def load_cfg(path: str) -> AppCfg:
    raw = json.loads(open(path, "r", encoding="utf-8").read())
    env = EnvCfg(**raw["environment"])
    defaults = DefaultsCfg(**raw["defaults"])
    reqs = [TransferItem(**r) for r in raw["requests"]]
    mappings = MappingsCfg(**raw.get("mappings", {}))
    fbdi = FbdiCfg(**raw.get("fbdi", {}))
    ess = EssCfg(**raw.get("ess", {}))
    options = RunOptions(**raw.get("options", {}))
    return AppCfg(environment=env, defaults=defaults, requests=reqs, mappings=mappings, fbdi=fbdi, ess=ess, options=options)


def main(argv: Optional[List[str]] = None) -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--config", required=True, help="Path to config JSON")

    # Helper: extract headers from a sample zip (created once from FixedAssetMassTransfersImportTemplate.xlsm)
    p.add_argument("--extract-headers", help="Optional: path to a sample/template FBDI zip to extract CSV headers")
    p.add_argument("--write-headers-json", help="Optional: output JSON path for extracted headers")

    args = p.parse_args(argv)

    if args.extract_headers:
        headers = extract_headers_from_fbdi_zip(args.extract_headers)
        out = args.write_headers_json or "fa_mass_transfers_headers.json"
        with open(out, "w", encoding="utf-8") as f:
            json.dump(headers, f, indent=2)
        print(f"Wrote headers to {out}")
        return 0

    cfg = load_cfg(args.config)
    run(cfg)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
