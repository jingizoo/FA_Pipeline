#!/usr/bin/env python3
"""
fa_cross_book_transfer_native_working_v2.py
------------------------------------------
Native Oracle Fusion FA cross-book transfer in bulk via *Mass Transfers (BOOK TRANSFER)* FBDI.

This program is designed to be "production-shape" and to FAIL FAST with concrete errors.

What it does
------------
1) Builds an FBDI ZIP by taking a *template-generated* ZIP (from FixedAssetMassTransfersImportTemplate.xlsm)
   and overwriting the two CSVs inside it with rows derived from your JSON request list.

   - It automatically discovers the actual CSV entry names inside the template ZIP (handles folder prefixes).
   - It validates the output ZIP is NOT empty and that both CSVs have at least 1 data row.
   - It validates that sample markers (e.g., "IBM IMPLEMENTATION") are NOT present after overwrite.

2) Uploads the ZIP via ERP Integrations REST:
     OperationName = importBulkData

3) (Optional but recommended) Submits ESS "Load Interface File for Import" to load CSV rows into FA interface tables.

4) Submits ESS "Post Mass Transfers" to create the FA book transfer transactions.

5) (Optional) Submits ESS Create Accounting (XLAACCPB) for source + destination ledgers OR you can do it manually.

Key requirement
---------------
This uses the native "Book Transfer" engine (not retireAsset/addAsset workaround).
It aligns with "Book Transfer" event classification and NBV no gain/loss behavior *when your setup supports it*.

You MUST provide:
- a real template zip path (generated from the XLSM with macros enabled),
- correct ESS job coordinates and parameter strings for your pod (copy from UI network trace).

Usage
-----
Dry-run (build zip + validate only):
  python fa_cross_book_transfer_native_working_v2.py --config demo.json --dry-run --out-dir _out_fbdi

Execute:
  python fa_cross_book_transfer_native_working_v2.py --config demo.json --execute --out-dir _out_fbdi

Config schema is included at bottom as SAMPLE_CONFIG.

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
import uuid
import zipfile
from typing import Any, Dict, List, Optional, Tuple

import requests


# -----------------------------
# Utilities
# -----------------------------

def log(msg: str) -> None:
    ts = dt.datetime.now().strftime("%H:%M:%S")
    print(f"[{ts}] {msg}")


def die(msg: str) -> None:
    raise SystemExit(msg)


def norm(s: str) -> str:
    return "".join(ch.lower() for ch in (s or "") if ch.isalnum())


def read_json(path: str) -> Dict[str, Any]:
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def ensure_dir(p: str) -> None:
    os.makedirs(p, exist_ok=True)


def now_stamp() -> str:
    return dt.datetime.utcnow().strftime("%Y%m%d_%H%M%S")


# -----------------------------
# Fusion REST client
# -----------------------------

class Fusion:
    def __init__(self, base_url: str, api_version: str, token: str, verify_tls: bool = True, timeout_sec: int = 180):
        self.base_url = base_url.rstrip("/")
        self.api_version = api_version.strip("/")
        self.verify_tls = verify_tls
        self.timeout_sec = timeout_sec
        self.s = requests.Session()
        self.s.headers.update({
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/vnd.oracle.adf.resourceitem+json",
            "Accept": "application/json",
        })

    def _url(self, path: str) -> str:
        return f"{self.base_url}/fscmRestApi/resources/{self.api_version}/{path.lstrip('/')}"

    def post_erpintegrations(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        url = self._url("erpintegrations")
        r = self.s.post(url, json=payload, verify=self.verify_tls, timeout=self.timeout_sec)
        try:
            data = r.json()
        except Exception:
            raise RuntimeError(f"POST {url} failed HTTP {r.status_code}: {r.text[:2000]}")
        if r.status_code not in (200, 201):
            raise RuntimeError(f"POST {url} failed HTTP {r.status_code}: {json.dumps(data, indent=2)[:4000]}")
        return data

    def get_erpintegrations(self, query: str) -> Dict[str, Any]:
        url = self._url("erpintegrations") + query
        r = self.s.get(url, verify=self.verify_tls, timeout=self.timeout_sec)
        try:
            data = r.json()
        except Exception:
            raise RuntimeError(f"GET {url} failed HTTP {r.status_code}: {r.text[:2000]}")
        if r.status_code != 200:
            raise RuntimeError(f"GET {url} failed HTTP {r.status_code}: {json.dumps(data, indent=2)[:4000]}")
        return data


# -----------------------------
# ESS helpers (robust ReqstId extraction)
# -----------------------------

def extract_request_id(resp: Dict[str, Any]) -> int:
    """
    Oracle sometimes returns ReqstId=-1 but embeds the real request id inside RequestStatus JSON.
    This handles:
      - resp['ReqstId'] as str/int
      - resp['RequestStatus'] as JSON string with JOBS list/dict containing REQUESTID
    """
    raw = resp.get("ReqstId") or resp.get("ReqstID") or resp.get("RequestId") or resp.get("REQUESTID")
    try:
        rid = int(str(raw).strip())
        if rid > 0:
            return rid
    except Exception:
        pass

    rs = resp.get("RequestStatus")
    if isinstance(rs, str) and rs.strip().startswith("{"):
        try:
            obj = json.loads(rs)
            jobs = obj.get("JOBS")
            cand: List[Dict[str, Any]] = []
            if isinstance(jobs, dict):
                cand = [jobs]
            elif isinstance(jobs, list):
                cand = [j for j in jobs if isinstance(j, dict)]
            for j in cand:
                for k in ("REQUESTID", "RequestId", "requestId"):
                    if k in j:
                        try:
                            rid2 = int(str(j[k]).strip())
                            if rid2 > 0:
                                return rid2
                        except Exception:
                            continue
        except Exception:
            pass

    return -1


def ess_submit(fusion: Fusion, job_package: str, job_def: str, params: str) -> int:
    payload = {
        "OperationName": "submitESSJobRequest",
        "JobPackageName": job_package,
        "JobDefName": job_def,
        "ESSParameters": params,
    }
    log(f"ESS submit job={job_def} pkg={job_package} params={params}")
    resp = fusion.post_erpintegrations(payload)
    rid = extract_request_id(resp)
    log(f"ESS submit response rid={rid} (raw ReqstId={resp.get('ReqstId')})")
    if rid <= 0:
        raise RuntimeError(f"submitESSJobRequest did not return a usable requestId.\n{json.dumps(resp, indent=2)[:4000]}")
    return rid


def ess_status_rf(fusion: Fusion, request_id: int) -> Dict[str, Any]:
    data = fusion.get_erpintegrations(f"?finder=ESSExecutionDetailsRF;requestId={request_id}")
    item0 = (data.get("items") or [{}])[0]
    rs = item0.get("RequestStatus")
    out = {"request_id": request_id, "status": None, "jobname": None, "jobpath": None, "raw": rs}
    if isinstance(rs, str) and rs.strip().startswith("{"):
        try:
            obj = json.loads(rs)
            jobs = obj.get("JOBS")
            j0 = None
            if isinstance(jobs, list) and jobs:
                j0 = jobs[0]
            elif isinstance(jobs, dict):
                j0 = jobs
            if isinstance(j0, dict):
                out["status"] = j0.get("STATUS")
                out["jobname"] = j0.get("JOBNAME")
                out["jobpath"] = j0.get("JOBPATH")
        except Exception:
            pass
    return out


def ess_poll(fusion: Fusion, request_id: int, poll_sec: int = 15, timeout_sec: int = 3600) -> Dict[str, Any]:
    deadline = time.time() + timeout_sec
    last = {}
    while time.time() < deadline:
        st = ess_status_rf(fusion, request_id)
        last = st
        log(f"ESS poll rid={request_id} status={st.get('status')} job={st.get('jobname')}")
        if (st.get("status") or "").upper() in {"SUCCEEDED", "ERROR", "WARNING", "CANCELLED", "CANCELED"}:
            return st
        time.sleep(poll_sec)
    raise TimeoutError(f"ESS request {request_id} did not finish within {timeout_sec}s. Last={last}")


# -----------------------------
# FBDI ZIP builder (overwrites sample rows correctly)
# -----------------------------

def zip_list(path: str) -> List[str]:
    with zipfile.ZipFile(path, "r") as z:
        return z.namelist()


def pick_entry_by_suffix(names: List[str], suffixes: List[str]) -> Optional[str]:
    """
    Pick the first entry in names that endswith any suffix (case-insensitive).
    Handles folder prefixes.
    """
    upper = [n.upper() for n in names]
    for sfx in suffixes:
        sfxu = sfx.upper()
        # exact
        for i, n in enumerate(upper):
            if n == sfxu:
                return names[i]
        # suffix
        for i, n in enumerate(upper):
            if n.endswith(sfxu):
                return names[i]
    return None


def read_csv_headers_from_zip(z: zipfile.ZipFile, entry: str) -> List[str]:
    raw = z.read(entry)
    text = raw.decode("utf-8-sig", errors="replace")
    reader = csv.reader(io.StringIO(text))
    header = next(reader, None)
    if not header:
        raise RuntimeError(f"CSV {entry} has no header row")
    return header


def find_header(headers: List[str], aliases: List[str]) -> Optional[str]:
    hmap = {norm(h): h for h in headers}
    # exact
    for a in aliases:
        an = norm(a)
        if an in hmap:
            return hmap[an]
    # contains
    for h in headers:
        hn = norm(h)
        for a in aliases:
            an = norm(a)
            if an and an in hn:
                return h
    return None


def build_csv_bytes(headers: List[str], rows: List[Dict[str, Any]]) -> bytes:
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    w.writerow(headers)
    for row in rows:
        out = []
        for h in headers:
            v = row.get(h, "")
            if v is None:
                v = ""
            out.append(str(v))
        w.writerow(out)
    return buf.getvalue().encode("utf-8")


def generate_rows_from_config(cfg: Dict[str, Any], batch_name: str, transfers_headers: List[str], dists_headers: List[str]) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    defaults = cfg.get("defaults", {})
    dist_def = cfg.get("distribution_defaults", {})
    requests_list = cfg.get("requests") or []
    if not requests_list:
        raise RuntimeError("config.requests must contain at least 1 asset request")

    # header bindings
    # transfers
    h_batch_t = find_header(transfers_headers, ["Batch Name", "* Batch Name", "BATCH_NAME"])
    h_book_t  = find_header(transfers_headers, ["Asset Book", "* Asset Book", "ASSET_BOOK", "Source Asset Book"])
    h_asset_t = find_header(transfers_headers, ["Asset Number", "* Asset Number", "ASSET_NUMBER"])
    h_trxtype_t = find_header(transfers_headers, ["Transaction Type", "* Transaction Type"])
    h_dst_book_t = find_header(transfers_headers, ["Destination Asset Book", "Destination Book", "To Asset Book"])
    h_tdate_t = find_header(transfers_headers, ["Transfer Date", "Transaction Date", "* Transfer Date", "* Transaction Date"])
    h_ttype_t = find_header(transfers_headers, ["Transfer Type", "TRANSFER_TYPE"])
    h_keep_t = find_header(transfers_headers, ["Keep Asset Number", "KEEP_ASSET_NUMBER"])
    h_dst_asset_t = find_header(transfers_headers, ["Destination Asset Number", "To Asset Number"])

    # dists
    h_batch_d = find_header(dists_headers, ["Batch Name", "* Batch Name", "BATCH_NAME"])
    h_book_d  = find_header(dists_headers, ["Asset Book", "* Asset Book", "ASSET_BOOK"])
    h_asset_d = find_header(dists_headers, ["Asset Number", "* Asset Number", "ASSET_NUMBER"])
    h_trxtype_d = find_header(dists_headers, ["Transaction Type", "* Transaction Type"])
    h_units_d = find_header(dists_headers, ["New Units", "NEW_UNITS"])
    h_email_d = find_header(dists_headers, ["Employee Email Address", "EMPLOYEE_EMAIL_ADDRESS"])

    # segments
    loc_headers = {}
    for i in range(1, 8):
        h = find_header(dists_headers, [f"Asset Location Segment{i}", f"ASSET_LOCATION_SEGMENT{i}"])
        if h:
            loc_headers[i] = h
    exp_headers = {}
    for i in range(1, 7):
        h = find_header(dists_headers, [f"Depreciation Expense Account Segment{i}", f"DEPR_EXP_ACCOUNT_SEGMENT{i}"])
        if h:
            exp_headers[i] = h

    # required minimal fields
    if not (h_batch_t and h_book_t and h_asset_t and h_dst_book_t and h_tdate_t):
        raise RuntimeError(
            "Template transfers CSV is missing one or more required columns. "
            f"Found headers: {transfers_headers}"
        )
    if not (h_batch_d and h_book_d and h_asset_d):
        raise RuntimeError(
            "Template distributions CSV is missing one or more required columns. "
            f"Found headers: {dists_headers}"
        )

    transfers_rows: List[Dict[str, Any]] = []
    dists_rows: List[Dict[str, Any]] = []

    for r in requests_list:
        src_book = r.get("src_asset_book") or defaults.get("src_book_type_code")
        dst_book = r.get("dst_asset_book") or defaults.get("dst_book_type_code")
        asset_number = r.get("asset_number") or r.get("src_asset_number")
        tdate = r.get("transfer_date") or defaults.get("transfer_date")
        if not (src_book and dst_book and asset_number and tdate):
            raise RuntimeError(f"Each request needs src_asset_book, dst_asset_book, asset_number, transfer_date. Bad request: {r}")

        transfer_type = r.get("transfer_type") or defaults.get("transfer_type") or "NET_BOOK_VALUE"
        keep_asset_number = r.get("keep_asset_number")
        if keep_asset_number is None:
            keep_asset_number = defaults.get("keep_asset_number", False)
        keep_val = "Y" if bool(keep_asset_number) else "N"
        dst_asset_number = r.get("dst_asset_number")

        # --- transfers row ---
        tr: Dict[str, Any] = {}
        tr[h_batch_t] = batch_name
        tr[h_book_t] = src_book
        tr[h_asset_t] = str(asset_number)
        tr[h_dst_book_t] = dst_book
        tr[h_tdate_t] = tdate
        if h_trxtype_t:
            # Many templates expect "BOOK TRANSFER" for cross book transfer
            tr[h_trxtype_t] = r.get("transaction_type") or defaults.get("transaction_type") or "BOOK TRANSFER"
        if h_ttype_t:
            tr[h_ttype_t] = transfer_type
        if h_keep_t:
            tr[h_keep_t] = keep_val
        if h_dst_asset_t and dst_asset_number:
            tr[h_dst_asset_t] = dst_asset_number

        transfers_rows.append(tr)

        # --- dists row ---
        dr: Dict[str, Any] = {}
        dr[h_batch_d] = batch_name
        dr[h_book_d] = src_book
        dr[h_asset_d] = str(asset_number)
        if h_trxtype_d:
            dr[h_trxtype_d] = r.get("transaction_type") or defaults.get("transaction_type") or "BOOK TRANSFER"
        if h_units_d:
            dr[h_units_d] = r.get("new_units") or dist_def.get("new_units") or "-1"
        if h_email_d:
            email_val = r.get("employee_email_address") or dist_def.get("employee_email_address") or ""
            if email_val:
                dr[h_email_d] = email_val

        # location segs
        for i, h in loc_headers.items():
            key = f"asset_location_segment{i}"
            val = r.get(key) or dist_def.get(key) or ""
            if val != "":
                dr[h] = val

        # expense segs
        for i, h in exp_headers.items():
            key = f"depreciation_expense_account_segment{i}"
            val = r.get(key) or dist_def.get(key) or ""
            if val != "":
                dr[h] = val

        dists_rows.append(dr)

    return transfers_rows, dists_rows


def build_fbdi_zip(cfg: Dict[str, Any], batch_name: str) -> Tuple[bytes, Dict[str, Any], str, str]:
    fbdi = cfg.get("fbdi", {})
    template_zip = fbdi.get("template_zip_path")
    if not template_zip or not os.path.exists(template_zip):
        raise RuntimeError(f"fbdi.template_zip_path not found: {template_zip}")

    names = zip_list(template_zip)
    if not names:
        raise RuntimeError("Template ZIP has 0 entries. Likely the XLSM macros were blocked; regenerate the zip with macros enabled.")

    transfers_entry = pick_entry_by_suffix(names, fbdi.get("transfers_suffixes") or [
        "FA_TRANSFERS_T.csv",
        "FA_BOOK_TRANSFERS_INT_T.csv",
        "FA_BOOK_TRANSFERS_T.csv",
    ])
    dists_entry = pick_entry_by_suffix(names, fbdi.get("dists_suffixes") or [
        "FA_TRANSFER_DISTS_T.csv",
        "FA_BOOK_TRANSFER_DISTS_INT_T.csv",
        "FA_BOOK_TRANSFER_DISTS_T.csv",
    ])

    if not transfers_entry or not dists_entry:
        raise RuntimeError(
            "Could not identify transfers/dists CSV entries inside template zip. "
            f"Template entries:\n{names}"
        )

    # read headers from the template CSVs
    with zipfile.ZipFile(template_zip, "r") as zin:
        transfers_headers = read_csv_headers_from_zip(zin, transfers_entry)
        dists_headers = read_csv_headers_from_zip(zin, dists_entry)

    # build rows using exact header strings
    transfer_rows, dist_rows = generate_rows_from_config(cfg, batch_name, transfers_headers, dists_headers)

    transfers_bytes = build_csv_bytes(transfers_headers, transfer_rows)
    dists_bytes = build_csv_bytes(dists_headers, dist_rows)

    # output zip: copy all entries except the two CSVs, then write replacements LAST
    out_mem = io.BytesIO()
    with zipfile.ZipFile(template_zip, "r") as zin, zipfile.ZipFile(out_mem, "w", zipfile.ZIP_DEFLATED) as zout:
        for info in zin.infolist():
            if info.filename in (transfers_entry, dists_entry):
                continue
            zout.writestr(info, zin.read(info.filename))
        zout.writestr(transfers_entry, transfers_bytes)
        zout.writestr(dists_entry, dists_bytes)

    zip_bytes = out_mem.getvalue()

    dbg = {
        "template_zip": template_zip,
        "template_entries_count": len(names),
        "transfers_entry": transfers_entry,
        "dists_entry": dists_entry,
        "batch_name": batch_name,
        "rows": {"transfers": len(transfer_rows), "dists": len(dist_rows)},
        "zip_size_bytes": len(zip_bytes),
    }
    return zip_bytes, dbg, transfers_entry, dists_entry


def validate_built_zip(zip_bytes: bytes, transfers_entry: str, dists_entry: str, batch_name: str, cfg: Dict[str, Any]) -> None:
    if len(zip_bytes) < 300:
        raise RuntimeError(f"Generated zip bytes too small ({len(zip_bytes)}). Not a real zip.")

    fbdi = cfg.get("fbdi", {})
    sample_markers = fbdi.get("sample_markers") or ["IBM IMPLEMENTATION", "VISION SOURCE", "TEST_11"]

    with zipfile.ZipFile(io.BytesIO(zip_bytes), "r") as z:
        names = z.namelist()
        if transfers_entry not in names or dists_entry not in names:
            raise RuntimeError(f"Generated zip missing required CSV entries. Names={names}")

        for entry, label in [(transfers_entry, "transfers"), (dists_entry, "dists")]:
            text = z.read(entry).decode("utf-8-sig", errors="replace")
            lines = [ln for ln in text.splitlines() if ln.strip() != ""]
            if len(lines) <= 1:
                raise RuntimeError(f"{label} CSV has no data rows (only header). entry={entry}")

            head_chunk = "\n".join(lines[:50])
            # must contain batch name in first 50 lines
            if batch_name not in head_chunk:
                raise RuntimeError(f"{label} CSV does not contain batch_name '{batch_name}' in first 50 lines → overwrite not applied. entry={entry}")

            for sm in sample_markers:
                if sm and sm in head_chunk:
                    raise RuntimeError(f"{label} CSV still contains sample marker '{sm}' → overwrite not applied. entry={entry}")

    log("ZIP validation OK (non-empty, rows present, no sample markers).")


# -----------------------------
# ERP Integrations: importBulkData
# -----------------------------

def import_bulk_data(fusion: Fusion, zip_bytes: bytes, file_name: str, document_account: str) -> Dict[str, Any]:
    payload = {
        "OperationName": "importBulkData",
        "DocumentContent": base64.b64encode(zip_bytes).decode("ascii"),
        "FileName": file_name,
        "ContentType": "zip",
        "DocumentAccount": document_account,
        "Comments": f"FA Mass Transfer {file_name}",
    }
    return fusion.post_erpintegrations(payload)


# -----------------------------
# Main flow
# -----------------------------

def resolve_token(cfg: Dict[str, Any]) -> str:
    f = cfg.get("fusion", {})
    tok = (f.get("bearer_token") or "").strip()
    if tok:
        return tok.replace("Bearer ", "").replace("bearer ", "").strip()
    env_name = (f.get("bearer_token_env") or "FUSION_JWT").strip()
    tok = os.getenv(env_name, "").strip()
    if tok:
        return tok.replace("Bearer ", "").replace("bearer ", "").strip()
    tok_file = (f.get("bearer_token_file") or "").strip()
    if tok_file and os.path.exists(tok_file):
        with open(tok_file, "r", encoding="utf-8") as fh:
            tok = fh.read().strip()
        return tok.replace("Bearer ", "").replace("bearer ", "").strip()
    raise RuntimeError("No token found. Set fusion.bearer_token OR env var fusion.bearer_token_env OR fusion.bearer_token_file.")


def format_params(tmpl: str, **kw: Any) -> str:
    # simple {placeholder} formatter
    return tmpl.format(**kw)


def run(cfg: Dict[str, Any], execute: bool, out_dir: str, verify_zip: bool = True) -> None:
    ensure_dir(out_dir)

    batch_name = cfg.get("batch_name") or f"BOOK_XFER_{now_stamp()}_{uuid.uuid4().hex[:4].upper()}"
    log(f"batch_name={batch_name}")

    # 1) build zip
    zip_bytes, dbg, transfers_entry, dists_entry = build_fbdi_zip(cfg, batch_name)
    log(json.dumps(dbg, indent=2))

    # 2) validate zip (critical to prevent sample/empty uploads)
    if verify_zip:
        validate_built_zip(zip_bytes, transfers_entry, dists_entry, batch_name, cfg)

    # 3) write zip locally for inspection
    out_zip_path = os.path.join(out_dir, f"{batch_name}.zip")
    with open(out_zip_path, "wb") as f:
        f.write(zip_bytes)
    log(f"Wrote ZIP: {out_zip_path}")

    if not execute:
        log("DRY RUN: stopping after ZIP build/validate/write.")
        return

    # 4) init fusion
    fusion_cfg = cfg.get("fusion", {})
    token = resolve_token(cfg)
    base_url = fusion_cfg["base_url"]
    api_version = fusion_cfg.get("api_version", "11.13.18.05")
    verify_tls = bool(fusion_cfg.get("verify_tls", True))
    fusion = Fusion(base_url, api_version, token, verify_tls=verify_tls, timeout_sec=int(fusion_cfg.get("timeout_sec", 180)))

    # 5) upload zip
    doc_acc = cfg.get("fbdi", {}).get("document_account") or "fin$/assets$/imports$"
    log(f"Uploading via importBulkData document_account={doc_acc} file={os.path.basename(out_zip_path)}")
    up = import_bulk_data(fusion, zip_bytes, os.path.basename(out_zip_path), doc_acc)
    log("importBulkData response (truncated):")
    log(json.dumps({k: up.get(k) for k in ["OperationName","FileName","DocumentAccount","ReqstId","RequestStatus","DocumentId","LoadRequestId"] if k in up}, indent=2))

    # 6) optional: load interface file
    jobs = cfg.get("jobs", {})
    poll = cfg.get("poll", {})
    poll_sec = int(poll.get("poll_sec", 15))
    poll_timeout = int(poll.get("poll_timeout_sec", 3600))

    li = jobs.get("load_interface", {}) or {}
    if li.get("enabled"):
        li_pkg = li["job_package"]
        li_def = li["job_def"]
        li_params = format_params(li["params"], file_name=os.path.basename(out_zip_path), document_account=doc_acc)
        rid = ess_submit(fusion, li_pkg, li_def, li_params)
        ess_poll(fusion, rid, poll_sec=poll_sec, timeout_sec=poll_timeout)
    else:
        log("load_interface.enabled=false → skipping Load Interface step (Post Mass Transfers may process 0 rows if interface not loaded).")

    # 7) post mass transfers
    pm = jobs.get("post_mass_transfers") or {}
    if not pm:
        die("Missing jobs.post_mass_transfers in config.")
    pm_pkg = pm["job_package"]
    pm_def = pm["job_def"]
    pm_params = format_params(pm["params"], batch_name=batch_name)
    rid_pm = ess_submit(fusion, pm_pkg, pm_def, pm_params)
    ess_poll(fusion, rid_pm, poll_sec=poll_sec, timeout_sec=poll_timeout)

    # 8) optional: create accounting
    ca = jobs.get("create_accounting", {}) or {}
    if ca.get("enabled"):
        ca_pkg = ca["job_package"]
        ca_def = ca["job_def"]
        end_date = cfg.get("defaults", {}).get("transfer_date") or (cfg.get("requests")[0].get("transfer_date"))
        ledgers = ca.get("ledgers") or []
        if not ledgers:
            die("create_accounting.enabled=true but jobs.create_accounting.ledgers is empty.")
        for ledger_name in ledgers:
            ca_params = format_params(ca["params"], ledger_name=ledger_name, end_date=end_date)
            rid_ca = ess_submit(fusion, ca_pkg, ca_def, ca_params)
            ess_poll(fusion, rid_ca, poll_sec=poll_sec, timeout_sec=poll_timeout)
    else:
        log("create_accounting.enabled=false → run Create Accounting manually if needed.")

    log("DONE.")


# -----------------------------
# CLI
# -----------------------------

def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", required=True, help="Path to JSON config")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--execute", action="store_true")
    ap.add_argument("--out-dir", default="_out_fbdi")
    ap.add_argument("--no-verify-zip", action="store_true", help="Disable zip validation (NOT recommended)")
    args = ap.parse_args()

    if not args.dry_run and not args.execute:
        die("Specify --dry-run or --execute")

    cfg = read_json(args.config)
    run(cfg, execute=args.execute, out_dir=args.out_dir, verify_zip=not args.no_verify_zip)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())


# -----------------------------
# SAMPLE_CONFIG (for reference)
# -----------------------------
# {
#   "fusion": {
#     "base_url": "https://<pod>.fa.ocs.oraclecloud.com",
#     "api_version": "11.13.18.05",
#     "verify_tls": true,
#     "bearer_token_env": "FUSION_JWT",
#     "timeout_sec": 180
#   },
#   "fbdi": {
#     "template_zip_path": "templates/FixedAssetMassTransfersImportTemplate.zip",
#     "document_account": "fin$/assets$/imports$",
#     "sample_markers": ["IBM IMPLEMENTATION","VISION SOURCE","TEST_11"],
#     "transfers_suffixes": ["FA_TRANSFERS_T.csv", "FA_BOOK_TRANSFERS_INT_T.csv"],
#     "dists_suffixes": ["FA_TRANSFER_DISTS_T.csv", "FA_BOOK_TRANSFER_DISTS_INT_T.csv"]
#   },
#   "defaults": {
#     "src_book_type_code": "UK CORP BOOK",
#     "dst_book_type_code": "US CORP BOOK",
#     "transfer_date": "2026-02-17",
#     "transfer_type": "NET_BOOK_VALUE",
#     "transaction_type": "BOOK TRANSFER",
#     "keep_asset_number": false
#   },
#   "distribution_defaults": {
#     "new_units": "-1",
#     "asset_location_segment1": "USA",
#     "asset_location_segment2": "NY",
#     "asset_location_segment3": "NEW YORK",
#     "asset_location_segment4": "NONE",
#     "depreciation_expense_account_segment1": "01",
#     "depreciation_expense_account_segment2": "000",
#     "depreciation_expense_account_segment3": "7360",
#     "depreciation_expense_account_segment4": "0000",
#     "depreciation_expense_account_segment5": "000",
#     "depreciation_expense_account_segment6": "000"
#   },
#   "requests": [
#     { "src_asset_book": "UK CORP BOOK", "dst_asset_book": "US CORP BOOK", "asset_number": "10026", "transfer_date": "2026-02-17" }
#   ],
#   "jobs": {
#     "load_interface": {
#       "enabled": true,
#       "job_package": "<COPY_FROM_UI>",
#       "job_def": "<COPY_FROM_UI>",
#       "params": "<COPY_FROM_UI params string; can include {file_name} {document_account}>"
#     },
#     "post_mass_transfers": {
#       "job_package": "<COPY_FROM_UI>",
#       "job_def": "<COPY_FROM_UI>",
#       "params": "<COPY_FROM_UI params string; include {batch_name}>"
#     },
#     "create_accounting": {
#       "enabled": false,
#       "job_package": "/oracle/apps/ess/financials/subledgerAccounting/shared/",
#       "job_def": "XLAACCPB",
#       "ledgers": ["UK Primary USGAAP USD", "US KY Primary USGAAP USD"],
#       "params": "Assets,{ledger_name},#NULL,{end_date},F,N,S,Y,N,#NULL,N"
#     }
#   },
#   "poll": { "poll_sec": 15, "poll_timeout_sec": 3600 }
# }
