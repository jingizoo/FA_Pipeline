#!/usr/bin/env python3
"""
Oracle Fusion Fixed Assets — Native Cross-Book Transfer (Bulk) via FBDI + ESS
============================================================================

This program aligns to the *native* cross-book transfer capability (UI "Transfer"),
by driving the same backend batch process used by the Fixed Asset Mass Transfers import.

It DOES NOT use retireAsset/addAsset.

High-level flow
---------------
1) Build an FBDI ZIP for Fixed Asset Mass Transfers (Book Transfer) from your template ZIP
   - Replaces the transfers + distributions CSVs with generated content
   - Preserves any other template files/folders your pod expects
2) Upload ZIP to UCM via erpintegrations importBulkData
3) (Optional, but recommended) Run "Load Interface File for Import" ESS
4) Run "Post Mass Transfers" ESS
5) (Optional) Run Create Accounting, Transfer to GL, Post Journals

Design goals
------------
- Fail-fast if the output ZIP is empty or missing required CSVs
- Fail-fast if required columns in the template CSV header cannot be populated
- No hard-coded column layouts: headers are read from your template ZIP and used verbatim

Notes
-----
- You MUST provide a valid template ZIP (downloaded from the Fusion FBDI template/export).
- You MUST set correct ESS jobs/params for your pod in config (copy from UI network trace).
"""

from __future__ import annotations

import argparse
import base64
import csv
import dataclasses
import datetime as _dt
import io
import json
import os
import random
import re
import string
import sys
import time
import zipfile
from typing import Any, Dict, List, Optional, Tuple

import requests

ADF_CONTENT_TYPE = "application/vnd.oracle.adf.resourceitem+json"

def die(msg: str) -> None:
    raise SystemExit(msg)

def now_stamp() -> str:
    return _dt.datetime.now().strftime("%Y%m%d_%H%M%S")

def rand4() -> str:
    return "".join(random.choice(string.ascii_uppercase + string.digits) for _ in range(4))

def norm(s: str) -> str:
    s = s.strip()
    if s.startswith("*"):
        s = s[1:].strip()
    return re.sub(r"[^A-Z0-9]+", "", s.upper())

def log(tag: str, msg: str) -> None:
    ts = _dt.datetime.now().strftime("%H:%M:%S")
    print(f"[{ts}] [{tag}] {msg}")

def load_json(path: str) -> Dict[str, Any]:
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)

def load_token(cfg: Dict[str, Any]) -> str:
    # precedence: cfg.fusion.bearer_token > env FUSION_BEARER_TOKEN > cfg.fusion.bearer_token_file > env FUSION_BEARER_TOKEN_FILE
    tok = (cfg.get("fusion", {}) or {}).get("bearer_token")
    if tok:
        tok = str(tok).strip()
    else:
        tok = os.getenv("FUSION_BEARER_TOKEN", "").strip()

    if tok.lower().startswith("bearer "):
        tok = tok.split(" ", 1)[1].strip()
    if tok:
        return tok

    path = (cfg.get("fusion", {}) or {}).get("bearer_token_file") or os.getenv("FUSION_BEARER_TOKEN_FILE")
    if not path:
        die("Missing bearer token. Set fusion.bearer_token or FUSION_BEARER_TOKEN or fusion.bearer_token_file / FUSION_BEARER_TOKEN_FILE.")
    with open(path, "r", encoding="utf-8") as f:
        tok = f.read().strip()
    if tok.lower().startswith("bearer "):
        tok = tok.split(" ", 1)[1].strip()
    if not tok:
        die(f"Bearer token file is empty: {path}")
    return tok

def fusion_base_url(cfg: Dict[str, Any]) -> str:
    url = (cfg.get("fusion", {}) or {}).get("base_url") or os.getenv("FUSION_BASE_URL")
    if not url:
        die("Missing Fusion base_url. Set fusion.base_url or FUSION_BASE_URL.")
    return str(url).rstrip("/")

def fusion_api_ver(cfg: Dict[str, Any]) -> str:
    return str((cfg.get("fusion", {}) or {}).get("api_version") or os.getenv("FUSION_API_VERSION") or "11.13.18.05").strip()

def fusion_verify_tls(cfg: Dict[str, Any]) -> bool:
    v = (cfg.get("fusion", {}) or {}).get("verify_tls")
    if v is None:
        return True
    return bool(v)

def erp_headers(token: str) -> Dict[str, str]:
    return {
        "Content-Type": ADF_CONTENT_TYPE,
        "Accept": "application/json",
        "REST-header-version": "4",
        "Authorization": f"Bearer {token}",
    }

def erp_post(base_url: str, api_ver: str, token: str, payload: Dict[str, Any], *, verify: bool, timeout: int = 180) -> Dict[str, Any]:
    url = f"{base_url}/fscmRestApi/resources/{api_ver}/erpintegrations"
    r = requests.post(url, headers=erp_headers(token), json=payload, timeout=timeout, verify=verify)
    if not r.ok:
        raise RuntimeError(f"HTTP {r.status_code} POST {url}\nPayload:\n{json.dumps(payload, indent=2)}\n\nResponse:\n{r.text}")
    try:
        return r.json()
    except Exception:
        raise RuntimeError(f"Non-JSON response:\n{r.text}")

def erp_get(base_url: str, api_ver: str, token: str, path_qs: str, *, verify: bool, timeout: int = 180) -> Dict[str, Any]:
    url = f"{base_url}/fscmRestApi/resources/{api_ver}/{path_qs.lstrip('/')}"
    r = requests.get(url, headers=erp_headers(token), timeout=timeout, verify=verify)
    if not r.ok:
        raise RuntimeError(f"HTTP {r.status_code} GET {url}\nResponse:\n{r.text}")
    try:
        return r.json()
    except Exception:
        raise RuntimeError(f"Non-JSON response:\n{r.text}")

def extract_request_id(resp: Dict[str, Any]) -> int:
    # 1) direct
    for k in ("ReqstId", "RequestId", "requestId"):
        if k in resp and resp[k] is not None:
            try:
                rid = int(str(resp[k]).strip())
                if rid > 0:
                    return rid
            except Exception:
                pass

    # 2) embedded in RequestStatus (stringified JSON)
    rs = resp.get("RequestStatus")
    if isinstance(rs, str) and rs.strip().startswith("{"):
        try:
            obj = json.loads(rs)
            jobs = obj.get("JOBS")
            if isinstance(jobs, dict):
                jobs = [jobs]
            if isinstance(jobs, list):
                for j in jobs:
                    if isinstance(j, dict) and "REQUESTID" in j:
                        rid = int(str(j["REQUESTID"]).strip())
                        if rid > 0:
                            return rid
        except Exception:
            pass

    # 3) sometimes in items[0].RequestStatus (finder response)
    items = resp.get("items")
    if isinstance(items, list) and items:
        rs2 = items[0].get("RequestStatus")
        if isinstance(rs2, str) and rs2.strip().startswith("{"):
            try:
                obj = json.loads(rs2)
                jobs = obj.get("JOBS")
                if isinstance(jobs, dict):
                    jobs = [jobs]
                if isinstance(jobs, list):
                    for j in jobs:
                        if isinstance(j, dict) and "REQUESTID" in j:
                            rid = int(str(j["REQUESTID"]).strip())
                            if rid > 0:
                                return rid
            except Exception:
                pass

    return -1

ESS_TERMINAL = {"SUCCEEDED", "ERROR", "WARNING", "CANCELLED"}

def ess_get_status(base_url: str, api_ver: str, token: str, rid: int, *, verify: bool) -> str:
    # Reliable across pods: use finder ESSExecutionDetailsRF
    # GET .../erpintegrations/finder=ESSExecutionDetailsRF?requestid=<rid>
    resp = erp_get(base_url, api_ver, token, f"erpintegrations/finder=ESSExecutionDetailsRF?requestid={rid}", verify=verify)
    items = resp.get("items") or []
    if not items:
        return "UNKNOWN"
    rs = items[0].get("RequestStatus")
    if isinstance(rs, str) and rs.strip().startswith("{"):
        try:
            obj = json.loads(rs)
            jobs = obj.get("JOBS")
            if isinstance(jobs, dict):
                return str(jobs.get("STATUS") or "UNKNOWN")
            if isinstance(jobs, list) and jobs:
                return str(jobs[0].get("STATUS") or "UNKNOWN")
        except Exception:
            return "UNKNOWN"
    # sometimes plain text
    return str(rs or "UNKNOWN")

def ess_poll(base_url: str, api_ver: str, token: str, rid: int, *, verify: bool, interval_sec: int, max_polls: int) -> str:
    for i in range(1, max_polls + 1):
        st = ess_get_status(base_url, api_ver, token, rid, verify=verify)
        log("ESS", f"poll {i}/{max_polls}: requestId={rid} status={st}")
        if st in ESS_TERMINAL:
            return st
        time.sleep(interval_sec)
    raise RuntimeError(f"ESS requestId={rid} did not finish after {max_polls} polls")

def submit_ess(base_url: str, api_ver: str, token: str, *, verify: bool, pkg: str, job: str, params: str) -> int:
    payload = {
        "OperationName": "submitESSJobRequest",
        "JobPackageName": pkg,
        "JobDefName": job,
        "ESSParameters": params,
    }
    resp = erp_post(base_url, api_ver, token, payload, verify=verify)
    rid = extract_request_id(resp)
    if rid <= 0:
        raise RuntimeError(f"submitESSJobRequest did not return a usable requestId.\n{json.dumps(resp, indent=2)}")
    return rid

def import_bulk_data(base_url: str, api_ver: str, token: str, *, verify: bool, document_account: str, file_name: str, zip_bytes: bytes, comments: str = "") -> Dict[str, Any]:
    payload = {
        "OperationName": "importBulkData",
        "DocumentContent": base64.b64encode(zip_bytes).decode("ascii"),
        "ContentType": "zip",
        "FileName": file_name,
        "DocumentAccount": document_account,
        "Comments": comments or f"FBDI upload: {file_name}",
    }
    return erp_post(base_url, api_ver, token, payload, verify=verify)

def read_template_csv_header(template_zip_path: str, inner_csv_name: str) -> List[str]:
    with zipfile.ZipFile(template_zip_path, "r") as z:
        # find exact or case-insensitive match
        names = z.namelist()
        target = None
        if inner_csv_name in names:
            target = inner_csv_name
        else:
            # try endswith match
            for n in names:
                if n.lower().endswith(inner_csv_name.lower()):
                    target = n
                    break
        if not target:
            raise RuntimeError(f"Template ZIP missing CSV '{inner_csv_name}'. Available entries: {names}")
        raw = z.read(target)
    # decode with BOM support
    text = raw.decode("utf-8-sig", errors="replace")
    reader = csv.reader(io.StringIO(text))
    header = next(reader, None)
    if not header:
        raise RuntimeError(f"CSV '{inner_csv_name}' in template ZIP has no header row.")
    return header

def render_csv_from_template_header(header: List[str], rows: List[Dict[str, Any]], *, file_kind: str, cfg: Dict[str, Any]) -> str:
    """
    Produce CSV text using template header columns verbatim.
    - Attempts to populate required columns (those starting with '*')
    - Fails-fast if required columns can't be resolved
    - Allows explicit overrides via cfg.fbdi.overrides.{transfers|dists}
    """
    fbdi = cfg.get("fbdi", {}) or {}
    overrides_all = (fbdi.get("overrides") or {})
    overrides = (overrides_all.get(file_kind) or {})  # exact header -> value
    overrides_norm = {norm(k): v for k, v in overrides.items()}

    def resolve_value(h: str, row: Dict[str, Any]) -> str:
        h0 = h.strip()
        hn = norm(h0)

        # explicit overrides win
        if h0 in overrides:
            return str(overrides[h0])
        if hn in overrides_norm:
            return str(overrides_norm[hn])

        # shared
        if hn == "BATCHNAME":
            return str(row["batch_name"])

        # book/asset number
        if "ASSETNUMBER" in hn:
            # destination vs source based on header keywords
            if any(k in hn for k in ("DEST", "TO", "TARGET", "RECEIV")):
                return str(row.get("dst_asset_number") or "")
            return str(row.get("src_asset_number") or "")

        if "ASSETBOOK" in hn or "BOOKTYPE" in hn or hn.endswith("BOOK"):
            if any(k in hn for k in ("DEST", "TO", "TARGET", "RECEIV")):
                return str(row.get("dst_book") or "")
            # default to source book
            return str(row.get("src_book") or "")

        if "TRANSACTIONTYPE" in hn:
            return str(row.get("transaction_type") or "BOOK TRANSFER")

        # common date columns for transfer
        if ("TRANSFER" in hn or "EFFECTIVE" in hn or "TRANSACTIONDATE" in hn) and "DATE" in hn:
            return str(row.get("transfer_date") or "")

        # units (template often uses -1 to mean full transfer)
        if "NEWUNITS" in hn:
            return str(row.get("new_units", -1))

        # transfer basis/type
        if "TRANSFER" in hn and ("BASIS" in hn or "COSTBASIS" in hn or "TYPE" in hn):
            return str(row.get("transfer_basis") or "")

        # distribution segments
        m_loc = re.search(r"ASSETLOCATIONSEGMENT(\d+)$", hn)
        if m_loc:
            idx = int(m_loc.group(1)) - 1
            segs = row.get("dst_location_segments") or row.get("location_segments") or []
            return str(segs[idx]) if idx < len(segs) else ""

        m_exp = re.search(r"DEPRECIATIONEXPENSEACCOUNTSEGMENT(\d+)$", hn)
        if m_exp:
            idx = int(m_exp.group(1)) - 1
            segs = row.get("dst_expense_segments") or row.get("expense_segments") or []
            return str(segs[idx]) if idx < len(segs) else ""

        # email / assigned person
        if "EMPLOYEEEMAIL" in hn:
            return str(row.get("employee_email") or "")

        # else blank
        return ""

    required_missing: List[str] = []
    out = io.StringIO()
    w = csv.writer(out, lineterminator="\n")
    w.writerow(header)

    for row in rows:
        values: List[str] = []
        for h in header:
            v = resolve_value(h, row)
            # if required and empty -> flag
            if h.strip().startswith("*") and (v is None or str(v).strip() == ""):
                required_missing.append(h)
            values.append(v)
        w.writerow(values)

    if required_missing:
        # unique and readable
        uniq = sorted(set(required_missing))
        sample = rows[0] if rows else {}
        raise RuntimeError(
            "Cannot populate required template columns for "
            f"{file_kind}. Missing values for columns:\n"
            + "\n".join(f"  - {c}" for c in uniq)
            + "\n\nProvide values via:\n"
              "  - config.defaults / per-request overrides (books, date, segments)\n"
              "  - or config.fbdi.overrides.{transfers|dists} for exact column names\n"
            + f"\nRow sample:\n{json.dumps(sample, indent=2)}"
        )

    return out.getvalue()

def build_fbdi_zip(cfg: Dict[str, Any], *, batch_name: str, out_dir: str) -> Tuple[bytes, Dict[str, Any], str, str]:
    """
    Builds the outbound ZIP by copying the template ZIP and replacing the 2 CSVs.
    Returns (zip_bytes, debug, transfers_csv_name_actual, dists_csv_name_actual)
    """
    fbdi = cfg.get("fbdi", {}) or {}
    template_zip = fbdi.get("template_zip_path")
    if not template_zip:
        raise RuntimeError("Missing fbdi.template_zip_path in config.")
    template_zip = os.path.abspath(template_zip)

    transfers_csv = fbdi.get("transfers_csv_name", "FA_TRANSFERS_T.csv")
    dists_csv = fbdi.get("transfer_dists_csv_name", "FA_TRANSFER_DISTS_T.csv")

    # Read headers from template (exact names inside may include folders)
    transfers_header = read_template_csv_header(template_zip, transfers_csv)
    dists_header = read_template_csv_header(template_zip, dists_csv)

    defaults = cfg.get("defaults", {}) or {}
    reqs = cfg.get("requests", []) or []
    if not reqs:
        raise RuntimeError("No requests found in config.requests")

    # Build canonical rows
    transfer_rows: List[Dict[str, Any]] = []
    dist_rows: List[Dict[str, Any]] = []

    # defaults for segments (destination)
    def_loc = defaults.get("dst_location_segments") or defaults.get("location_segments") or []
    def_exp = defaults.get("dst_expense_segments") or defaults.get("expense_segments") or []

    for r in reqs:
        src_book = r.get("src_book_type_code") or defaults.get("src_book_type_code")
        dst_book = r.get("dst_book_type_code") or defaults.get("dst_book_type_code")
        if not src_book or not dst_book:
            raise RuntimeError("Each request needs src_book_type_code/dst_book_type_code (or set defaults.src_book_type_code/dst_book_type_code).")

        src_asset_number = r.get("src_asset_number")
        if not src_asset_number:
            raise RuntimeError("Each request needs src_asset_number.")

        transfer_date = r.get("transfer_date") or defaults.get("transfer_date")
        if not transfer_date:
            raise RuntimeError("Each request needs transfer_date (or set defaults.transfer_date).")

        # default: don't try to reuse asset number across books (common failure cause)
        keep_asset_number = bool(r.get("keep_asset_number", defaults.get("keep_asset_number", False)))
        dst_asset_number = r.get("dst_asset_number")
        if not dst_asset_number:
            if keep_asset_number:
                dst_asset_number = str(src_asset_number)
            else:
                dst_asset_number = f"XFER_{src_asset_number}_{batch_name}"

        transaction_type = r.get("transaction_type") or defaults.get("transaction_type") or "BOOK TRANSFER"
        transfer_basis = r.get("transfer_basis") or defaults.get("transfer_basis") or defaults.get("transfer_type") or ""

        new_units = r.get("new_units", defaults.get("new_units", -1))

        # segments per request override
        loc = r.get("dst_location_segments") or r.get("location_segments") or def_loc
        exp = r.get("dst_expense_segments") or r.get("expense_segments") or def_exp

        # Transfers row canonical
        transfer_rows.append({
            "batch_name": batch_name,
            "src_book": src_book,
            "dst_book": dst_book,
            "src_asset_number": str(src_asset_number),
            "dst_asset_number": str(dst_asset_number),
            "transaction_type": transaction_type,
            "transfer_date": transfer_date,
            "transfer_basis": transfer_basis,
            "new_units": new_units,
        })

        # Dists row canonical (at least one line per asset)
        dist_rows.append({
            "batch_name": batch_name,
            "src_book": src_book,
            "dst_book": dst_book,
            "src_asset_number": str(src_asset_number),
            "dst_asset_number": str(dst_asset_number),
            "transaction_type": transaction_type,
            "new_units": new_units,
            "dst_location_segments": [str(x) for x in (loc or [])],
            "dst_expense_segments": [str(x) for x in (exp or [])],
            "employee_email": r.get("employee_email") or defaults.get("employee_email") or "",
        })

    # Render CSVs using headers verbatim
    transfers_csv_text = render_csv_from_template_header(transfers_header, transfer_rows, file_kind="transfers", cfg=cfg)
    dists_csv_text = render_csv_from_template_header(dists_header, dist_rows, file_kind="dists", cfg=cfg)

    # Build outbound zip: copy template, replace both
    with zipfile.ZipFile(template_zip, "r") as zin:
        in_names = zin.namelist()
        # find actual entry names in zip (may include folders)
        def find_entry(target_name: str) -> str:
            if target_name in in_names:
                return target_name
            for n in in_names:
                if n.lower().endswith(target_name.lower()):
                    return n
            # if not found, add at root with given name
            return target_name

        transfers_entry = find_entry(transfers_csv)
        dists_entry = find_entry(dists_csv)

        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zout:
            replaced = set([transfers_entry, dists_entry])
            # copy everything except the replaced entries (exact matches)
            for n in in_names:
                if n in replaced:
                    continue
                zout.writestr(n, zin.read(n))
            # write replacements
            zout.writestr(transfers_entry, transfers_csv_text.encode("utf-8"))
            zout.writestr(dists_entry, dists_csv_text.encode("utf-8"))

    zip_bytes = buf.getvalue()

    # Debug: validate zip not empty and contains non-empty csvs
    os.makedirs(out_dir, exist_ok=True)
    out_zip_path = os.path.join(out_dir, f"{batch_name}.zip")
    with open(out_zip_path, "wb") as f:
        f.write(zip_bytes)

    with zipfile.ZipFile(io.BytesIO(zip_bytes), "r") as zchk:
        names = zchk.namelist()
        if len(names) == 0:
            raise RuntimeError("Generated ZIP has 0 entries (empty).")
        # ensure both required entries exist and have > 1 line
        for req_entry, label in [(transfers_entry, "transfers"), (dists_entry, "dists")]:
            if req_entry not in names:
                raise RuntimeError(f"Generated ZIP missing required entry {req_entry}")
            text = zchk.read(req_entry).decode("utf-8-sig", errors="replace").splitlines()
            if len(text) <= 1:
                raise RuntimeError(f"Generated {label} CSV has no data rows (header only). Check required columns/segments.")
            # anti-sample check: if template had sample marker and we failed to overwrite, this would still show
            sample_markers = fbdi.get("sample_markers") or ["IBM IMPLEMENTATION", "VISION SOURCE", "TEST_11"]
            head_chunk = "\n".join(text[:50])
            for sm in sample_markers:
                if sm and sm in head_chunk:
                    raise RuntimeError(f"{label} CSV still contains sample marker '{sm}' → not overwritten correctly.")

    debug = {
        "template_zip": template_zip,
        "out_zip": os.path.abspath(out_zip_path),
        "out_zip_size_bytes": len(zip_bytes),
        "transfers_entry": transfers_entry,
        "dists_entry": dists_entry,
        "transfer_rows": len(transfer_rows),
        "dist_rows": len(dist_rows),
    }
    return zip_bytes, debug, transfers_entry, dists_entry

def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", required=True)
    ap.add_argument("--dry-run", action="store_true", help="Build ZIP only, do not call Fusion APIs.")
    ap.add_argument("--execute", action="store_true", help="Execute upload + ESS jobs.")
    ap.add_argument("--out-dir", default="_out_fbdi", help="Where to write the generated ZIP for inspection.")
    ap.add_argument("--timeout", type=int, default=240)
    args = ap.parse_args()

    if not args.dry_run and not args.execute:
        die("Specify --dry-run or --execute")

    cfg = load_json(args.config)
    token = load_token(cfg)
    base_url = fusion_base_url(cfg)
    api_ver = fusion_api_ver(cfg)
    verify = fusion_verify_tls(cfg)

    batch_prefix = (cfg.get("batch", {}) or {}).get("prefix") or "BOOK_XFER"
    batch_name = f"{batch_prefix}_{now_stamp()}_{rand4()}"

    log("INFO", f"base_url={base_url}")
    log("INFO", f"api_version={api_ver}")
    log("INFO", f"verify_tls={verify}")
    log("INFO", f"batch_name={batch_name}")

    zip_bytes, dbg, transfers_entry, dists_entry = build_fbdi_zip(cfg, batch_name=batch_name, out_dir=args.out_dir)
    log("ZIP", f"Generated ZIP: {dbg['out_zip']} ({dbg['out_zip_size_bytes']:,} bytes)")
    log("ZIP", f"Entries: transfers={transfers_entry} dists={dists_entry} rows={dbg['transfer_rows']}")

    if args.dry_run and not args.execute:
        log("DRY", "Dry run complete (ZIP built + validated).")
        print(json.dumps(dbg, indent=2))
        return 0

    fbdi = cfg.get("fbdi", {}) or {}
    document_account = fbdi.get("document_account")
    if not document_account:
        die("Missing fbdi.document_account. Copy the DocumentAccount from your UI upload trace (e.g. fin$/assets$/imports$).")

    file_name = f"{batch_name}.zip"
    log("UCM", f"Uploading to DocumentAccount={document_account} FileName={file_name}")
    resp_upload = import_bulk_data(base_url, api_ver, token, verify=verify, document_account=document_account, file_name=file_name, zip_bytes=zip_bytes)
    log("UCM", f"Upload response keys={list(resp_upload.keys())}")
    # NOTE: importBulkData often returns ReqstId=1; that's not an ESS request id.

    # ESS steps (all are config-driven; no guessing)
    ess = cfg.get("ess", {}) or {}
    poll_int = int(ess.get("poll_interval_sec", 15))
    poll_max = int(ess.get("poll_max_attempts", 60))

    # 1) optional: load interface
    load_iface = ess.get("load_interface")
    if load_iface and load_iface.get("enabled", True):
        pkg = load_iface.get("job_package")
        job = load_iface.get("job_def")
        params_t = load_iface.get("params")
        if not (pkg and job and params_t):
            die("ess.load_interface is enabled but missing job_package/job_def/params in config.")
        params = str(params_t).format(file_name=file_name, document_account=document_account, batch_name=batch_name, **(cfg.get("defaults", {}) or {}))
        log("ESS", f"Submitting Load Interface: {job}")
        rid = submit_ess(base_url, api_ver, token, verify=verify, pkg=pkg, job=job, params=params)
        st = ess_poll(base_url, api_ver, token, rid, verify=verify, interval_sec=poll_int, max_polls=poll_max)
        if st != "SUCCEEDED":
            die(f"Load Interface did not succeed (status={st}, requestId={rid}). Check ESS output/log in Fusion.")
        log("ESS", f"Load Interface SUCCEEDED requestId={rid}")
    else:
        log("ESS", "Skipping Load Interface (not configured or disabled).")

    # 2) Post Mass Transfers
    pmt = ess.get("post_mass_transfers")
    if not pmt:
        die("Missing ess.post_mass_transfers in config.")
    pkg = pmt.get("job_package")
    job = pmt.get("job_def")
    params_t = pmt.get("params")
    if not (pkg and job and params_t):
        die("ess.post_mass_transfers missing job_package/job_def/params.")
    params = str(params_t).format(file_name=file_name, document_account=document_account, batch_name=batch_name, **(cfg.get("defaults", {}) or {}))
    log("ESS", f"Submitting Post Mass Transfers: {job} params={params}")
    rid_pmt = submit_ess(base_url, api_ver, token, verify=verify, pkg=pkg, job=job, params=params)
    st_pmt = ess_poll(base_url, api_ver, token, rid_pmt, verify=verify, interval_sec=poll_int, max_polls=poll_max)
    if st_pmt != "SUCCEEDED":
        die(f"Post Mass Transfers did not succeed (status={st_pmt}, requestId={rid_pmt}). Check ESS output/log in Fusion.")
    log("ESS", f"Post Mass Transfers SUCCEEDED requestId={rid_pmt}")

    # Optional: Create Accounting
    ca = ess.get("create_accounting")
    if ca and ca.get("enabled", False):
        pkg = ca.get("job_package")
        job = ca.get("job_def")
        params_t = ca.get("params")
        if not (pkg and job and params_t):
            die("ess.create_accounting enabled but missing job_package/job_def/params.")
        params = str(params_t).format(batch_name=batch_name, **(cfg.get("defaults", {}) or {}))
        log("ESS", f"Submitting Create Accounting: {job}")
        rid = submit_ess(base_url, api_ver, token, verify=verify, pkg=pkg, job=job, params=params)
        st = ess_poll(base_url, api_ver, token, rid, verify=verify, interval_sec=poll_int, max_polls=poll_max)
        log("ESS", f"Create Accounting status={st} requestId={rid}")

    log("OK", "Done.")
    print(json.dumps({"batch_name": batch_name, "upload": resp_upload, "debug": dbg, "post_mass_transfers_request_id": rid_pmt}, indent=2))
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
