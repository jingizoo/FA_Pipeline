#!/usr/bin/env python3
"""
fa_cross_book_transfer_native_working_v3.py
------------------------------------------
Native Oracle Fusion cross-book transfer in bulk via FBDI "Book Transfer" import.

This version improves v2 by handling Oracle template CSVs that include:
- blank/title rows before the real header row
- sample rows after the header row

Key enhancement:
- When reading a CSV from the template ZIP, it scans the first 30 rows to locate
  the *real header row* (the row containing Batch Name + Asset Book + Asset Number).
  It will NOT treat "IBM IMPLEMENTATION" (sample data) as the header.

Important:
- The CSV you uploaded (FA_TRANSFERS_T) is an *intra-book Mass Transfers* template.
  It does NOT have "Destination Asset Book" / "Transfer Date" columns required for cross-book transfer.
  For cross-book, your template ZIP must contain the BOOK TRANSFER interface file, typically:
    - FA_BOOK_TRANSFERS_INT_T.csv
    - FA_BOOK_TRANSFER_DISTS_INT_T.csv
  or an integrated spreadsheet ZIP that includes destination book fields.

This script will fail fast with a clear message if destination book columns are missing.

Usage:
  python fa_cross_book_transfer_native_working_v3.py --config demo.json --dry-run --out-dir _out_fbdi
  python fa_cross_book_transfer_native_working_v3.py --config demo.json --execute --out-dir _out_fbdi
"""

from __future__ import annotations

import argparse
import base64
import csv
import datetime as dt
import io
import json
import os
import sys
import time
import uuid
import zipfile
from typing import Any, Dict, List, Optional, Tuple

import requests


def log(msg: str) -> None:
    ts = dt.datetime.now().strftime("%H:%M:%S")
    print(f"[{ts}] {msg}")


def norm(s: str) -> str:
    return "".join(ch.lower() for ch in (s or "") if ch.isalnum())


def die(msg: str) -> None:
    raise SystemExit(msg)


def ensure_dir(p: str) -> None:
    os.makedirs(p, exist_ok=True)


def now_stamp() -> str:
    return dt.datetime.utcnow().strftime("%Y%m%d_%H%M%S")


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


def extract_request_id(resp: Dict[str, Any]) -> int:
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
    log(f"ESS submit rid={rid} raw_ReqstId={resp.get('ReqstId')}")
    if rid <= 0:
        raise RuntimeError(f"submitESSJobRequest did not return usable requestId:\n{json.dumps(resp, indent=2)[:4000]}")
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


def zip_list(path: str) -> List[str]:
    with zipfile.ZipFile(path, "r") as z:
        return z.namelist()


def pick_entry_by_suffix(names: List[str], suffixes: List[str]) -> Optional[str]:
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


def read_csv_rows_from_zip(z: zipfile.ZipFile, entry: str, max_rows: int = 30) -> List[List[str]]:
    raw = z.read(entry)
    text = raw.decode("utf-8-sig", errors="replace")
    reader = csv.reader(io.StringIO(text))
    rows: List[List[str]] = []
    for _ in range(max_rows):
        r = next(reader, None)
        if r is None:
            break
        rows.append(r)
    return rows


def detect_header_row(rows: List[List[str]], required_tokens: List[str]) -> List[str]:
    """
    Detect header row by scanning for required tokens in the row.
    required_tokens are normalized tokens like: batchname, assetbook, assetnumber.
    """
    for r in rows:
        if not r:
            continue
        # skip blank/title rows
        if all((c or "").strip() == "" for c in r):
            continue
        joined = " ".join((c or "") for c in r)
        jn = norm(joined)
        ok = True
        for t in required_tokens:
            if t not in jn:
                ok = False
                break
        if ok:
            return r
    # fallback: first non-empty row
    for r in rows:
        if r and any((c or "").strip() for c in r):
            return r
    raise RuntimeError("CSV appears empty; cannot detect header row.")


def find_header(headers: List[str], aliases: List[str]) -> Optional[str]:
    hmap = {norm(h): h for h in headers}
    for a in aliases:
        an = norm(a)
        if an in hmap:
            return hmap[an]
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
    reqs = cfg.get("requests") or []
    if not reqs:
        raise RuntimeError("config.requests must contain at least 1 row")

    # Transfers header binding
    h_batch_t = find_header(transfers_headers, ["Batch Name", "*Batch Name", "* Batch Name", "BATCH_NAME"])
    h_book_t  = find_header(transfers_headers, ["Asset Book", "*Asset Book", "*Asset Book", "ASSET_BOOK", "Source Asset Book"])
    h_asset_t = find_header(transfers_headers, ["Asset Number", "*Asset Number", "ASSET_NUMBER"])
    h_dst_book_t = find_header(transfers_headers, ["Destination Asset Book", "Destination Book", "To Asset Book", "To Book", "Receiving Book"])
    h_tdate_t = find_header(transfers_headers, ["Transfer Date", "* Transfer Date", "Transaction Date", "* Transaction Date"])
    h_trxtype_t = find_header(transfers_headers, ["Transaction Type", "*Transaction Type", "* Transaction Type"])
    h_ttype_t = find_header(transfers_headers, ["Transfer Type", "TRANSFER_TYPE"])
    h_keep_t = find_header(transfers_headers, ["Keep Asset Number", "KEEP_ASSET_NUMBER"])
    h_dst_asset_t = find_header(transfers_headers, ["Destination Asset Number", "To Asset Number", "DST_ASSET_NUMBER"])

    # Dists header binding
    h_batch_d = find_header(dists_headers, ["Batch Name", "*Batch Name", "* Batch Name", "BATCH_NAME"])
    h_book_d  = find_header(dists_headers, ["Asset Book", "*Asset Book", "ASSET_BOOK"])
    h_asset_d = find_header(dists_headers, ["Asset Number", "*Asset Number", "ASSET_NUMBER"])
    h_trxtype_d = find_header(dists_headers, ["Transaction Type", "*Transaction Type", "* Transaction Type"])
    h_units_d = find_header(dists_headers, ["New Units", "NEW_UNITS"])
    h_email_d = find_header(dists_headers, ["Employee Email Address", "EMPLOYEE_EMAIL_ADDRESS"])

    # required for cross-book
    if not (h_batch_t and h_book_t and h_asset_t and h_dst_book_t and h_tdate_t):
        raise RuntimeError(
            "Template transfers CSV is missing required columns for cross-book transfer.\n"
            "You appear to be using the intra-book Mass Transfers file (FA_TRANSFERS_T) which has no destination book.\n\n"
            "For cross-book transfer, your template ZIP must contain a BOOK TRANSFER interface CSV such as:\n"
            "  - FA_BOOK_TRANSFERS_INT_T.csv\n"
            "  - FA_BOOK_TRANSFER_DISTS_INT_T.csv\n"
            "or an integrated spreadsheet ZIP for 'Transfer Assets to Another Book'.\n\n"
            f"Detected transfers headers (first 20): {transfers_headers[:20]}"
        )
    if not (h_batch_d and h_book_d and h_asset_d):
        raise RuntimeError(f"Template dists CSV missing required columns. First 20: {dists_headers[:20]}")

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

    transfers_rows: List[Dict[str, Any]] = []
    dists_rows: List[Dict[str, Any]] = []

    for r in reqs:
        src_book = r.get("src_asset_book") or defaults.get("src_book_type_code")
        dst_book = r.get("dst_asset_book") or defaults.get("dst_book_type_code")
        asset_number = r.get("asset_number") or r.get("src_asset_number")
        tdate = r.get("transfer_date") or defaults.get("transfer_date")
        if not (src_book and dst_book and asset_number and tdate):
            raise RuntimeError(f"Bad request row (need src_book, dst_book, asset_number, transfer_date): {r}")

        transfer_type = r.get("transfer_type") or defaults.get("transfer_type") or "NET_BOOK_VALUE"
        keep_asset_number = r.get("keep_asset_number")
        if keep_asset_number is None:
            keep_asset_number = defaults.get("keep_asset_number", False)
        keep_val = "Y" if bool(keep_asset_number) else "N"
        dst_asset_number = r.get("dst_asset_number")

        # transfers
        tr: Dict[str, Any] = {
            h_batch_t: batch_name,
            h_book_t: src_book,
            h_asset_t: str(asset_number),
            h_dst_book_t: dst_book,
            h_tdate_t: tdate,
        }
        if h_trxtype_t:
            tr[h_trxtype_t] = r.get("transaction_type") or defaults.get("transaction_type") or "BOOK TRANSFER"
        if h_ttype_t:
            tr[h_ttype_t] = transfer_type
        if h_keep_t:
            tr[h_keep_t] = keep_val
        if h_dst_asset_t and dst_asset_number:
            tr[h_dst_asset_t] = dst_asset_number
        transfers_rows.append(tr)

        # dists
        dr: Dict[str, Any] = {
            h_batch_d: batch_name,
            h_book_d: src_book,
            h_asset_d: str(asset_number),
        }
        if h_trxtype_d:
            dr[h_trxtype_d] = r.get("transaction_type") or defaults.get("transaction_type") or "BOOK TRANSFER"
        if h_units_d:
            dr[h_units_d] = r.get("new_units") or dist_def.get("new_units") or "-1"
        if h_email_d:
            email_val = r.get("employee_email_address") or dist_def.get("employee_email_address") or ""
            if email_val:
                dr[h_email_d] = email_val

        for i, h in loc_headers.items():
            key = f"asset_location_segment{i}"
            val = r.get(key) or dist_def.get(key) or ""
            if val != "":
                dr[h] = val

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
    csvs = [n for n in names if n.lower().endswith(".csv")]
    if not csvs:
        raise RuntimeError("Template ZIP has no CSVs. Regenerate the zip from the XLSM with macros enabled.")

    transfers_entry = pick_entry_by_suffix(csvs, fbdi.get("transfers_suffixes") or [
        # prefer BOOK TRANSFERS first
        "FA_BOOK_TRANSFERS_INT_T.csv",
        "FA_BOOK_TRANSFERS_T.csv",
        "FA_TRANSFERS_T.csv",
    ])
    dists_entry = pick_entry_by_suffix(csvs, fbdi.get("dists_suffixes") or [
        "FA_BOOK_TRANSFER_DISTS_INT_T.csv",
        "FA_BOOK_TRANSFER_DISTS_T.csv",
        "FA_TRANSFER_DISTS_T.csv",
    ])

    if not transfers_entry or not dists_entry:
        raise RuntimeError(f"Could not detect transfers/dists csv entries in template zip. CSVs={csvs}")

    with zipfile.ZipFile(template_zip, "r") as zin:
        t_rows = read_csv_rows_from_zip(zin, transfers_entry, max_rows=30)
        d_rows = read_csv_rows_from_zip(zin, dists_entry, max_rows=30)
        transfers_headers = detect_header_row(t_rows, ["batchname", "assetbook", "assetnumber"])
        dists_headers = detect_header_row(d_rows, ["batchname", "assetbook", "assetnumber"])

    transfer_rows, dist_rows = generate_rows_from_config(cfg, batch_name, transfers_headers, dists_headers)
    transfers_bytes = build_csv_bytes(transfers_headers, transfer_rows)
    dists_bytes = build_csv_bytes(dists_headers, dist_rows)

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
        "transfers_entry": transfers_entry,
        "dists_entry": dists_entry,
        "rows": {"transfers": len(transfer_rows), "dists": len(dist_rows)},
        "zip_size_bytes": len(zip_bytes),
        "csvs_in_template": csvs,
    }
    return zip_bytes, dbg, transfers_entry, dists_entry


def import_bulk_data(fusion: Fusion, zip_bytes: bytes, file_name: str, document_account: str) -> Dict[str, Any]:
    payload = {
        "OperationName": "importBulkData",
        "DocumentContent": base64.b64encode(zip_bytes).decode("ascii"),
        "FileName": file_name,
        "ContentType": "zip",
        "DocumentAccount": document_account,
        "Comments": f"FA Book Transfer {file_name}",
    }
    return fusion.post_erpintegrations(payload)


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


def run(cfg: Dict[str, Any], execute: bool, out_dir: str) -> None:
    ensure_dir(out_dir)
    batch_name = cfg.get("batch_name") or f"BOOK_XFER_{now_stamp()}_{uuid.uuid4().hex[:4].upper()}"
    log(f"batch_name={batch_name}")

    zip_bytes, dbg, transfers_entry, dists_entry = build_fbdi_zip(cfg, batch_name)
    log(json.dumps(dbg, indent=2))

    out_zip = os.path.join(out_dir, f"{batch_name}.zip")
    with open(out_zip, "wb") as f:
        f.write(zip_bytes)
    log(f"Wrote ZIP: {out_zip}")

    if not execute:
        log("DRY RUN done.")
        return

    fusion_cfg = cfg["fusion"]
    token = resolve_token(cfg)
    fusion = Fusion(
        fusion_cfg["base_url"],
        fusion_cfg.get("api_version", "11.13.18.05"),
        token,
        verify_tls=bool(fusion_cfg.get("verify_tls", True)),
        timeout_sec=int(fusion_cfg.get("timeout_sec", 180)),
    )

    doc_acc = cfg.get("fbdi", {}).get("document_account") or "fin$/assets$/imports$"
    log(f"Uploading importBulkData doc_account={doc_acc}")
    up = import_bulk_data(fusion, zip_bytes, os.path.basename(out_zip), doc_acc)
    log(json.dumps({k: up.get(k) for k in ["OperationName","FileName","DocumentAccount","ReqstId","DocumentId","LoadRequestId"] if k in up}, indent=2))

    jobs = cfg.get("jobs", {})
    poll = cfg.get("poll", {})
    poll_sec = int(poll.get("poll_sec", 15))
    poll_timeout = int(poll.get("poll_timeout_sec", 3600))

    li = jobs.get("load_interface", {}) or {}
    if li.get("enabled"):
        rid = ess_submit(fusion, li["job_package"], li["job_def"], li["params"].format(file_name=os.path.basename(out_zip), document_account=doc_acc))
        ess_poll(fusion, rid, poll_sec=poll_sec, timeout_sec=poll_timeout)

    pm = jobs.get("post_mass_transfers") or {}
    rid_pm = ess_submit(fusion, pm["job_package"], pm["job_def"], pm["params"].format(batch_name=batch_name))
    ess_poll(fusion, rid_pm, poll_sec=poll_sec, timeout_sec=poll_timeout)

    ca = jobs.get("create_accounting", {}) or {}
    if ca.get("enabled"):
        end_date = cfg.get("defaults", {}).get("transfer_date") or (cfg.get("requests")[0].get("transfer_date"))
        for ledger_name in (ca.get("ledgers") or []):
            rid_ca = ess_submit(fusion, ca["job_package"], ca["job_def"], ca["params"].format(ledger_name=ledger_name, end_date=end_date))
            ess_poll(fusion, rid_ca, poll_sec=poll_sec, timeout_sec=poll_timeout)

    log("DONE.")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", required=True)
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--execute", action="store_true")
    ap.add_argument("--out-dir", default="_out_fbdi")
    args = ap.parse_args()

    if not args.dry_run and not args.execute:
        die("Specify --dry-run or --execute")

    with open(args.config, "r", encoding="utf-8") as f:
        cfg = json.load(f)

    run(cfg, execute=args.execute, out_dir=args.out_dir)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
