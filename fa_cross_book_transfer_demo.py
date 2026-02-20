#!/usr/bin/env python3
"""
Oracle Fusion Fixed Assets (FA) — End-to-End Cross-Book Transfer Pipeline
=========================================================================

Complete pipeline for a cross-book asset transfer (UK → US) including
subledger accounting, intercompany balancing, and GL posting.

How Oracle Fusion actually handles each phase
----------------------------------------------

FA layer (processTransaction REST calls via erpintegrations):
  • getAssetInformation – read-only query
  • retireAsset         – full retirement in the source book
  • addAsset            – new asset in the destination book

Subledger Accounting layer (XLA):
  • "Create Accounting" ESS job (XLAACCPB) processes the FA accounting
    events and generates journal entries in XLA_AE_HEADERS / XLA_AE_LINES.
  • The same job can optionally Transfer to GL and Post in GL in one shot
    (parameters 8 = Y, 9 = Y).

Intercompany Balancing:
  • NOT a separate API call.
  • GL Intercompany Balancing Rules fire automatically during
    "Transfer Journal Entries to GL" (journal import).
  • When subledger journal lines span multiple legal entities /
    primary-balancing-segment values the GL engine auto-inserts
    IC Receivable (DR) and IC Payable (CR) balancing lines.
  • Rules are evaluated in precedence order:
      1. Primary balancing segment rules
      2. Legal entity rules
      3. Ledger rules
      4. Chart of accounts rules  (catch-all)
  • Pre-requisite: configure the rules in
      Setup → General Ledger → Ledgers → Intercompany Balancing Rules.

GL layer:
  • "Transfer Journal Entries to GL" ESS imports XLA journals into GL
    and triggers IC balancing rules.
  • "Post Journals" ESS posts the journals (moves status U → P).

Pipeline Steps
--------------
  1. GET_INFO             getAssetInformation  (read-only)
  2. RETIRE               retireAsset          (source book)
  3. ADD                   addAsset             (destination book)
  4. CREATE_ACCOUNTING     Create Accounting ESS  (XLAACCPB)
  5. INTERCOMPANY          Two modes:
                             auto_balance — relies on GL IC Balancing Rules
                               (fires automatically during Transfer-to-GL)
                             fbdi — generates FUN FBDI CSVs, uploads via
                               importBulkData API, runs Import IC + Transfer
                               IC to GL ESS jobs
  6. TRANSFER_GL           Transfer to GL ESS     (+ IC auto-balance)
  7. POST_GL               Post Journals ESS
  8. RECONCILE             Validate end-to-end

If you set  accounting.transfer_to_gl = true  and  accounting.post_in_gl = true
in your config, steps 6 and 7 are folded into step 4 (Create Accounting does
them in one pass) and the pipeline skips the separate Transfer / Post steps.

Authentication
--------------
  Authorization: Bearer <JWT access token>

Environment variables
---------------------
  FUSION_BASE_URL           e.g. https://<pod>.fa.<region>.oraclecloud.com
  FUSION_API_VERSION        e.g. 11.13.18.05
  FUSION_BEARER_TOKEN       paste token  OR
  FUSION_BEARER_TOKEN_FILE  path to file containing token

Usage
-----
  # Dry run
  python fa_cross_book_transfer_demo.py --config demo_cross_book_uk_to_us.json --dry-run

  # Execute full pipeline
  python fa_cross_book_transfer_demo.py --config demo_cross_book_uk_to_us.json --execute

  # Run selected steps
  python fa_cross_book_transfer_demo.py --config demo_cross_book_uk_to_us.json --execute \\
      --steps get_info,retire,add,create_accounting,transfer_gl,post_gl,reconcile

  # Resume from a later step
  python fa_cross_book_transfer_demo.py --config demo_cross_book_uk_to_us.json --execute \\
      --resume-from create_accounting
"""

from __future__ import annotations

import argparse
import base64
import csv
import datetime as _dt
import io
import json
import os
import sys
import time
import traceback
import zipfile
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple

import requests

# ═══════════════════════════════════════════════════════════════════════════
#  Constants
# ═══════════════════════════════════════════════════════════════════════════

ADF_CONTENT_TYPE = "application/vnd.oracle.adf.resourceitem+json"
REST_HEADERS: Dict[str, str] = {
    "Content-Type": ADF_CONTENT_TYPE,
    "Accept": "application/json",
    "REST-header-version": "4",
}

# ────────── ESS job coordinates (Oracle Fusion 23D +) ──────────
#
# Create Accounting  (XLA subledger)
ESS_CREATE_ACCTG_PKG = (
    "/oracle/apps/ess/financials/commonModules/shared/common/essJobs/"
)
ESS_CREATE_ACCTG_JOB = "XLAACCPB"
#
# Transfer Journal Entries to General Ledger
ESS_TRANSFER_GL_PKG = (
    "/oracle/apps/ess/financials/generalLedger/programs/common/"
)
ESS_TRANSFER_GL_JOB = "JournalImportLauncher"
#
# Post Journals
ESS_POST_GL_PKG = (
    "/oracle/apps/ess/financials/generalLedger/programs/common/"
)
ESS_POST_GL_JOB = "PostJournals"

# Import Intercompany Transactions (FUN FBDI)
ESS_IC_IMPORT_PKG = "/oracle/apps/ess/financials/intercompany/transactions/"
ESS_IC_IMPORT_JOB = "FunImportBatchesJob"
#
# Transfer Intercompany Transactions to GL
ESS_IC_XFER_GL_PKG = "/oracle/apps/ess/financials/intercompany/transactions/"
ESS_IC_XFER_GL_JOB = "FunXferBatchesToGL"

# Application short name used in Create Accounting for Fixed Assets
XLA_FA_APP_NAME = "Assets"
# Internal XLA application id (used only in validation SQL)
XLA_FA_APP_ID = 140

# ESS terminal statuses
ESS_TERMINAL = frozenset({"SUCCEEDED", "ERROR", "WARNING", "CANCELLED"})

# UCM document account for intercompany FBDI uploads
UCM_IC_DOC_ACCOUNT = "fin$/intercompanyTransaction$/import$"


# ═══════════════════════════════════════════════════════════════════════════
#  Pipeline steps
# ═══════════════════════════════════════════════════════════════════════════

class Step(str, Enum):
    GET_INFO          = "get_info"
    RETIRE            = "retire"
    ADD               = "add"
    CREATE_ACCOUNTING = "create_accounting"
    INTERCOMPANY      = "intercompany"
    TRANSFER_GL       = "transfer_gl"
    POST_GL           = "post_gl"
    RECONCILE         = "reconcile"

    def __str__(self) -> str:  # noqa: D105
        return self.value


ALL_STEPS: List[Step] = list(Step)


# ═══════════════════════════════════════════════════════════════════════════
#  Helpers
# ═══════════════════════════════════════════════════════════════════════════

def _num(x: Any) -> Optional[float]:
    """Try to coerce *x* to float; return None on failure."""
    if x is None:
        return None
    try:
        return float(str(x).strip())
    except Exception:
        return None


def _s(x: Any, default: str = "") -> str:
    """Safe-string with fallback."""
    return str(x).strip() if x is not None else default


def _today() -> str:
    return _dt.date.today().isoformat()


def _stamp() -> str:
    return _dt.datetime.now().strftime("%Y%m%d%H%M%S")


def _log(tag: str, msg: str, **kw: Any) -> None:
    ts = _dt.datetime.now().strftime("%H:%M:%S")
    extra = "  ".join(f"{k}={v}" for k, v in kw.items())
    line = f"[{ts}] [{tag}] {msg}"
    if extra:
        line += f"  {extra}"
    print(line)


def _banner(title: str) -> None:
    bar = "=" * 72
    print(f"\n{bar}\n  {title}\n{bar}")


# ═══════════════════════════════════════════════════════════════════════════
#  Bearer-token resolution
# ═══════════════════════════════════════════════════════════════════════════

def load_bearer_token(
    cli_token: Optional[str] = None,
    cli_token_file: Optional[str] = None,
) -> str:
    """Return a clean bearer token string (no "Bearer " prefix)."""
    raw = (
        _s(cli_token) if cli_token
        else _s(os.getenv("FUSION_BEARER_TOKEN"))
    )
    if raw:
        if raw.lower().startswith("bearer "):
            raw = raw.split(" ", 1)[1].strip()
        return raw

    path = cli_token_file or os.getenv("FUSION_BEARER_TOKEN_FILE")
    if path:
        p = path if os.path.isabs(path) else os.path.join(os.getcwd(), path)
        with open(p, encoding="utf-8") as fh:
            raw = fh.read().strip()
        if raw.lower().startswith("bearer "):
            raw = raw.split(" ", 1)[1].strip()
        if not raw:
            raise RuntimeError(f"Token file is empty: {p}")
        return raw

    raise RuntimeError(
        "No bearer token found.  "
        "Set FUSION_BEARER_TOKEN / FUSION_BEARER_TOKEN_FILE "
        "or pass --bearer-token / --bearer-token-file."
    )


# ═══════════════════════════════════════════════════════════════════════════
#  REST helpers
# ═══════════════════════════════════════════════════════════════════════════

def _session(token: str) -> requests.Session:
    s = requests.Session()
    s.headers.update(REST_HEADERS)
    s.headers["Authorization"] = f"Bearer {token}"
    return s


def _post_erp(
    base_url: str,
    api_ver: str,
    token: str,
    payload: Dict[str, Any],
    *,
    timeout: int = 120,
    verify: bool = True,
) -> Dict[str, Any]:
    """POST  /fscmRestApi/resources/{ver}/erpintegrations"""
    url = f"{base_url.rstrip('/')}/fscmRestApi/resources/{api_ver}/erpintegrations"
    with _session(token) as s:
        r = s.post(url, json=payload, timeout=timeout, verify=verify)
    if not r.ok:
        raise RuntimeError(
            f"HTTP {r.status_code} → {url}\n"
            f"Payload:\n{json.dumps(payload, indent=2)}\n\n"
            f"Response:\n{r.text}"
        )
    try:
        return r.json()
    except Exception as exc:
        raise RuntimeError(f"Non-JSON response from {url}:\n{r.text}") from exc


# ═══════════════════════════════════════════════════════════════════════════
#  processTransaction  ParameterList helpers
# ═══════════════════════════════════════════════════════════════════════════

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


# ═══════════════════════════════════════════════════════════════════════════
#  ESS  (Enterprise Scheduler Service)  helpers
# ═══════════════════════════════════════════════════════════════════════════

def _submit_ess(
    base_url: str, api_ver: str, token: str,
    pkg: str, job: str, params: str,
    *, timeout: int = 120, verify: bool = True,
) -> int:
    """Submit an ESS scheduled process.  Returns request-id."""
    payload = {
        "OperationName": "submitESSJobRequest",
        "JobPackageName": pkg,
        "JobDefName": job,
        "ESSParameters": params,
    }
    _log("ESS", f"Submitting {job}", pkg=pkg, params=params)
    resp = _post_erp(base_url, api_ver, token, payload,
                     timeout=timeout, verify=verify)
    
    # Handle ReqstId as string or int
    reqst_id_raw = resp.get("ReqstId") or resp.get("RequestId")
    if reqst_id_raw is None:
        # Check for error messages in common Oracle Fusion response fields
        error_msg = (
            resp.get("ErrorMessage") or
            resp.get("ErrorDetails") or
            resp.get("Status") or
            resp.get("Message")
        )
        err_detail = f"\nError: {error_msg}" if error_msg else ""
        raise RuntimeError(
            f"ESS submit failed — no ReqstId in response.{err_detail}\n"
            f"Full response:\n{json.dumps(resp, indent=2)}"
        )
    
    try:
        rid = int(str(reqst_id_raw).strip())
    except (ValueError, TypeError):
        rid = -1
    
    if rid <= 0:
        # Check for error messages
        error_msg = (
            resp.get("ErrorMessage") or
            resp.get("ErrorDetails") or
            resp.get("Status") or
            resp.get("Message") or
            f"ReqstId={reqst_id_raw} (invalid)"
        )
        raise RuntimeError(
            f"ESS submit failed — invalid ReqstId.\n"
            f"Error: {error_msg}\n"
            f"Full response:\n{json.dumps(resp, indent=2)}"
        )
    
    _log("ESS", f"request_id={rid}")
    return rid


def _ess_status(
    base_url: str, api_ver: str, token: str,
    rid: int, *, verify: bool = True,
) -> str:
    """Get current status of an ESS job."""
    resp = _post_erp(
        base_url, api_ver, token,
        {"OperationName": "getESSJobStatus", "ReqstId": str(rid)},
        verify=verify,
    )
    return resp.get("RequestStatus", "UNKNOWN")


def _poll_ess(
    base_url: str, api_ver: str, token: str,
    rid: int, *, interval: int = 15, max_polls: int = 40,
    verify: bool = True,
) -> str:
    """Block until ESS job reaches a terminal status."""
    for n in range(1, max_polls + 1):
        st = _ess_status(base_url, api_ver, token, rid, verify=verify)
        _log("ESS", f"  poll #{n}  rid={rid} → {st}")
        if st in ESS_TERMINAL:
            return st
        time.sleep(interval)
    raise RuntimeError(
        f"ESS {rid} did not finish after {max_polls} polls "
        f"({max_polls * interval}s)."
    )


# ═══════════════════════════════════════════════════════════════════════════
#  Payload builders — processTransaction
# ═══════════════════════════════════════════════════════════════════════════

def _req_get_asset_info(asset_id: int, book: str) -> Dict[str, Any]:
    return {
        "OperationName": "processTransaction-getAssetInformation",
        "ParameterList": _plkv(
            {"P_ASSET_ID": asset_id, "P_BOOK_TYPE_CODE": book}
        ),
    }


def _req_retire_asset(
    asset_id: int, book: str, cost_retired: float,
    *,
    date_retired: Optional[str] = None,
    prorate_convention: Optional[str] = None,
    proceeds_of_sale: Optional[float] = None,
    cost_of_removal: Optional[float] = None,
) -> Dict[str, Any]:
    p: Dict[str, Any] = {
        "P_ASSET_ID": asset_id,
        "P_BOOK_TYPE_CODE": book,
        "P_COST_RETIRED": cost_retired,
        "P_TRX_ATTRIBUTE1": "d",
        "P_TRX_ATTRIBUTE2": "d",
    }
    if date_retired:
        p["P_DATE_RETIRED"] = f"'{date_retired}'"
    if prorate_convention:
        p["P_RETIREMENT_PRORATE_CONVENTION"] = prorate_convention
    if proceeds_of_sale is not None:
        p["P_PROCEEDS_OF_SALE"] = proceeds_of_sale
    if cost_of_removal is not None:
        p["P_COST_OF_REMOVAL"] = cost_of_removal
    return {
        "OperationName": "processTransaction-retireAsset",
        "ParameterList": _plkv(p),
    }


def _req_add_asset(
    *,
    book: str, asset_number: str, description: str,
    category_id: int, pis_date: str, cost: float,
    expense_ccid: int, location_id: int,
    assigned_to: int = -1,
    manufacturer: str = "DEMO",
    model: str = "DEMO",
    asset_type: str = "CAPITALIZED",
) -> Dict[str, Any]:
    return {
        "OperationName": "processTransaction-addAsset",
        "ParameterList": _plkv({
            "P_BOOK_TYPE_CODE": book,
            "PX_ASSET_NUMBER": asset_number,
            "P_DESCRIPTION": description,
            "P_MANUFACTURER_NAME": manufacturer,
            "P_MODEL_NUMBER": model,
            "P_ASSET_TYPE": asset_type,
            "P_CATEGORY_ID": category_id,
            "P_DATE_PLACED_IN_SERVICE": f"'{pis_date}'",
            "P_COST": cost,
            "P_TRX_ATTRIBUTE1": "d",
            "P_TRX_ATTRIBUTE2": "d",
            "P_D_TRX_ATTRIBUTE1": "d",
            "P_D_TRX_ATTRIBUTE2": "d",
            "P_DISTRIBUTION_ID_TBL": "'1'",
            "P_ASSIGNED_TO_TBL": f"'{assigned_to}'",
            "P_UNITS_ASSIGNED_TBL": "'1'",
            "P_TRANSACTION_UNITS_TBL": "'1'",
            "P_EXPENSE_CCID_TBL": f"'{expense_ccid}'",
            "P_LOCATION_CCID_TBL": f"'{location_id}'",
        }),
    }


# ═══════════════════════════════════════════════════════════════════════════
#  ESS parameter builders
# ═══════════════════════════════════════════════════════════════════════════

def _ess_create_acctg(
    *,
    subledger_app: str = "Assets",
    ledger_name: str,
    end_date: str = "#NULL",
    mode: str = "F",
    process_events: str = "All",
    report: str = "S",  # "S" = Summary, "D" = Detail, "#NULL" = None
    transfer_to_gl: str = "N",
    post_in_gl: str = "N",
    include_user_trx_id: str = "N",  # "N" = No, "Y" = Yes
    gl_batch_name: str = "#NULL",
    process_category: str = "#NULL",
) -> str:
    """
    Build comma-separated ESSParameters for Create Accounting (XLAACCPB).

    Parameter positions (Oracle Fusion 23D+):
      1   Subledger Application   "Assets"
      2   Ledger                  ledger name
      3   Process Category        #NULL
      4   End Date                YYYY-MM-DD or #NULL
      5   Accounting Mode         D = Draft, F = Final
      6   Process Events          "All" or "Errors Only"
      7   Report Style            "S" = Summary, "D" = Detail, "#NULL" = None
      8   Transfer to GL          Y / N
      9   Post in GL              Y / N
      10  Include User Trx Id     "N" = No, "Y" = Yes, "#NULL" = default
      11  GL Batch Name           text or #NULL

    When (8)=Y the journal import into GL fires IC Balancing Rules
    automatically — no separate intercompany step required.
    """
    return ",".join([
        subledger_app,   # 1
        ledger_name,     # 2
        process_category,  # 3
        end_date,        # 4
        mode,            # 5
        process_events,  # 6
        report,          # 7
        transfer_to_gl,  # 8
        post_in_gl,      # 9
        include_user_trx_id,  # 10
        gl_batch_name,   # 11
    ])


def _ess_xfer_gl(ledger_id: int, source: str = "Assets") -> str:
    """
    ESSParameters for Transfer Journal Entries to GL (JournalImportLauncher).

    When this runs, GL Intercompany Balancing Rules automatically generate
    IC receivable / payable lines for cross-entity journals.

      1  Ledger ID
      2  Source  ("Assets" for FA subledger)
      3  Group ID  (#NULL = all pending)
    """
    return f"{ledger_id},{source},#NULL"


def _ess_post_gl(ledger_id: int, period: str) -> str:
    """
    ESSParameters for Post Journals.

      1  Ledger ID
      2  Period Name
      3  Source   (#NULL = all)
      4  Category (#NULL = all)
      5  Group ID (#NULL = all)
    """
    return f"{ledger_id},{period},#NULL,#NULL,#NULL"


# ═══════════════════════════════════════════════════════════════════════════
#  FBDI CSV generators + UCM upload  (intercompany via FUN module)
#
#  ┌─────────────────────────────────────────────────────────────────────┐
#  │  WHAT IS FUN?                                                       │
#  │                                                                     │
#  │  FUN = "Funds Transfer" — the Oracle module that manages            │
#  │  intercompany transactions in Oracle Fusion Financials.             │
#  │                                                                     │
#  │  When two legal entities need to record a transfer between each     │
#  │  other (e.g., UK LE pays an expense on behalf of US LE), a FUN     │
#  │  intercompany transaction is the formal record.  It tracks:         │
#  │    • Initiator (provider) legal entity + their distribution lines   │
#  │    • Recipient (receiver) legal entity + their distribution lines   │
#  │    • Currency, GL date, approval status                             │
#  │    • IC Receivable on initiator side, IC Payable on recipient side  │
#  │                                                                     │
#  │  Key database tables:                                               │
#  │    FUN_TRX_BATCHES       – batch grouping                          │
#  │    FUN_TRX_HEADERS       – one row per IC transaction              │
#  │      columns: trx_id, batch_id, initiator_id, recipient_id,       │
#  │               trx_number, gl_date, currency_code, status,          │
#  │               description                                          │
#  │    FUN_DIST_LINES        – distribution lines (DR / CR)            │
#  │      columns: dist_id, trx_id, line_number, party_type_flag,      │
#  │               amount_dr, amount_cr, ccid (code_combination_id)     │
#  │    FUN_INTERFACE_HEADERS – staging table for FBDI import           │
#  │    FUN_INTERFACE_DIST_LINES – staging dist lines for FBDI import   │
#  │                                                                     │
#  │  Lifecycle:                                                         │
#  │    1. Transaction created (status = NEW / SENT)                    │
#  │    2. Recipient approves  (status = APPROVED)                      │
#  │    3. Accounting created  (Create Accounting runs for FUN)         │
#  │    4. Transferred to GL   (journal entries land in GL)             │
#  │    5. Posted in GL        (status = COMPLETE)                      │
#  └─────────────────────────────────────────────────────────────────────┘
#
#  ┌─────────────────────────────────────────────────────────────────────┐
#  │  HOW FBDI UPLOAD WORKS  (importBulkData → UCM → interface tables)  │
#  │                                                                     │
#  │  Oracle Fusion has no direct "POST /intercompanyTransactions"       │
#  │  REST endpoint.  The supported programmatic approach is FBDI:       │
#  │                                                                     │
#  │  Step 1 — Generate CSV files                                        │
#  │    • FunInterfaceHeaders.csv    (batch + header columns)            │
#  │    • FunInterfaceDistLines.csv  (distribution lines)                │
#  │    Column layouts match the Oracle-supplied FBDI template           │
#  │    "Import Intercompany Transactions".                              │
#  │                                                                     │
#  │  Step 2 — Zip the CSVs                                              │
#  │    Put both .csv files inside a single .zip archive.               │
#  │                                                                     │
#  │  Step 3 — Upload to UCM via importBulkData                          │
#  │    POST /fscmRestApi/resources/{ver}/erpintegrations                │
#  │    {                                                                │
#  │      "OperationName": "importBulkData",                            │
#  │      "DocumentContent": "<base64-encoded zip bytes>",              │
#  │      "ContentType": "zip",                                         │
#  │      "FileName": "IC_FAIC_20260213.zip",                           │
#  │      "DocumentAccount": "fin$/intercompanyTransaction$/import$",   │
#  │      "Comments": "..."                                             │
#  │    }                                                                │
#  │                                                                     │
#  │    DocumentAccount explained:                                       │
#  │      • This is the UCM (WebCenter Content) security-group path     │
#  │      • "$" replaces "/" in the path hierarchy                      │
#  │      • "fin$/intercompanyTransaction$/import$" maps to:            │
#  │           UCM → Financials → Intercompany Transaction → Import     │
#  │      • The erpintegrations service handles the upload to UCM       │
#  │        automatically — you do NOT need to call UCM/RIDC directly   │
#  │      • The response includes a DocumentId confirming the upload    │
#  │                                                                     │
#  │  Step 4 — Run "Import Intercompany Transactions" ESS job            │
#  │    submitESSJobRequest with FunImportBatchesJob                     │
#  │    • Reads the uploaded zip from UCM                                │
#  │    • Parses CSVs → loads rows into FUN_INTERFACE_HEADERS and       │
#  │      FUN_INTERFACE_DIST_LINES staging tables                       │
#  │    • Validates (LE names, CCIDs, currency, open period, etc.)      │
#  │    • On success → creates rows in FUN_TRX_HEADERS /               │
#  │      FUN_DIST_LINES (the real transaction tables)                  │
#  │    • Auto-approves if approval rules allow                         │
#  │                                                                     │
#  │  Step 5 — Run "Transfer IC Transactions to GL" ESS job              │
#  │    submitESSJobRequest with FunXferBatchesToGL                     │
#  │    • Creates GL journal entries from the approved FUN              │
#  │      intercompany transactions                                     │
#  │    • After this, the IC journals are visible in GL and can         │
#  │      be posted via Post Journals                                   │
#  └─────────────────────────────────────────────────────────────────────┘
# ═══════════════════════════════════════════════════════════════════════════

def _ic_fbdi_csvs(
    *,
    batch_number: str,
    initiator_le_name: str,
    recipient_le_name: str,
    gl_date: str,
    currency_code: str,
    amount: float,
    initiator_ccid: int,
    recipient_ccid: int,
    trx_type_name: str = "Intercompany Transaction",
    description: str = "FA cross-book transfer IC",
) -> Tuple[str, str]:
    """
    Generate the two FBDI CSVs for the Oracle-supplied template
    "Import Intercompany Transactions":
      • FunInterfaceHeaders.csv   (batch + header row)
      • FunInterfaceDistLines.csv (one initiator DR, one recipient CR)

    Returns (headers_csv, dist_csv).
    """
    trx_number = f"FAIC_{_stamp()}"

    # ── FunInterfaceHeaders ───────────────────────────────────────
    h_cols = [
        "BATCH_NUMBER", "INITIATOR_NAME", "RECIPIENT_NAME",
        "TRANSACTION_NUMBER", "GL_DATE", "TRANSACTION_TYPE_NAME",
        "CURRENCY_CODE", "EXCHANGE_RATE_TYPE",
        "BATCH_DESCRIPTION", "REJECT_ALLOW_RETURN_FLAG",
    ]
    h_row = [
        batch_number, initiator_le_name, recipient_le_name,
        trx_number, gl_date, trx_type_name,
        currency_code, "Corporate",
        description, "N",
    ]
    hbuf = io.StringIO()
    csv.writer(hbuf).writerows([h_cols, h_row])
    headers_csv = hbuf.getvalue()

    # ── FunInterfaceDistLines ─────────────────────────────────────
    d_cols = [
        "BATCH_NUMBER", "TRANSACTION_NUMBER", "LINE_NUMBER",
        "PARTY_TYPE_FLAG", "DIST_NUMBER",
        "AMOUNT_CR", "AMOUNT_DR", "CCID", "DESCRIPTION",
    ]
    # Initiator side (DR — IC Receivable)
    init_row = [
        batch_number, trx_number, 1, "I", 1,
        "", str(amount), str(initiator_ccid),
        f"IC Receivable – {description}",
    ]
    # Recipient side (CR — IC Payable)
    recip_row = [
        batch_number, trx_number, 2, "R", 1,
        str(amount), "", str(recipient_ccid),
        f"IC Payable – {description}",
    ]
    dbuf = io.StringIO()
    csv.writer(dbuf).writerows([d_cols, init_row, recip_row])
    dist_csv = dbuf.getvalue()

    return headers_csv, dist_csv


def _zip_csvs(headers_csv: str, dist_csv: str) -> bytes:
    """Zip the two FBDI CSVs into an in-memory archive."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("FunInterfaceHeaders.csv", headers_csv)
        zf.writestr("FunInterfaceDistLines.csv", dist_csv)
    return buf.getvalue()


def _upload_fbdi(
    base_url: str, api_ver: str, token: str,
    zip_bytes: bytes, filename: str,
    *, timeout: int = 120, verify: bool = True,
) -> Dict[str, Any]:
    """
    Upload an FBDI zip to Oracle UCM via erpintegrations importBulkData.

    This is the Oracle-supported REST API approach for loading data into
    FUN_INTERFACE_HEADERS / FUN_INTERFACE_DIST_LINES interface tables.
    """
    b64 = base64.b64encode(zip_bytes).decode("ascii")
    payload = {
        "OperationName": "importBulkData",
        "DocumentContent": b64,
        "ContentType": "zip",
        "FileName": filename,
        "DocumentAccount": UCM_IC_DOC_ACCOUNT,
        "Comments": "FA cross-book intercompany FBDI import",
    }
    _log("UCM", f"Uploading {filename} ({len(zip_bytes):,} bytes)")
    return _post_erp(base_url, api_ver, token, payload,
                     timeout=timeout, verify=verify)


# ═══════════════════════════════════════════════════════════════════════════
#  Pipeline
# ═══════════════════════════════════════════════════════════════════════════

class FAPipeline:
    """
    End-to-end FA cross-book transfer pipeline.

    Actual Oracle Fusion flow
    -------------------------
    1. retireAsset + addAsset            → FA transactions created
    2. Create Accounting (XLAACCPB)      → XLA journal entries created
    3. Transfer to GL (JournalImport)    → journals land in GL
       ↳  IC Balancing Rules fire here   → IC Receivable / Payable lines added
    4. Post Journals                     → journals posted (U → P)
    """

    def __init__(
        self,
        *,
        cfg: Dict[str, Any],
        base_url: str,
        api_ver: str,
        token: str,
        verify: bool = True,
        timeout: int = 120,
        poll_interval: int = 15,
        poll_max: int = 40,
        dry_run: bool = False,
    ) -> None:
        self.url = base_url
        self.ver = api_ver
        self.tok = token
        self.vfy = verify
        self.tmo = timeout
        self.pi  = poll_interval
        self.pm  = poll_max
        self.dry = dry_run

        self.src  = cfg.get("source", {})
        self.dst  = cfg.get("destination", {})
        self.ic   = cfg.get("intercompany", {})
        self.acct = cfg.get("accounting", {})
        self.opt  = cfg.get("options", {})

        # runtime state
        self.src_info: Dict[str, Any] = {}
        self.retire_resp: Dict[str, Any] = {}
        self.add_resp: Dict[str, Any] = {}
        self.ess: Dict[str, int] = {}         # label → request_id
        self._ok = False

    # ── thin wrappers ─────────────────────────────────────────────────

    def _erp(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        return _post_erp(self.url, self.ver, self.tok, payload,
                         timeout=self.tmo, verify=self.vfy)

    def _submit(self, label: str, pkg: str, job: str, params: str) -> int:
        rid = _submit_ess(self.url, self.ver, self.tok,
                          pkg, job, params,
                          timeout=self.tmo, verify=self.vfy)
        self.ess[label] = rid
        return rid

    def _poll(self, rid: int) -> str:
        return _poll_ess(self.url, self.ver, self.tok, rid,
                         interval=self.pi, max_polls=self.pm,
                         verify=self.vfy)

    # ── config resolution ─────────────────────────────────────────────

    def _r(self) -> None:
        """Resolve all derived fields (idempotent after src_info available)."""
        s, d = self.src, self.dst

        # source
        self.src_aid  = int(s["asset_id"])
        self.src_book = _s(s["book_type_code"])
        self.src_lid  = int(s.get("ledger_id", 0))
        self.src_lnm  = _s(s.get("ledger_name"))

        # destination
        self.dst_book = _s(d["book_type_code"])
        self.dst_cat  = int(d["category_id"])
        self.dst_ccid = int(d["expense_ccid"])
        self.dst_loc  = int(d["location_id"])
        self.dst_lid  = int(d.get("ledger_id", 0))
        self.dst_lnm  = _s(d.get("ledger_name"))

        # cost
        cfg_cost = _num(s.get("cost_retired"))
        api_cost = _num(self.src_info.get("X_COST")) if self.src_info else None
        self.cost_ret = cfg_cost if cfg_cost is not None else api_cost
        if self.cost_ret is None:
            if not self.dry:
                raise RuntimeError(
                    "Cannot determine retirement cost.  "
                    "Set source.cost_retired or ensure getAssetInformation returns X_COST."
                )
            self.cost_ret = 1.0
            _log("WARN", "Retirement cost unknown — using 1.0 for dry run.")
        self.dst_cost = _num(d.get("cost")) or self.cost_ret

        # dates
        self.ret_date = _s(s.get("retirement_date"), _today())
        self.dst_pis  = _s(d.get("date_placed_in_service"), _today())

        # optional retire fields
        self.ret_conv    = s.get("retirement_convention")
        self.ret_proceed = _num(s.get("proceeds_of_sale"))
        self.ret_remove  = _num(s.get("cost_of_removal"))

        # destination asset number
        pfx = _s(self.opt.get("asset_number_prefix", "XFER_"))
        an  = d.get("asset_number")
        self.dst_an   = _s(an) if an else f"{pfx}{self.src_aid}_{_stamp()}"

        # destination description
        desc = d.get("description")
        self.dst_desc = _s(desc) if desc else f"XFER from {self.src_book} asset {self.src_aid}"

        self.dst_asn  = int(d.get("assigned_to", -1))
        self.dst_mfr  = _s(d.get("manufacturer_name"), "DEMO")
        self.dst_mdl  = _s(d.get("model_number"), "DEMO")
        self.dst_typ  = _s(d.get("asset_type"), "CAPITALIZED")

        # accounting
        self.gl_per  = _s(self.acct.get("gl_period"))
        self.acct_dt = _s(self.acct.get("accounting_date"), _today())
        #   If true, Create Accounting does Transfer+Post in one shot
        self.xfer_in_ca = bool(self.acct.get("transfer_to_gl", False))
        self.post_in_ca = bool(self.acct.get("post_in_gl", False))

        # intercompany
        self.ic_mode      = _s(self.ic.get("mode"), "auto_balance")  # auto_balance | fbdi
        self.ic_currency  = _s(self.ic.get("currency_code"), "USD")
        self.ic_trx_type  = _s(self.ic.get("transaction_type_name"),
                               "Intercompany Transaction")
        self.ic_init_ccid = int(self.ic.get("initiator_dist_ccid", 0))
        self.ic_rcpt_ccid = int(self.ic.get("recipient_dist_ccid", 0))
        self.src_le_name  = _s(s.get("legal_entity_name"), "Source LE")
        self.dst_le_name  = _s(d.get("legal_entity_name"), "Dest LE")

        self._ok = True

    # ── STEP 1  Get Asset Info ────────────────────────────────────────

    def step_get_info(self) -> None:
        _banner("STEP 1 · getAssetInformation (read-only)")
        self._r()

        req = _req_get_asset_info(self.src_aid, self.src_book)
        _log("INFO", "Payload:")
        print(json.dumps(req, indent=2))

        resp = self._erp(req)
        self.src_info = parse_pl(resp.get("ParameterList"))
        _log("INFO", "Response:")
        print(json.dumps(self.src_info, indent=2))

        # re-resolve with live data (cost, etc.)
        self._ok = False
        self._r()

    # ── STEP 2  Retire ────────────────────────────────────────────────

    def step_retire(self) -> None:
        _banner("STEP 2 · retireAsset  (source book)")
        self._r()

        req = _req_retire_asset(
            self.src_aid, self.src_book, self.cost_ret,
            date_retired=self.ret_date,
            prorate_convention=self.ret_conv,
            proceeds_of_sale=self.ret_proceed,
            cost_of_removal=self.ret_remove,
        )
        _log("INFO", "Payload:")
        print(json.dumps(req, indent=2))

        if self.dry:
            _log("DRY", "Skipped."); return

        resp = self._erp(req)
        self.retire_resp = parse_pl(resp.get("ParameterList"))
        _log("INFO", "Response:")
        print(json.dumps(self.retire_resp, indent=2))
        if self.retire_resp.get("X_RETURN_STATUS") != "S":
            raise RuntimeError(f"retireAsset FAILED:\n{json.dumps(self.retire_resp, indent=2)}")
        _log("OK", "Asset retired.",
             retirement_id=self.retire_resp.get("X_RETIREMENT_ID"),
             txn_hdr=self.retire_resp.get("X_TRANSACTION_HEADER_ID"))

    # ── STEP 3  Add ──────────────────────────────────────────────────

    def step_add(self) -> None:
        _banner("STEP 3 · addAsset  (destination book)")
        self._r()

        req = _req_add_asset(
            book=self.dst_book, asset_number=self.dst_an,
            description=self.dst_desc, category_id=self.dst_cat,
            pis_date=self.dst_pis, cost=self.dst_cost,
            expense_ccid=self.dst_ccid, location_id=self.dst_loc,
            assigned_to=self.dst_asn, manufacturer=self.dst_mfr,
            model=self.dst_mdl, asset_type=self.dst_typ,
        )
        _log("INFO", "Payload:")
        print(json.dumps(req, indent=2))

        if self.dry:
            _log("DRY", "Skipped."); return

        resp = self._erp(req)
        self.add_resp = parse_pl(resp.get("ParameterList"))
        _log("INFO", "Response:")
        print(json.dumps(self.add_resp, indent=2))
        if self.add_resp.get("X_RETURN_STATUS") != "S":
            raise RuntimeError(f"addAsset FAILED:\n{json.dumps(self.add_resp, indent=2)}")
        _log("OK", "Asset added.",
             asset_number=self.add_resp.get("PX_ASSET_NUMBER", self.dst_an),
             txn_hdr=self.add_resp.get("X_TRANSACTION_HEADER_ID"))

    # ── STEP 4  Create Accounting (XLA) ──────────────────────────────

    def step_create_accounting(self) -> None:
        _banner("STEP 4 · Create Accounting  (XLAACCPB)")
        self._r()

        xfer_flag = "Y" if self.xfer_in_ca else "N"
        post_flag = "Y" if self.post_in_ca else "N"

        if self.xfer_in_ca:
            _log("INFO",
                 "Transfer-to-GL = Y  →  IC Balancing Rules will fire during "
                 "this step.  Steps 6 & 7 will be skipped.")
        if self.post_in_ca:
            _log("INFO", "Post-in-GL = Y  →  journals will also be posted.")

        for tag, lnm in [("SRC", self.src_lnm), ("DST", self.dst_lnm)]:
            if not lnm:
                _log("SKIP", f"No ledger_name for {tag}; cannot Create Accounting.")
                continue

            params = _ess_create_acctg(
                subledger_app=XLA_FA_APP_NAME,
                ledger_name=lnm,
                end_date=self.acct_dt or "#NULL",
                mode="F",
                process_events="All",  # "All" or "Errors Only"
                report="S",  # "S" = Summary, "D" = Detail, "#NULL" = None
                transfer_to_gl=xfer_flag,
                post_in_gl=post_flag,
                include_user_trx_id="N",  # "N" = No, "Y" = Yes
                gl_batch_name="#NULL",
                process_category="#NULL",
            )
            _log("INFO", f"{tag} ESS params: {params}")

            if self.dry:
                _log("DRY", f"Skipped {tag}."); continue

            rid = self._submit(f"create_acctg_{tag}", ESS_CREATE_ACCTG_PKG,
                               ESS_CREATE_ACCTG_JOB, params)
            st = self._poll(rid)
            if st != "SUCCEEDED":
                _log("WARN", f"Create Accounting {tag} → {st}", rid=rid)
            else:
                _log("OK", f"Create Accounting {tag} succeeded.", rid=rid)

    # ── STEP 5  Intercompany ─────────────────────────────────────────

    def step_intercompany(self) -> None:
        _banner("STEP 5 · Intercompany Accounting")
        self._r()

        if self.ic_mode == "auto_balance":
            self._ic_auto_balance()
        elif self.ic_mode == "fbdi":
            self._ic_fbdi()
        else:
            raise RuntimeError(f"Unknown intercompany.mode: {self.ic_mode!r}")

    def _ic_auto_balance(self) -> None:
        """
        auto_balance mode — GL Intercompany Balancing Rules handle everything.

        The rules fire automatically during Transfer-to-GL (step 6).
        When subledger journal lines span multiple legal entities /
        primary-balancing-segment values, GL auto-inserts:
          DR  Intercompany Receivable  (sending entity)
          CR  Intercompany Payable     (receiving entity)

        Nothing to call here — just validate setup.
        """
        _log("INFO", "Mode = auto_balance")
        _log("INFO",
             "IC entries will be auto-generated during Transfer-to-GL (step 6).")
        print("""
    ╔══════════════════════════════════════════════════════════════════════╗
    ║  GL Intercompany Balancing Rules — Setup Checklist                 ║
    ╠══════════════════════════════════════════════════════════════════════╣
    ║  Setup → General Ledger → Ledgers → Intercompany Balancing Rules   ║
    ║                                                                    ║
    ║  Rule precedence:                                                  ║
    ║    1. Primary balancing segment rules                              ║
    ║    2. Legal entity rules                                           ║
    ║    3. Ledger rules                                                 ║
    ║    4. Chart of accounts rules  (catch-all)                         ║
    ║                                                                    ║
    ║  Each rule defines:                                                ║
    ║    • IC Receivable account template  (asset-type)                  ║
    ║    • IC Payable account template     (liability-type)              ║
    ║    • Source / Category filter                                      ║
    ║    • Transaction type filter                                       ║
    ╚══════════════════════════════════════════════════════════════════════╝
""")
        _log("OK", "No API call needed — IC handled at Transfer-to-GL.")

    def _ic_fbdi(self) -> None:
        """
        fbdi mode — create an explicit FUN intercompany transaction via API.

        Oracle-supported programmatic flow:
          1. Generate FunInterfaceHeaders.csv + FunInterfaceDistLines.csv
          2. Zip them
          3. Upload to UCM via erpintegrations importBulkData
          4. Run "Import Intercompany Transactions" ESS job
          5. Run "Transfer IC Transactions to GL" ESS job
        """
        _log("INFO", "Mode = fbdi  (FUN Intercompany via importBulkData API)")

        # Validate config
        missing = []
        if self.src_le_name in ("", "Source LE"):
            missing.append("source.legal_entity_name")
        if self.dst_le_name in ("", "Dest LE"):
            missing.append("destination.legal_entity_name")
        if self.ic_init_ccid <= 0:
            missing.append("intercompany.initiator_dist_ccid")
        if self.ic_rcpt_ccid <= 0:
            missing.append("intercompany.recipient_dist_ccid")
        if missing and not self.dry:
            raise RuntimeError(
                f"FBDI intercompany requires config: {', '.join(missing)}"
            )

        batch_number = f"FAIC_{_stamp()}"
        amount = self.dst_cost
        desc = (
            f"FA xfer: {self.src_book} asset {self.src_aid} "
            f"→ {self.dst_book} asset {self.dst_an}"
        )

        # 1) Generate CSVs
        hdr_csv, dist_csv = _ic_fbdi_csvs(
            batch_number=batch_number,
            initiator_le_name=self.src_le_name,
            recipient_le_name=self.dst_le_name,
            gl_date=self.acct_dt,
            currency_code=self.ic_currency,
            amount=amount,
            initiator_ccid=self.ic_init_ccid,
            recipient_ccid=self.ic_rcpt_ccid,
            trx_type_name=self.ic_trx_type,
            description=desc,
        )

        _log("INFO", "FunInterfaceHeaders.csv:"); print(hdr_csv)
        _log("INFO", "FunInterfaceDistLines.csv:"); print(dist_csv)

        if self.dry:
            _log("DRY", "Skipped FBDI upload + ESS jobs."); return

        # 2) Zip
        zb = _zip_csvs(hdr_csv, dist_csv)

        # 3) Upload to UCM via importBulkData API
        ucm_resp = _upload_fbdi(
            self.url, self.ver, self.tok,
            zb, f"IC_{batch_number}.zip",
            timeout=self.tmo, verify=self.vfy,
        )
        _log("INFO", "UCM response:")
        print(json.dumps(ucm_resp, indent=2))

        # 4) Import Intercompany Transactions ESS
        rid1 = self._submit("ic_import",
                            ESS_IC_IMPORT_PKG, ESS_IC_IMPORT_JOB, "#NULL")
        st1 = self._poll(rid1)
        if st1 != "SUCCEEDED":
            raise RuntimeError(
                f"Import IC Transactions ended with {st1} (rid={rid1})"
            )
        _log("OK", "IC transactions imported.", rid=rid1)

        # 5) Transfer IC Transactions to GL ESS
        rid2 = self._submit("ic_xfer_gl",
                            ESS_IC_XFER_GL_PKG, ESS_IC_XFER_GL_JOB, "#NULL")
        st2 = self._poll(rid2)
        if st2 != "SUCCEEDED":
            _log("WARN", f"IC Transfer to GL ended with {st2}", rid=rid2)
        else:
            _log("OK", "IC transactions transferred to GL.", rid=rid2)

    # ── STEP 6  Transfer to GL ───────────────────────────────────────

    def step_transfer_gl(self) -> None:
        _banner("STEP 6 · Transfer Journal Entries to GL  (+ IC auto-balance)")
        self._r()

        if self.xfer_in_ca:
            _log("SKIP",
                 "Transfer-to-GL was done inside Create Accounting (param 8 = Y).")
            return

        # ── Print IC Balancing Rules reminder ──
        print("""
    ╔══════════════════════════════════════════════════════════════════════╗
    ║  During journal import, GL Intercompany Balancing Rules fire       ║
    ║  automatically when journal lines span multiple legal entities.    ║
    ║                                                                    ║
    ║  The rules auto-insert:                                            ║
    ║    DR  Intercompany Receivable   (sending entity)                  ║
    ║    CR  Intercompany Payable      (receiving entity)                ║
    ║                                                                    ║
    ║  Rule precedence:                                                  ║
    ║    1. Primary balancing segment rules                              ║
    ║    2. Legal entity rules                                           ║
    ║    3. Ledger rules                                                 ║
    ║    4. Chart of accounts rules  (catch-all)                         ║
    ║                                                                    ║
    ║  Setup:  General Ledger → Ledgers → Intercompany Balancing Rules   ║
    ╚══════════════════════════════════════════════════════════════════════╝
""")

        for tag, lid in [("SRC", self.src_lid), ("DST", self.dst_lid)]:
            if lid <= 0:
                _log("SKIP", f"No ledger_id for {tag}.")
                continue

            params = _ess_xfer_gl(lid)
            _log("INFO", f"{tag} ESS params: {params}")

            if self.dry:
                _log("DRY", f"Skipped {tag}."); continue

            rid = self._submit(f"xfer_gl_{tag}", ESS_TRANSFER_GL_PKG,
                               ESS_TRANSFER_GL_JOB, params)
            st = self._poll(rid)
            if st != "SUCCEEDED":
                _log("WARN", f"Transfer GL {tag} → {st}", rid=rid)
            else:
                _log("OK", f"Transfer GL {tag} succeeded.", rid=rid)

    # ── STEP 7  Post Journals ────────────────────────────────────────

    def step_post_gl(self) -> None:
        _banner("STEP 7 · Post Journals in GL")
        self._r()

        if self.post_in_ca:
            _log("SKIP",
                 "Post-in-GL was done inside Create Accounting (param 9 = Y).")
            return

        if not self.gl_per:
            _log("SKIP", "No accounting.gl_period — cannot post.")
            return

        for tag, lid in [("SRC", self.src_lid), ("DST", self.dst_lid)]:
            if lid <= 0:
                _log("SKIP", f"No ledger_id for {tag}.")
                continue

            params = _ess_post_gl(lid, self.gl_per)
            _log("INFO", f"{tag} ESS params: {params}")

            if self.dry:
                _log("DRY", f"Skipped {tag}."); continue

            rid = self._submit(f"post_gl_{tag}", ESS_POST_GL_PKG,
                               ESS_POST_GL_JOB, params)
            st = self._poll(rid)
            if st != "SUCCEEDED":
                _log("WARN", f"Post GL {tag} → {st}", rid=rid)
            else:
                _log("OK", f"Post GL {tag} succeeded.", rid=rid)

    # ── STEP 8  Reconcile ────────────────────────────────────────────

    def step_reconcile(self) -> None:
        _banner("STEP 8 · Reconciliation")
        self._r()

        # ── summary ──
        print("\n--- Execution Summary ---")
        print(json.dumps({
            "source": {
                "asset_id": self.src_aid,
                "book": self.src_book,
                "ledger": self.src_lnm or self.src_lid,
                "cost_retired": self.cost_ret,
                "retirement_id": self.retire_resp.get("X_RETIREMENT_ID"),
                "retire_txn_hdr": self.retire_resp.get("X_TRANSACTION_HEADER_ID"),
            },
            "destination": {
                "book": self.dst_book,
                "ledger": self.dst_lnm or self.dst_lid,
                "asset_number": self.add_resp.get("PX_ASSET_NUMBER", self.dst_an),
                "cost": self.dst_cost,
                "add_txn_hdr": self.add_resp.get("X_TRANSACTION_HEADER_ID"),
            },
            "accounting": {
                "transfer_in_create_acctg": self.xfer_in_ca,
                "post_in_create_acctg": self.post_in_ca,
            },
            "ess_jobs": self.ess,
        }, indent=2))

        # ── re-query source asset ──
        if not self.dry:
            _log("INFO", "Re-querying source asset…")
            try:
                resp = self._erp(_req_get_asset_info(self.src_aid, self.src_book))
                recheck = parse_pl(resp.get("ParameterList"))
                _log("INFO", "Source asset now:")
                print(json.dumps(recheck, indent=2))
            except Exception as exc:
                _log("WARN", f"Re-query failed: {exc}")

        # ── validation SQL ──
        print("\n--- Validation SQL  (run against BI / OTBI / DB) ---")
        print(self._val_sql())

        _log("OK", "Reconciliation complete.")

    # ── validation SQL ────────────────────────────────────────────────

    def _val_sql(self) -> str:
        aid = self.src_aid
        sb  = self.src_book
        dan = self.add_resp.get("PX_ASSET_NUMBER", self.dst_an)
        db  = self.dst_book
        per = self.gl_per or "CURRENT_PERIOD"
        sl  = self.src_lid
        dl  = self.dst_lid
        return f"""\
-- ═══════════════════════════════════════════════════════════════
-- A) SOURCE RETIREMENT  (fa_retirements)
-- ═══════════════════════════════════════════════════════════════
SELECT r.retirement_id, r.asset_id, r.book_type_code,
       r.date_retired, r.cost_retired, r.nbv_retired,
       r.proceeds_of_sale, r.gain_loss_amount,
       r.status, r.transaction_header_id_in
FROM   fa_retirements r
WHERE  r.asset_id = {aid}
AND    r.book_type_code = '{sb}'
ORDER  BY r.retirement_id DESC
FETCH  FIRST 5 ROWS ONLY;

-- ═══════════════════════════════════════════════════════════════
-- B) DESTINATION ASSET  (fa_additions_b + fa_books)
-- ═══════════════════════════════════════════════════════════════
SELECT a.asset_id, a.asset_number, a.description,
       a.asset_category_id, a.asset_type,
       fb.book_type_code, fb.cost, fb.date_placed_in_service,
       fb.deprn_method_code, fb.life_in_months
FROM   fa_additions_b a
JOIN   fa_books fb ON fb.asset_id = a.asset_id
WHERE  a.asset_number    = '{dan}'
AND    fb.book_type_code = '{db}'
AND    fb.transaction_header_id_out IS NULL;

-- ═══════════════════════════════════════════════════════════════
-- C) XLA ENTRIES — retirement  (xla_ae_headers + xla_ae_lines)
--    Created by Create Accounting (XLAACCPB).
-- ═══════════════════════════════════════════════════════════════
SELECT xah.ae_header_id, xah.accounting_date,
       xah.gl_transfer_status_code,
       xal.ae_line_num,
       xal.accounting_class_code,      -- ASSET_COST, DEPRN_RESERVE,
                                       -- PROCEEDS, GAIN_LOSS …
       xal.entered_dr, xal.entered_cr,
       xal.currency_code,
       gcc.concatenated_segments       AS account
FROM   xla_ae_headers  xah
JOIN   xla_ae_lines    xal
       ON  xal.ae_header_id  = xah.ae_header_id
       AND xal.application_id = xah.application_id
LEFT JOIN gl_code_combinations_kfv gcc
       ON gcc.code_combination_id = xal.code_combination_id
WHERE  xah.entity_id IN (
         SELECT xe.entity_id
         FROM   xla_transaction_entities xe
         WHERE  xe.source_id_int_1 = {aid}
         AND    xe.application_id  = {XLA_FA_APP_ID}
       )
ORDER BY xah.ae_header_id DESC, xal.ae_line_num;

-- ═══════════════════════════════════════════════════════════════
-- D) XLA ENTRIES — addition
-- ═══════════════════════════════════════════════════════════════
SELECT xah.ae_header_id, xah.accounting_date,
       xah.gl_transfer_status_code,
       xal.ae_line_num,
       xal.accounting_class_code,
       xal.entered_dr, xal.entered_cr,
       xal.currency_code,
       gcc.concatenated_segments       AS account
FROM   xla_ae_headers  xah
JOIN   xla_ae_lines    xal
       ON  xal.ae_header_id  = xah.ae_header_id
       AND xal.application_id = xah.application_id
LEFT JOIN gl_code_combinations_kfv gcc
       ON gcc.code_combination_id = xal.code_combination_id
WHERE  xah.entity_id IN (
         SELECT xe.entity_id
         FROM   xla_transaction_entities xe
         WHERE  xe.source_id_int_1 IN (
                  SELECT a.asset_id FROM fa_additions_b a
                  WHERE  a.asset_number = '{dan}'
                )
         AND    xe.application_id = {XLA_FA_APP_ID}
       )
ORDER BY xah.ae_header_id DESC, xal.ae_line_num;

-- ═══════════════════════════════════════════════════════════════
-- E) GL JOURNALS from FA  (gl_je_headers + gl_je_lines)
--    Created by Transfer-to-GL (JournalImportLauncher).
-- ═══════════════════════════════════════════════════════════════
SELECT gjh.je_header_id,
       gjh.name           AS journal,
       gjh.je_source,                          -- Assets
       gjh.je_category,                        -- Retirement / Addition
       gjh.status,                             -- P = Posted, U = Unposted
       gjh.posted_date,
       gjh.currency_code,
       gjh.ledger_id,
       gjl.je_line_num,
       gjl.entered_dr,
       gjl.entered_cr,
       gjl.description    AS line_desc,
       gcc.concatenated_segments AS account
FROM   gl_je_headers  gjh
JOIN   gl_je_lines    gjl ON gjl.je_header_id = gjh.je_header_id
LEFT JOIN gl_code_combinations_kfv gcc
       ON gcc.code_combination_id = gjl.code_combination_id
WHERE  gjh.je_source   = 'Assets'
AND    gjh.period_name  = '{per}'
AND    gjh.ledger_id    IN ({sl}, {dl})
ORDER BY gjh.je_header_id DESC, gjl.je_line_num;

-- ═══════════════════════════════════════════════════════════════
-- F) INTERCOMPANY BALANCING LINES
--    Auto-generated by GL IC Balancing Rules during journal import.
--    Look for lines whose description / account contains
--    "Intercompany" or whose account matches the IC template
--    configured in the balancing rules.
-- ═══════════════════════════════════════════════════════════════
SELECT gjh.je_header_id,
       gjh.name           AS journal,
       gjh.ledger_id,
       gjl.je_line_num,
       gjl.entered_dr,
       gjl.entered_cr,
       gjl.description    AS line_desc,
       gcc.concatenated_segments AS account
FROM   gl_je_headers  gjh
JOIN   gl_je_lines    gjl ON gjl.je_header_id = gjh.je_header_id
LEFT JOIN gl_code_combinations_kfv gcc
       ON gcc.code_combination_id = gjl.code_combination_id
WHERE  gjh.je_source   = 'Assets'
AND    gjh.period_name  = '{per}'
AND    gjh.ledger_id    IN ({sl}, {dl})
AND    (   LOWER(gjl.description) LIKE '%intercompan%'
        OR LOWER(gcc.concatenated_segments) LIKE '%intercompan%'
       )
ORDER BY gjl.je_header_id, gjl.je_line_num;

-- ═══════════════════════════════════════════════════════════════
-- G) BALANCE CHECK  (each ledger should balance DR = CR)
-- ═══════════════════════════════════════════════════════════════
SELECT gjh.ledger_id,
       SUM(NVL(gjl.entered_dr, 0)) AS total_dr,
       SUM(NVL(gjl.entered_cr, 0)) AS total_cr,
       SUM(NVL(gjl.entered_dr, 0))
         - SUM(NVL(gjl.entered_cr, 0)) AS net,
       CASE WHEN SUM(NVL(gjl.entered_dr,0))
                 = SUM(NVL(gjl.entered_cr,0))
            THEN 'BALANCED'
            ELSE '** OUT OF BALANCE **'
       END AS status
FROM   gl_je_headers gjh
JOIN   gl_je_lines   gjl ON gjl.je_header_id = gjh.je_header_id
WHERE  gjh.je_source  = 'Assets'
AND    gjh.period_name = '{per}'
AND    gjh.ledger_id   IN ({sl}, {dl})
GROUP BY gjh.ledger_id;
"""

    # ── Orchestrator ──────────────────────────────────────────────────

    DISPATCH: Dict[Step, str] = {
        Step.GET_INFO:          "step_get_info",
        Step.RETIRE:            "step_retire",
        Step.ADD:               "step_add",
        Step.CREATE_ACCOUNTING: "step_create_accounting",
        Step.INTERCOMPANY:      "step_intercompany",
        Step.TRANSFER_GL:       "step_transfer_gl",
        Step.POST_GL:           "step_post_gl",
        Step.RECONCILE:         "step_reconcile",
    }

    def run(self, steps: Optional[List[Step]] = None) -> Dict[str, str]:
        steps = steps or ALL_STEPS
        self._r()
        results: Dict[str, str] = {}

        for step in steps:
            try:
                getattr(self, self.DISPATCH[step])()
                results[step.value] = "OK"
            except Exception as exc:
                _log("ERROR", f"Step {step} failed: {exc}")
                traceback.print_exc()
                results[step.value] = f"FAILED: {exc}"
                if not self.dry:
                    _log("ERROR", "Pipeline halted.")
                    break

        _banner("PIPELINE RESULTS")
        for sv, st in results.items():
            icon = "✓" if st == "OK" else "✗"
            print(f"  {icon}  {sv:<25s}  {st}")
        return results


# ═══════════════════════════════════════════════════════════════════════════
#  CLI
# ═══════════════════════════════════════════════════════════════════════════

def main() -> int:
    ap = argparse.ArgumentParser(
        description=(
            "Oracle FA end-to-end cross-book transfer pipeline.  "
            "retire → add → create accounting (+ IC auto-balance) "
            "→ transfer GL → post GL → reconcile."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    ap.add_argument("--config", required=True, help="JSON config file.")
    ap.add_argument("--dry-run", action="store_true",
                    help="Print payloads only; no mutations.")
    ap.add_argument("--execute", action="store_true",
                    help="Execute against Fusion.")
    ap.add_argument("--steps", default=None,
                    help=f"Comma-separated: {','.join(s.value for s in Step)}")
    ap.add_argument("--resume-from", default=None,
                    choices=[s.value for s in Step],
                    help="Resume from this step (skip earlier ones).")
    ap.add_argument("--timeout", type=int, default=120)
    ap.add_argument("--poll-interval", type=int, default=15)
    ap.add_argument("--poll-max", type=int, default=40)
    ap.add_argument("--no-verify-tls", action="store_true")
    ap.add_argument("--base-url", default=os.getenv("FUSION_BASE_URL"))
    ap.add_argument("--api-version",
                    default=os.getenv("FUSION_API_VERSION", "11.13.18.05"))
    ap.add_argument("--bearer-token", default=None)
    ap.add_argument("--bearer-token-file", default=None)

    args = ap.parse_args()

    if not args.dry_run and not args.execute:
        ap.error("Specify --dry-run or --execute")
    if not args.base_url:
        ap.error("Missing base URL.  Set FUSION_BASE_URL or pass --base-url.")

    with open(args.config, encoding="utf-8") as fh:
        cfg = json.load(fh)

    vfy = bool(cfg.get("options", {}).get("verify_tls", True)) and not args.no_verify_tls
    tok = load_bearer_token(args.bearer_token, args.bearer_token_file)

    steps: List[Step] = ALL_STEPS
    if args.steps:
        steps = [Step(s.strip()) for s in args.steps.split(",")]
    elif args.resume_from:
        idx = ALL_STEPS.index(Step(args.resume_from))
        steps = ALL_STEPS[idx:]

    _banner("Oracle FA End-to-End Pipeline")
    _log("INFO", f"Config    : {args.config}")
    _log("INFO", f"Mode      : {'DRY RUN' if args.dry_run else 'EXECUTE'}")
    _log("INFO", f"Steps     : {', '.join(s.value for s in steps)}")
    _log("INFO", f"Base URL  : {args.base_url}")
    _log("INFO", f"API ver   : {args.api_version}")

    pipe = FAPipeline(
        cfg=cfg,
        base_url=args.base_url,
        api_ver=args.api_version,
        token=tok,
        verify=vfy,
        timeout=args.timeout,
        poll_interval=cfg.get("options", {}).get("poll_interval_sec", args.poll_interval),
        poll_max=cfg.get("options", {}).get("poll_max_attempts", args.poll_max),
        dry_run=args.dry_run,
    )

    results = pipe.run(steps)
    if any(r != "OK" for r in results.values()):
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
