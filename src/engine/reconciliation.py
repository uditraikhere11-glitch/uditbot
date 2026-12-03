"""
Startup & Runtime Reconciliation Gate Engine — V13 Safety-Corrected Edition (CV13-01..05).
Implements STEP 15 (15-A through 15-F) + Safety Corrections A, B, C & CV13-05:
- Holds ACCEPTING_NEW_ENTRIES=False until broker state is fully verified.
- Safety Correction C.A: Requires `get_trade_book()`, `get_positions()`, and (when needed)
  `get_order_book()`, `get_forever_orders()`, and `get_super_orders()` to return valid structured
  list responses (`OK_EMPTY` / `OK_RECORDS`), blocking startup on `FAILED`, `MALFORMED`, or `UNAVAILABLE` reads.
- CV13-05: Strictly validates every position record before evaluating coverage:
  * `netQty` must be present and non-null, accepting documented valid integer representations (`int` or integer `str`)
    while rejecting booleans, non-finite values, fractional values, negative values, and malformed numeric strings.
  * Requires explicit `securityId`, `exchangeSegment`, and `productType` identity on every position record
    (never inferring missing exposure quantities as zero or guessing missing segment/product identity).
- Safety Correction C.B: Computes open-position coverage strictly from current, authoritatively validated,
  deduplicated broker protection groups (`verify_forever_oco_group` / `verify_super_order_record`).
  * Never credits historical or local `protected_qty` without active broker evidence.
  * Never double-counts local coverage + broker coverage for the same protection.
  * Counts a paired two-leg Forever OCO or Super Order once by its paired quantity (e.g. 5 shares = 5, not 10).
  * Rejects coverage from mismatched account, securityId, exchangeSegment, or productType.
- Safety Correction C.C: Preserves controlled recovery (blocks fresh entries, reports exact instrument,
  exposure, confirmed coverage, and unresolved evidence, and never auto-flattens unknown positions).
"""

from enum import Enum
import json
import logging
import os
import math
import re
import sqlite3
import time
from typing import Any, Dict, List, Optional, Set, Tuple

from datetime import datetime
import threading
import zoneinfo
from src.engine.watcher_risk_classification import legacy_risks
from src.engine.owner_lot_evidence import GATE_BOOKS, prepare_owner_lots, prepare_protected_prior_day_buy_history
from src.engine.unified_exit_reconciliation import (
    ReconciliationEvidenceError, reconcile_verified_exits, _exchange_time, verified_flat_delivery_day,
)
from src.models import BrokerReadFailure, ProtectionRoute, infer_record_protection_route
from src.broker.dhan_client import (
    DhanClient,
    MAX_HISTORICAL_TRADE_WINDOW_DAYS,
    verify_forever_oco_group,
    verify_super_order_record,
)

IST = zoneinfo.ZoneInfo("Asia/Kolkata")

logger = logging.getLogger(__name__)

VALID_POSITION_SEGMENTS = frozenset({"NSE_EQ", "BSE_EQ", "NSE_FNO", "BSE_FNO"})
VALID_POSITION_PRODUCTS = frozenset({"CNC", "MTF", "MARGIN", "INTRADAY"})
_INT_STR_RE = re.compile(r"^[+-]?\d+$")


class ReconciliationState(str, Enum):
    INITIALIZING = "INITIALIZING"
    RECONCILING = "RECONCILING"
    HEALTHY = "HEALTHY"
    BLOCKED = "BLOCKED"


def validate_position_record(pos: Any, expected_account_id: str = "") -> Tuple[bool, int, str]:
    """
    CV13-05: Validates a single broker position record before evaluating coverage.
    - Rejects non-dict records.
    - Requires `securityId`, `exchangeSegment`, and `productType` identity.
    - Requires `netQty` to be present and non-null; accepts valid integer representations (`int` or integer `str`)
      and rejects booleans, non-finite values, fractional values, negative quantities, and malformed numeric strings.
    """
    if not isinstance(pos, dict):
        return False, 0, "Malformed non-dict entry in broker positions response"

    raw_sec = pos.get("securityId")
    if raw_sec is None or isinstance(raw_sec, bool):
        return False, 0, "Malformed broker position record: missing or invalid 'securityId'"
    sec_id = str(raw_sec).strip()
    if not sec_id or sec_id.lower() in ("none", "null"):
        return False, 0, "Malformed broker position record: empty 'securityId'"

    raw_seg = pos.get("exchangeSegment")
    if raw_seg is None or isinstance(raw_seg, bool):
        return False, 0, f"Malformed broker position record for securityId={sec_id}: missing 'exchangeSegment'"
    seg = str(raw_seg).strip().upper()
    if seg not in VALID_POSITION_SEGMENTS:
        return (
            False,
            0,
            f"Malformed broker position record for securityId={sec_id}: invalid or missing 'exchangeSegment' ({raw_seg!r})",
        )

    raw_prod = pos.get("productType")
    if raw_prod is None or isinstance(raw_prod, bool):
        return False, 0, f"Malformed broker position record for securityId={sec_id}: missing 'productType'"
    prod = str(raw_prod).strip().upper()
    if prod not in VALID_POSITION_PRODUCTS:
        return (
            False,
            0,
            f"Malformed broker position record for securityId={sec_id}: invalid or missing 'productType' ({raw_prod!r})",
        )

    if "dhanClientId" in pos and pos.get("dhanClientId") is not None:
        if isinstance(pos.get("dhanClientId"), bool):
            return False, 0, f"Malformed broker position record for securityId={sec_id}: boolean 'dhanClientId'"
        pos_acct = str(pos.get("dhanClientId") or "").strip()
        if pos_acct and expected_account_id and pos_acct != expected_account_id:
            return (
                False,
                0,
                f"Open position account mismatch for securityId={sec_id} ({pos_acct} != {expected_account_id})",
            )

    if "netQty" not in pos or pos["netQty"] is None:
        return (
            False,
            0,
            f"Malformed broker position record for securityId={sec_id}: missing or null 'netQty'",
        )

    raw_qty = pos["netQty"]
    if isinstance(raw_qty, bool):
        return (
            False,
            0,
            f"Malformed broker position record for securityId={sec_id}: boolean 'netQty' ({raw_qty!r}) is invalid",
        )
    if isinstance(raw_qty, float):
        if not math.isfinite(raw_qty):
            return (
                False,
                0,
                f"Malformed broker position record for securityId={sec_id}: non-finite 'netQty' ({raw_qty!r})",
            )
        return (
            False,
            0,
            f"Malformed broker position record for securityId={sec_id}: fractional/float 'netQty' ({raw_qty!r})",
        )
    if isinstance(raw_qty, int):
        net_qty = raw_qty
    elif isinstance(raw_qty, str):
        s_qty = raw_qty.strip()
        if not s_qty or not _INT_STR_RE.match(s_qty):
            return (
                False,
                0,
                f"Malformed broker position record for securityId={sec_id}: invalid numeric string 'netQty' ({raw_qty!r})",
            )
        net_qty = int(s_qty)
    else:
        return (
            False,
            0,
            f"Malformed broker position record for securityId={sec_id}: unsupported 'netQty' type {type(raw_qty).__name__}",
        )

    if net_qty < 0:
        return (
            False,
            net_qty,
            f"Unsupported negative 'netQty' ({net_qty}) for securityId={sec_id}",
        )

    return True, net_qty, "OK"


class StartupReconciliationGate:
    def __init__(self, broker: Any, journal_db: Any, watcher: Any, stop_manager: Any):
        self.broker = broker
        self.db = journal_db
        self.watcher = watcher
        self.stop_manager = stop_manager
        self.state = ReconciliationState.INITIALIZING
        self._accepting_entries: bool = False
        self._require_live_watcher_liveness = False
        self.last_reconciled_at: float = 0.0
        self.last_error: str = ""
        self.unresolved_count: int = 0
        self._reconcile_lock = threading.Lock()
        self._entry_state_lock = threading.Lock()
        self._halt_generation = 0
        self.last_notified_gate_state: str = ""
        self.last_historical_reconciled_ids: List[str] = []
        # Do not run 31-day, multi-page broker history reads on the two-second
        # ProtectionWatcher thread. Only one bounded background recheck may run.
        self._historical_background_lock = threading.Lock()
        self._historical_background_retry_after = 0.0
        self._in_startup_reconciliation_pass: bool = False
        self._active_pass_holdings: Optional[List[Dict[str, Any]]] = None
        self._active_pass_forever_orders: Optional[List[Dict[str, Any]]] = None
        # Phase 2D (C08): Unified account verdict + strict 10-second live TTL ceiling + generation/epoch fencing
        self._unified_verdict: Any = None
        self._unified_snapshot: Any = None
        self._unified_verdict_at: float = 0.0
        self._unified_verdict_ttl_sec: float = 10.0
        self._unified_verdict_epoch: Optional[int] = None
        self._unified_verdict_generation: Optional[int] = None
        _b_cfg = getattr(broker, "cfg", None)
        _b_mode = str(getattr(getattr(_b_cfg, "trading_mode", None), "value", getattr(_b_cfg, "trading_mode", "")) or "").upper()
        self._require_unified_verdict: bool = (_b_mode == "LIVE")
        # Keep protected reconciliation audit rows immutable.

    @property
    def is_accepting_entries(self) -> bool:
        """Trading gate: returns True ONLY if broker state has been verified healthy and STOP is inactive."""
        if not self._accepting_entries or self.stop_manager.is_stopped():
            return False
        # Service-process LIVE admission is not the same as a green UI card.
        # The gate can hold a prior HEALTHY result while the watcher task dies
        # or its last broker supervision becomes stale. Reject *new orders*
        # without cancelling/restoring existing protective exits.
        if self._require_live_watcher_liveness:
            watcher = self.watcher
            now = time.time()
            mono = time.monotonic()
            heartbeat = getattr(watcher, "_heartbeat_monotonic", None)
            proof_at = getattr(watcher, "_supervision_success_at", None)
            if (getattr(watcher, "_is_running", None) is not True
                    or getattr(watcher, "_supervision_read_complete", None) is not True
                    or type(heartbeat) not in (int, float)
                    or not 0 <= mono - heartbeat <= 30.0
                    or type(proof_at) not in (int, float)
                    or not 0 <= now - proof_at <= 300.0):
                return False
        cfg = getattr(self.broker, "cfg", None)
        data_dir = str(getattr(cfg, "data_dir", "") or "")
        if not data_dir:
            db_path = getattr(self.db, "db_path", None)
            data_dir = os.path.dirname(db_path) if isinstance(db_path, str) and db_path else "data"
        from src.engine.owner_service_admission import owner_entries_permitted
        if not owner_entries_permitted(data_dir):
            return False
        _uv = getattr(self, "_unified_verdict", None)
        if getattr(self, "_require_unified_verdict", False) and _uv is None:
            return False
        if _uv is not None:
            _ttl = min(float(getattr(self, "_unified_verdict_ttl_sec", 10.0) or 10.0), 10.0)
            age = time.monotonic() - float(getattr(self, "_unified_verdict_at", 0.0) or 0.0)
            if age < 0.0 or age > _ttl:
                return False
            if not getattr(_uv, "entry_eligible", False):
                return False
        return True

    def enable_mandatory_unified_verdict(self) -> None:
        """C08: Require a fresh (<=10s) unified BrokerLedgerReconciler verdict for LIVE entry admission."""
        with self._entry_state_lock:
            self._require_unified_verdict = True

    def revalidate_for_transport_submission(
        self,
        *,
        pending_correlation_id: Optional[str] = None,
        post_registration: bool = False,
        expected_order_payload: Optional[Dict[str, Any]] = None,
    ) -> Tuple[bool, str]:
        """C08 + Req #4: Revalidate entry gate, 10-second unified evidence ceiling, AND final
        coordinator generation + journal digest immediately before LIVE transport submission.
        """
        # C51: Capture halt_generation before external/SQLite reads; final atomic linearization
        # occurs under self._entry_state_lock right before returning ADMITTED.
        with self._entry_state_lock:
            _start_halt_gen = int(getattr(self, "_halt_generation", 0))
        if not self.is_accepting_entries:
            _uv = getattr(self, "_unified_verdict", None)
            if getattr(self, "_require_unified_verdict", False) and _uv is None:
                return False, "UNIFIED_VERDICT_MISSING: Unified broker ledger verdict required before LIVE submission"
            if _uv is not None:
                _ttl = min(float(getattr(self, "_unified_verdict_ttl_sec", 10.0) or 10.0), 10.0)
                age = time.monotonic() - float(getattr(self, "_unified_verdict_at", 0.0) or 0.0)
                if age < 0.0 or age > _ttl:
                    return False, f"UNIFIED_VERDICT_STALE: Unified verdict expired ({age:.2f}s > {_ttl:.1f}s ceiling)"
            return False, self.last_error or "Startup reconciliation gate is CLOSED"

        _uv = getattr(self, "_unified_verdict", None)
        _pcid = str(pending_correlation_id or "").strip()
        if _uv is not None:
            _db_path = str(getattr(self.db, "db_path", "") or "")
            _cfg = getattr(self.broker, "cfg", None)
            _acct = str(getattr(_cfg, "dhan_client_id", "") or "").strip()
            _uv_gen = getattr(self, "_unified_verdict_generation", None)
            if _db_path and os.path.isfile(_db_path) and _acct:
                from src.engine.journal_view import read_journal_view
                _jv_now = read_journal_view(
                    _db_path,
                    account_id=_acct,
                    journal_epoch=(getattr(_uv_gen, "journal_epoch", 1) if _uv_gen else 1),
                    read_utc_ns=int(time.time() * 1_000_000_000),
                )
                if not _jv_now.read_complete:
                    return False, "UNIFIED_JOURNAL_DIGEST_DRIFT: Journal read incomplete at final transport interlock"
                if _jv_now.digest_sha256 != getattr(_uv, "journal_digest", None):
                    _allowed_pending = False
                    _base_jv = getattr(self, "_unified_verdict_journal_view", None)
                    _pcid = str(pending_correlation_id or "").strip()
                    if _pcid and _base_jv is not None and getattr(_base_jv, "digest_sha256", None) == getattr(_uv, "journal_digest", None):
                        # C35: Allow ONLY the single newly written PENDING_SUBMIT/SUBMITTING order_intent
                        # for this exact correlation_id; ANY other table/row change still blocks!
                        _non_rr_equal = all(
                            getattr(_jv_now, _t, None) == getattr(_base_jv, _t, None)
                            for _t in (
                                "orders", "fills", "exit_allocations", "positions_lifecycle",
                                "protection_orders", "protection_attempts", "watcher_orders",
                                "manual_risk_acknowledgements", "historical_fill_attestations",
                                "relevant_system_events",
                            )
                        )
                        _base_rr = [dict(r) for r in getattr(_base_jv, "retry_reservations", ())]
                        _now_rr = [dict(r) for r in getattr(_jv_now, "retry_reservations", ())]
                        _rr_ok = (_now_rr == _base_rr)
                        if not _rr_ok and _pcid:
                            _rr_without = [r for r in _now_rr if str(r.get("child_correlation_id") or "").strip() != _pcid]
                            _rr_match_c = [r for r in _now_rr if str(r.get("child_correlation_id") or "").strip() == _pcid]
                            if _rr_without == _base_rr and len(_rr_match_c) == 1:
                                _rr_ok = True
                        _other_tables_equal = _non_rr_equal and _rr_ok
                        if _other_tables_equal:
                            _base_oi = [dict(r) for r in getattr(_base_jv, "order_intents", ())]
                            _now_oi = [dict(r) for r in getattr(_jv_now, "order_intents", ())]
                            _now_without = [r for r in _now_oi if str(r.get("correlation_id") or "").strip() != _pcid]
                            _now_match = [r for r in _now_oi if str(r.get("correlation_id") or "").strip() == _pcid]
                            if (
                                _now_without == _base_oi
                                and len(_now_match) == 1
                                and str(_now_match[0].get("state") or "").strip().upper()
                                in ("PENDING_SUBMIT", "SUBMITTING", "CREATED", "RESERVED", "PENDING")
                            ):
                                _allowed_pending = True
                    if not _allowed_pending:
                        return False, "UNIFIED_JOURNAL_DIGEST_DRIFT: Journal mutated after unified verdict; re-verification required"
                # C45: Bind exact outgoing canonical order payload to the authorized durable order_intent
                if isinstance(expected_order_payload, dict) and _pcid:
                    _intent_rows = [
                        dict(r) for r in getattr(_jv_now, "order_intents", ())
                        if str(r.get("correlation_id") or "").strip() == _pcid
                    ]
                    if len(_intent_rows) != 1:
                        return False, f"UNIFIED_INTENT_PAYLOAD_MISMATCH: Expected 1 durable order_intent for {_pcid}, found {len(_intent_rows)}"
                    _ir = _intent_rows[0]
                    _exp_acct = str(expected_order_payload.get("account_id") or "").strip()
                    _ir_acct = str(_ir.get("account_id") or "").strip()
                    if _exp_acct and _ir_acct and _ir_acct != _exp_acct:
                        return False, f"UNIFIED_INTENT_PAYLOAD_MISMATCH: account_id mismatch ({_ir_acct} != {_exp_acct})"
                    if str(_ir.get("security_id") or "").strip() != str(expected_order_payload.get("security_id") or "").strip():
                        return False, f"UNIFIED_INTENT_PAYLOAD_MISMATCH: security_id mismatch ({_ir.get('security_id')} != {expected_order_payload.get('security_id')})"
                    if str(_ir.get("exchange_segment") or "").strip().upper() != str(expected_order_payload.get("exchange_segment") or "").strip().upper():
                        return False, f"UNIFIED_INTENT_PAYLOAD_MISMATCH: exchange_segment mismatch"
                    if str(_ir.get("product_type") or "").strip().upper() != str(expected_order_payload.get("product_type") or "").strip().upper():
                        return False, f"UNIFIED_INTENT_PAYLOAD_MISMATCH: product_type mismatch"
                    if expected_order_payload.get("order_type"):
                        if str(_ir.get("order_type") or "").strip().upper() != str(expected_order_payload.get("order_type") or "").strip().upper():
                            return False, f"UNIFIED_INTENT_PAYLOAD_MISMATCH: order_type mismatch"
                    # C52: Strict numeric validation (reject bool, float-truncation, NaN, inf, non-positive)
                    _raw_ir_q = _ir.get("quantity")
                    _raw_exp_q = expected_order_payload.get("quantity")
                    if (
                        type(_raw_ir_q) is not int or type(_raw_exp_q) is not int
                        or _raw_ir_q <= 0 or _raw_exp_q <= 0 or _raw_ir_q != _raw_exp_q
                    ):
                        return False, f"UNIFIED_INTENT_PAYLOAD_MISMATCH: strict quantity mismatch ({_raw_ir_q!r} != {_raw_exp_q!r})"
                    _raw_ir_p = _ir.get("price")
                    _raw_exp_p = expected_order_payload.get("price")
                    if (
                        isinstance(_raw_ir_p, bool) or isinstance(_raw_exp_p, bool)
                        or not isinstance(_raw_ir_p, (int, float)) or not isinstance(_raw_exp_p, (int, float))
                        or not math.isfinite(float(_raw_ir_p)) or not math.isfinite(float(_raw_exp_p))
                        or float(_raw_ir_p) <= 0.0 or float(_raw_exp_p) <= 0.0
                        or abs(float(_raw_ir_p) - float(_raw_exp_p)) > 1e-6
                    ):
                        return False, f"UNIFIED_INTENT_PAYLOAD_MISMATCH: strict price mismatch ({_raw_ir_p!r} != {_raw_exp_p!r})"
                    if "is_super_order" in expected_order_payload and _ir.get("is_super_order") is not None:
                        if bool(int(_ir.get("is_super_order") or 0)) != bool(expected_order_payload.get("is_super_order")):
                            return False, "UNIFIED_INTENT_PAYLOAD_MISMATCH: is_super_order mismatch"
                    if "is_amo" in expected_order_payload and _ir.get("is_amo") is not None:
                        if bool(int(_ir.get("is_amo") or 0)) != bool(expected_order_payload.get("is_amo")):
                            return False, "UNIFIED_INTENT_PAYLOAD_MISMATCH: is_amo mismatch"
                    # C52: Super Order authorized protection bounds (stop_loss_price, target_price, trailing_jump)
                    if expected_order_payload.get("is_super_order"):
                        _sl_p = expected_order_payload.get("stop_loss_price")
                        _tg_p = expected_order_payload.get("target_price")
                        _tj_p = expected_order_payload.get("trailing_jump", 0.0)
                        _ep = float(_raw_exp_p)
                        if (
                            isinstance(_sl_p, bool) or isinstance(_tg_p, bool) or isinstance(_tj_p, bool)
                            or not isinstance(_sl_p, (int, float)) or not isinstance(_tg_p, (int, float)) or not isinstance(_tj_p, (int, float))
                            or not (math.isfinite(float(_sl_p)) and math.isfinite(float(_tg_p)) and math.isfinite(float(_tj_p)))
                            or float(_sl_p) <= 0.0 or float(_sl_p) >= _ep or float(_tg_p) <= _ep or float(_tj_p) < 0.0
                        ):
                            return False, "UNIFIED_SUPER_PROTECTION_OUT_OF_BOUNDS: invalid SL/target/trailing values"
                        _max_sl_pct = float(expected_order_payload.get("max_sl_pct") or 50.0)
                        _max_tg_pct = float(expected_order_payload.get("max_target_pct") or 100.0)
                        _sl_pct = ((_ep - float(_sl_p)) / _ep) * 100.0
                        _tg_pct = ((float(_tg_p) - _ep) / _ep) * 100.0
                        if _sl_pct > _max_sl_pct + 0.5 or _tg_pct > _max_tg_pct + 0.5:
                            return False, f"UNIFIED_SUPER_PROTECTION_OUT_OF_BOUNDS: sl_pct={_sl_pct:.2f}% (max {_max_sl_pct:.2f}%), target_pct={_tg_pct:.2f}% (max {_max_tg_pct:.2f}%)"
                        if float(_tj_p) > 0.0 and float(_tj_p) > (float(_tg_p) - _ep):
                            return False, f"UNIFIED_SUPER_PROTECTION_OUT_OF_BOUNDS: trailing_jump={_tj_p} exceeds target distance"
                    # C57: Exact retry reservation child-correlation binding
                    _exp_retry_parent = str(expected_order_payload.get("retry_parent_id") or "").strip()
                    _exp_retry_root = str(expected_order_payload.get("retry_root_id") or "").strip()
                    _is_retry_req = bool(expected_order_payload.get("is_retry")) or bool(_exp_retry_parent) or _pcid.startswith("RTRY-")
                    if _is_retry_req:
                        _rr_rows = [
                            dict(r) for r in getattr(_jv_now, "retry_reservations", ())
                            if str(r.get("child_correlation_id") or "").strip() == _pcid
                        ]
                        if len(_rr_rows) != 1:
                            return False, f"UNIFIED_RETRY_RESERVATION_CHILD_MISMATCH: expected 1 retry_reservation bound to child_correlation_id={_pcid}, found {len(_rr_rows)}"
                        if _exp_retry_parent and str(_rr_rows[0].get("parent_order_id") or "").strip() != _exp_retry_parent:
                            return False, f"UNIFIED_RETRY_RESERVATION_CHILD_MISMATCH: parent_order_id mismatch"
                        if _exp_retry_root and str(_rr_rows[0].get("root_order_id") or "").strip() != _exp_retry_root:
                            return False, f"UNIFIED_RETRY_RESERVATION_CHILD_MISMATCH: root_order_id mismatch"
            _data_dir = str(getattr(_cfg, "data_dir", "") or "") or (os.path.dirname(_db_path) if _db_path else "")
            if _data_dir and _acct and _uv_gen is not None:
                from contextlib import closing as _closing
                from pathlib import Path as _Path
                from src.broker.broker_snapshot import account_key
                _ak = account_key(_acct)
                _sc = _Path(_data_dir) / "broker_evidence" / _ak / "snapshots.sqlite3"
                if not _sc.is_file():
                    return False, "UNIFIED_SIDECAR_MISSING: Authority snapshot sidecar missing at final transport interlock"
                with _closing(sqlite3.connect(f"file:{_sc.resolve()}?mode=ro", uri=True, timeout=2.0)) as _c:
                    _r = _c.execute(
                        "SELECT boot_id, token_epoch, mutation_epoch, owner_epoch, journal_epoch, session_epoch FROM account_state WHERE account_key = ? LIMIT 1",
                        (_ak,),
                    ).fetchone()
                    _srow = _c.execute(
                        "SELECT state, expires_mono_ns FROM snapshots WHERE snapshot_id = ? AND account_key = ? LIMIT 1",
                        (str(getattr(_uv, "snapshot_id", "")), _ak),
                    ).fetchone()
                if _r is None:
                    return False, "UNIFIED_ACCOUNT_STATE_MISSING: Coordinator account_state missing at final transport interlock"
                if post_registration and self.stop_manager is not None:
                    try:
                        if self.stop_manager.is_stopped() is True:
                            return False, "EMERGENCY_STOP_ACTIVE: Durable emergency stop active at final transport interlock"
                    except Exception:
                        return False, "EMERGENCY_STOP_UNVERIFIED: Could not verify emergency stop state at final transport interlock"
                _pending_intent_only = locals().get("_allowed_pending", False)
                if _srow is None or time.monotonic_ns() >= int(_srow[1] or 0):
                    return False, "UNIFIED_SNAPSHOT_MISSING_OR_EXPIRED: Persisted authority snapshot missing or expired"
                _st_srow = str(_srow[0])
                _cur = (str(_r[0]), int(_r[1]), int(_r[2]), int(_r[3]), int(_r[4]), int(_r[5]))
                _exp = (
                    str(_uv_gen.boot_id),
                    int(_uv_gen.token_epoch),
                    int(_uv_gen.mutation_epoch),
                    int(_uv_gen.owner_epoch),
                    int(_uv_gen.journal_epoch),
                    int(_uv_gen.session_epoch),
                )
                # C41: Post-registration interlock immediately before HTTP transport:
                # allow exact +1 mutation_epoch ONLY if our own pending_correlation_id is registered in-flight.
                _own_post_reg_mut = False
                if post_registration and _pcid and _cur[2] == _exp[2] + 1:
                    _in_flight = set()
                    if self.stop_manager is not None and hasattr(self.stop_manager, "get_in_flight"):
                        try:
                            _in_flight = {str(x) for x in (self.stop_manager.get_in_flight() or ())}
                        except Exception:
                            _in_flight = set()
                    if _pcid in _in_flight:
                        _own_post_reg_mut = True
                if _st_srow != "COMPLETE" and not ((_pending_intent_only or _own_post_reg_mut) and _st_srow == "INVALID"):
                    return False, "UNIFIED_SNAPSHOT_MISSING_OR_EXPIRED: Persisted authority snapshot missing or expired"
                if _cur != _exp:
                    _mut_ok = (_cur[2] == _exp[2]) or _own_post_reg_mut
                    _j_ok = (_cur[4] == _exp[4]) or (_pending_intent_only and _cur[4] >= _exp[4])
                    _static_ok = (_cur[0], _cur[1], _cur[3], _cur[5]) == (_exp[0], _exp[1], _exp[3], _exp[5])
                    if not (_static_ok and _mut_ok and _j_ok):
                        return False, "UNIFIED_GENERATION_DRIFT: Coordinator generation changed since unified verdict"
        # C51: SINGLE ATOMIC TRANSPORT-ADMISSION LINEARIZATION POINT
        # Serialized under self._entry_state_lock against halt_new_entries() and state transitions;
        # lock is released immediately before HTTP transport (never held across network I/O).
        with self._entry_state_lock:
            if int(getattr(self, "_halt_generation", 0)) != _start_halt_gen:
                return False, "UNIFIED_GATE_HALTED_DURING_ADMISSION: Gate halted concurrently during transport admission"
            if not self._accepting_entries or self.state != ReconciliationState.HEALTHY:
                return False, self.last_error or "Startup reconciliation gate is CLOSED at atomic transport admission"
            _uv_now = getattr(self, "_unified_verdict", None)
            if getattr(self, "_require_unified_verdict", False) and _uv_now is None:
                return False, "UNIFIED_VERDICT_MISSING: Unified verdict absent at atomic transport admission"
            if _uv_now is not None:
                _ttl_now = min(float(getattr(self, "_unified_verdict_ttl_sec", 10.0) or 10.0), 10.0)
                _age_now = time.monotonic() - float(getattr(self, "_unified_verdict_at", 0.0) or 0.0)
                if _age_now < 0.0 or _age_now > _ttl_now or not getattr(_uv_now, "entry_eligible", False):
                    return False, "UNIFIED_VERDICT_STALE: Unified verdict invalid or expired at atomic transport admission"
            if self.stop_manager is not None:
                try:
                    if self.stop_manager.is_stopped() is True:
                        return False, "EMERGENCY_STOP_ACTIVE: Durable emergency stop active at atomic transport admission"
                except Exception:
                    return False, "EMERGENCY_STOP_UNVERIFIED: Could not verify emergency stop at atomic transport admission"
        return True, "ADMITTED"

    def publish_unified_verdict(
        self,
        verdict: Any,
        *,
        expected_halt_generation: int,
        snapshot_generation: Optional[int] = None,
        journal_epoch: Optional[int] = None,
        ttl_sec: float = 10.0,
    ) -> Tuple[bool, str]:
        """Phase 2D: Atomically publish a unified BrokerLedgerReconciler verdict fenced by halt_generation."""
        if ttl_sec <= 0.0 or ttl_sec > 10.0:
            ttl_sec = 10.0
        with self._entry_state_lock:
            if self._halt_generation != expected_halt_generation:
                return (
                    False,
                    f"Stale unified verdict rejected (halt_generation changed: {expected_halt_generation} != {self._halt_generation})",
                )
            self._unified_verdict = verdict
            self._unified_verdict_at = time.monotonic()
            self._unified_verdict_ttl_sec = float(ttl_sec)
            self._unified_verdict_generation = snapshot_generation
            self._unified_verdict_epoch = journal_epoch
            if getattr(verdict, "entry_eligible", False):
                self._accepting_entries = True
                self.state = ReconciliationState.HEALTHY
                self.last_reconciled_at = time.time()
                self.last_error = ""
                return True, "Unified reconciliation healthy"
            self._accepting_entries = False
            self.state = ReconciliationState.BLOCKED
            reasons = getattr(verdict, "reason_codes", ()) or ()
            self.last_error = "; ".join(str(r) for r in reasons) if reasons else "Unified reconciliation blocked"
            return False, self.last_error

    def run_unified_startup_verification(
        self,
        *,
        data_dir: str = "",
        broker_snapshot: Optional[Any] = None,
        calendar: Optional[Any] = None,
        now: Optional[Any] = None,
        ttl_sec: float = 10.0,
    ) -> Tuple[bool, str]:
        """Phase 2D: Execute unified BrokerLedgerReconciler verification and publish atomically."""
        with self._entry_state_lock:
            starting_halt_generation = self._halt_generation
        cfg = getattr(self.broker, "cfg", None)
        resolved_data_dir = data_dir or str(getattr(cfg, "data_dir", "") or "")
        db_path = str(getattr(self.db, "db_path", "") or "")
        if not resolved_data_dir and db_path:
            resolved_data_dir = os.path.dirname(db_path)
        if not db_path and resolved_data_dir:
            db_path = os.path.join(resolved_data_dir, "trade_journal.db")
        account_id = str(getattr(cfg, "dhan_client_id", "") or "").strip()
        from src.engine.unified_account_runtime import UnifiedAccountRuntime
        from src.engine.broker_ledger_reconciler import Purpose
        from src.engine.unified_account_runtime import build_policy_context
        runtime = UnifiedAccountRuntime(
            data_dir=resolved_data_dir or "data",
            db_path=db_path,
            account_id=account_id,
        )
        from src.engine.unified_account_runtime import build_verified_policy_context
        from src.engine.journal_view import read_journal_view
        jv_for_pol = read_journal_view(
            db_path,
            account_id=account_id,
            journal_epoch=(broker_snapshot.generation.journal_epoch if broker_snapshot is not None else 1),
            read_utc_ns=int(time.time() * 1_000_000_000),
        )
        policy = build_verified_policy_context(
            mode="LIVE",
            purpose=Purpose.STARTUP,
            snapshot=broker_snapshot,
            journal_view=jv_for_pol,
            stop_manager=self.stop_manager,
            watcher=self.watcher,
            data_dir=resolved_data_dir or "data",
            risk_funds_verified=True,
        )
        if broker_snapshot is not None:
            res = runtime.evaluate_snapshot(broker_snapshot, policy)
        else:
            res = runtime.acquire_and_evaluate(
                self.broker,
                policy,
                policy_builder=lambda snap, jv: build_verified_policy_context(
                    mode="LIVE",
                    purpose=Purpose.STARTUP,
                    snapshot=snap,
                    journal_view=jv,
                    stop_manager=self.stop_manager,
                    watcher=self.watcher,
                    data_dir=resolved_data_dir or "data",
                    risk_funds_verified=True,
                ),
            )
        if res.verdict is None:
            with self._entry_state_lock:
                self._accepting_entries = False
                self.state = ReconciliationState.BLOCKED
                self.last_error = res.detail or res.reason_code or "Unified startup verification failed"
            return False, self.last_error
        self._unified_snapshot = res.snapshot
        self._require_unified_verdict = True
        if db_path and os.path.isfile(db_path) and account_id:
            _sg = getattr(res.snapshot, "generation", None)
            self._unified_verdict_journal_view = read_journal_view(
                db_path,
                account_id=account_id,
                journal_epoch=(getattr(_sg, "journal_epoch", 1) if _sg else 1),
                read_utc_ns=int(time.time() * 1_000_000_000),
            )
        snap_gen = getattr(res.snapshot, "generation", None)
        return self.publish_unified_verdict(
            res.verdict,
            expected_halt_generation=starting_halt_generation,
            snapshot_generation=snap_gen,
            journal_epoch=(getattr(snap_gen, "journal_epoch", None) if snap_gen else None),
            ttl_sec=ttl_sec,
        )

    def halt_new_entries(self, reason: str) -> None:
        """Fail closed first, then durably aggregate identical audit events.

        Aggregation never controls the gate, cannot override STOP, and is
        independent of watcher or trade reconciliation decisions.
        """
        with self._entry_state_lock:
            transitioned = (
                self._accepting_entries or self.state != ReconciliationState.BLOCKED
            )
            self._halt_generation += 1
            self._accepting_entries = False
            self.state = ReconciliationState.BLOCKED
            self.last_error = reason
        # Every call above closes the gate even when SQLite is unavailable.
        aggregated = getattr(self.db, "record_reconciliation_halt_occurrence", None)
        if callable(aggregated):
            try:
                new_event = aggregated(reason, state_transition=transitioned)
            except Exception as exc:
                logger.error(
                    "[RECONCILIATION] Halt telemetry failed (%s); gate remains BLOCKED",
                    type(exc).__name__,
                )
                new_event = True  # preserve first/changed evidence if possible
                if hasattr(self.db, "record_system_event"):
                    try:
                        self.db.record_system_event("RECONCILIATION_GATE_HALTED", reason)
                    except Exception:
                        pass
        else:
            new_event = True
            if hasattr(self.db, "record_system_event"):
                try:
                    self.db.record_system_event("RECONCILIATION_GATE_HALTED", reason)
                except Exception:
                    pass
        if new_event:
            logger.critical(
                "🛑 [RECONCILIATION GATE HALTED] Blocking all new entries: %s", reason
            )

    def is_healthy_for_resume(self) -> bool:
        """04-E: Checks whether reconciliation state has zero unresolved intents or protection before clearing STOP."""
        if hasattr(self.db, "get_non_terminal_intents"):
            if len(self.db.get_non_terminal_intents()) > 0:
                return False
        if hasattr(self.db, "get_unprotected_orders"):
            if len(self.db.get_unprotected_orders()) > 0:
                return False
        if hasattr(self.db, "get_unresolved_protection_attempts"):
            if len(self.db.get_unresolved_protection_attempts()) > 0:
                return False
        return True

    def _read_required_broker_collection(
        self,
        method_name: str,
        label: str,
    ) -> Tuple[bool, List[Dict[str, Any]], str]:
        """
        Safety Correction C.A: Calls `getattr(self.broker, method_name)()` and distinguishes:
        - Successful response with zero records (`[]` / `OK_EMPTY`)
        - Successful response with records (`[dict, ...]` / `OK_RECORDS`)
        - Failed, malformed, or unavailable response (`BrokerReadFailure`, `None`, non-list, or non-dict items)
        """
        fn = getattr(self.broker, method_name, None)
        if not callable(fn):
            return False, [], f"Required broker read method '{method_name}' is unavailable"
        try:
            res = fn()
        except Exception as e:
            return False, [], f"Broker {label} query raised exception: {e}"

        if isinstance(res, BrokerReadFailure) or getattr(res, "ok", True) is False:
            status_tag = getattr(res, "status", "FAILED")
            err_detail = getattr(res, "error", "Broker read failed")
            return False, [], f"Broker {label} read failed ({status_tag}): {err_detail}"

        if not isinstance(res, list) or any(not isinstance(item, dict) for item in res):
            return (
                False,
                [],
                f"Broker {label} read returned malformed payload (expected list of dicts, got {type(res).__name__})",
            )

        return True, list(res), "OK"

    def _track_or_merge_intent_in_watcher(self, intent: Dict[str, Any], resolved_broker_id: str, st: Dict[str, Any]) -> None:
        if not self.watcher or not hasattr(self.watcher, "track"):
            return

        seg = str(intent.get("exchange_segment") or "NSE_EQ")
        prod = str(intent.get("product_type") or "CNC")
        resolved_route = infer_record_protection_route(intent)
        is_super = (resolved_route == ProtectionRoute.SUPER_ORDER.value)

        try:
            self.watcher.track(
                order_id=resolved_broker_id,
                correlation_id=intent.get("correlation_id") or resolved_broker_id,
                symbol=intent["symbol"],
                trading_symbol=intent.get("trading_symbol") or intent["symbol"],
                security_id=str(intent["security_id"]),
                segment=seg,
                qty=int(intent["quantity"]),
                product_type=prod,
                original_market_price=float(intent.get("original_market_price") or intent.get("price") or 0.0),
                is_super_order=is_super,
                is_amo=bool(int(intent.get("is_amo") or 0)),
                protection_route=resolved_route,
                tick_size=float(intent.get("tick_size") or 0.05),
                lot_size=int(intent.get("lot_size") or 1),
                option_type=str(intent.get("option_type") or ""),
                strike=float(intent.get("strike") or 0.0),
                expiry=intent.get("expiry") or "",
                preserve_existing=True,
            )
        except TypeError:
            self.watcher.track(
                order_id=resolved_broker_id,
                symbol=intent["symbol"],
                security_id=intent["security_id"],
                segment=seg,
                qty=intent["quantity"],
                product_type=prod,
            )

    def _validate_broker_order_matches_intent(
        self,
        st: Dict[str, Any],
        intent: Optional[Dict[str, Any]],
        corr_id: str,
        broker_oid: Optional[str],
    ) -> Tuple[bool, str]:
        if not isinstance(st, dict) or not st.get("orderId"):
            return False, "Missing orderId in broker order payload"

        got_oid = str(st.get("orderId") or "").strip()
        exp_oid = str(broker_oid or "").strip()
        if exp_oid and got_oid != exp_oid:
            return False, f"Broker orderId mismatch ({got_oid} != {exp_oid})"

        if st.get("correlationId") and str(st["correlationId"]) != corr_id:
            return False, "Broker correlationId mismatch"
        status = str(st.get("orderStatus") or "").upper()
        if status not in {"TRANSIT", "PENDING", "PART_TRADED", "TRADED", "REJECTED",
                          "CANCELLED", "EXPIRED", "TRIGGERED"}:
            return False, "Unrecognized broker order status"
        filled = st.get("filledQty")
        if filled is None and status == "REJECTED":
            # Dhan RMS rejections can omit filledQty: a rejected entry has
            # no executed BUY; do not infer zero from a PART_TRADED order.
            filled = 0
        elif filled is None and status in {"CANCELLED", "EXPIRED"}:
            # Cancellation may follow a partial fill. Only accept omitted
            # quantity when an associated pre-fill intent proves zero filled.
            previous = (intent or {}).get("filled_qty", (intent or {}).get("filledQty"))
            if previous is None or str(previous) != "0":
                return False, "Cancelled/expired broker order missing fill evidence"
            filled = 0
        if filled is not None or status in {"PART_TRADED", "TRADED"}:
            if not str(filled).isascii() or not str(filled).isdecimal():
                return False, "Missing or invalid broker filledQty"
            quantity = (intent or {}).get("quantity")
            if quantity is not None and int(filled) > int(quantity):
                return False, "Broker fill exceeds intent quantity"
            if quantity is not None and status == "TRADED" and int(filled) != int(quantity):
                return False, "Terminal fill does not match intent quantity"
            if quantity is not None and status == "PART_TRADED" and int(filled) >= int(quantity):
                return False, "Partial fill does not leave a remainder"
            if status in {"TRADED", "PART_TRADED"} and not int(filled):
                return False, "Filled status without an executed quantity"

        expected_acct = str(
            (intent or {}).get("account_id")
            or getattr(getattr(self.broker, "cfg", None), "dhan_client_id", "")
            or getattr(self.db, "account_id", "")
            or ""
        ).strip()
        got_acct = str(st.get("dhanClientId") or "").strip()
        if got_acct and expected_acct and got_acct != expected_acct:
            return False, f"Broker order account mismatch ({got_acct} != {expected_acct})"

        if isinstance(intent, dict):
            exp_sec = str(intent.get("security_id") or "").strip()
            got_sec = str(st.get("securityId") or "").strip()
            if exp_sec and got_sec and got_sec != exp_sec:
                return False, f"Broker order securityId mismatch ({got_sec} != {exp_sec})"

            exp_seg = str(intent.get("exchange_segment") or "").strip().upper()
            got_seg = str(st.get("exchangeSegment") or "").strip().upper()
            if exp_seg and got_seg and got_seg != exp_seg:
                return False, f"Broker order exchangeSegment mismatch ({got_seg} != {exp_seg})"

            exp_prod = str(intent.get("product_type") or "").strip().upper()
            got_prod = str(st.get("productType") or "").strip().upper()
            if exp_prod and got_prod and got_prod != exp_prod:
                return False, f"Broker order productType mismatch ({got_prod} != {exp_prod})"

            got_side = str(st.get("transactionType") or "").strip().upper()
            if got_side and got_side != "BUY":
                return False, f"Broker order transactionType mismatch ({got_side} != BUY)"

            if st.get("quantity") is not None and intent.get("quantity") is not None:
                try:
                    if not str(st["quantity"]).isascii() or not str(st["quantity"]).isdecimal():
                        return False, "Invalid broker order quantity"
                    if int(st["quantity"]) != int(intent["quantity"]):
                        return False, f"Broker order quantity mismatch ({st['quantity']} != {intent['quantity']})"
                except (ValueError, TypeError):
                    return False, f"Broker order invalid quantity ({st.get('quantity')!r})"

        return True, "OK"

    def _lookup_intent_at_broker(
        self,
        corr_id: str,
        broker_oid: Optional[str],
        order_book: List[Dict[str, Any]],
        intent: Optional[Dict[str, Any]] = None,
    ) -> Optional[Dict[str, Any]]:
        def matches(row):
            if not isinstance(row, dict) or not row.get("orderId"):
                return False
            ok, reason = self._validate_broker_order_matches_intent(row, intent, corr_id, broker_oid)
            if not ok:
                logger.warning("Rejected reconciliation candidate for %s: %s", corr_id, reason)
            return ok

        rows = [row for row in order_book if isinstance(row, dict) and
                (row.get("correlationId") == corr_id or
                 (broker_oid and str(row.get("orderId")) == str(broker_oid)))]
        if len(rows) > 1:
            logger.error("[RECONCILIATION] Duplicate broker correlation/order rows for %s", corr_id)
            return None
        if len(rows) == 1:
            return rows[0] if matches(rows[0]) else None

        for method, key in (("get_order_by_correlation_id", corr_id), ("order_status", broker_oid)):
            lookup = getattr(self.broker, method, None)
            if key and callable(lookup):
                try:
                    row = lookup(key)
                except Exception:
                    continue
                if matches(row):
                    return row
                # A real but contradictory correlation lookup is not permission
                # to resolve a different order by an unrelated point request.
                if isinstance(row, dict) and row.get("orderId"):
                    return None
        return None

    def _compute_verified_oco_for_order(
        self,
        *,
        parent_order_id: str,
        security_id: str,
        exchange_segment: str,
        product_type: str,
        expected_account_id: str,
        forever_orders: Optional[List[Dict[str, Any]]] = None,
    ) -> Tuple[bool, int, List[str]]:
        if forever_orders is None:
            if not hasattr(self.broker, "get_forever_orders"):
                return True, 0, []
            ok_fo, fo_list, fo_msg = self._read_required_broker_collection("get_forever_orders", "forever_orders")
            if not ok_fo:
                return False, 0, []
            forever_orders = fo_list

        groups: Dict[str, List[Dict[str, Any]]] = {}
        for row in forever_orders:
            if not isinstance(row, dict):
                return False, 0, []
            gid = str(row.get("orderId") or "").strip()
            if not gid:
                return False, 0, []
            groups.setdefault(gid, []).append(row)

        covered = 0
        matched_gids: List[str] = []
        associated = set(self.db.get_protection_order_ids_for_parent(parent_order_id)) if groups else set()
        for gid, grp_rows in groups.items():
            if gid not in associated:
                continue
            row_sec = str(grp_rows[0].get("securityId") or "").strip()
            if row_sec != str(security_id).strip():
                continue
            ver = verify_forever_oco_group(
                matching_rows=grp_rows,
                forever_order_id=gid,
                expected_security_id=str(security_id).strip(),
                expected_account_id=expected_account_id or None,
                expected_segment=str(exchange_segment).strip().upper(),
                expected_product_type=str(product_type).strip().upper(),
            )
            if ver.is_verified and ver.protected_quantity > 0:
                covered += int(ver.protected_quantity)
                matched_gids.append(gid)
        return True, covered, matched_gids


    def _preflight_zero_id_historical_evidence(
        self,
        eligible: List[Dict[str, Any]],
        trades_by_oid: Dict[str, List[Dict[str, Any]]],
        full_history: List[Dict[str, Any]],
        expected_account_id: str,
        now_ts: float,
    ) -> Optional[str]:
        """R01: All zero-ID candidates pass before any journal fill is written.

        Exact broker profile + one authenticated settled holdings snapshot are
        required. Aggregate all bot-owned shares per security, never separately
        credit the same holdings quantity to two one-share orders.
        """
        missing_id_intents = []
        required_by_security: Dict[str, int] = {}
        isins_by_security: Dict[str, str] = {}
        seen_exchange_orders: Dict[str, str] = {}
        today_ist = datetime.fromtimestamp(now_ts, tz=IST).date()

        for row in full_history:
            if not row.get("_broker_attested_no_execution_id"):
                continue
            eoid = str(row.get("exchangeOrderId") or "").strip()
            oid = str(row.get("orderId") or "").strip()
            if not eoid or eoid in ("0", "None", "null"):
                return "Historical zero-ID record has no exchange order ID"
            if eoid in seen_exchange_orders and seen_exchange_orders[eoid] != oid:
                return "Exchange order ID reused across different historical broker orders"
            seen_exchange_orders[eoid] = oid

        for intent in eligible:
            oid = str(intent.get("broker_order_id") or "").strip()
            candidate_rows = trades_by_oid.get(oid, [])
            if not any(row.get("_broker_attested_no_execution_id") for row in candidate_rows):
                continue
            if len(candidate_rows) != 1:
                return f"Order {oid}: multiple/mixed historical records with absent exchange trade IDs"
            row = candidate_rows[0]
            seg = str(intent.get("exchange_segment") or "").upper()
            prod = str(intent.get("product_type") or "").upper()
            if seg not in ("NSE_EQ", "BSE_EQ") or prod != "CNC":
                return f"Order {oid}: zero-ID fallback restricted to CNC cash equity"
            qty = int(intent.get("quantity") or 0)
            if qty <= 0 or int(row.get("tradedQuantity") or 0) != qty:
                return f"Order {oid}: missing-ID record is not a complete single fill"

            raw_time = str(row.get("exchangeTime") or "")
            try:
                exchange_dt = datetime.fromisoformat(
                    raw_time.replace("Z", "+00:00").replace(" ", "T")
                )
                if exchange_dt.tzinfo is None:
                    exchange_dt = exchange_dt.replace(tzinfo=IST)
                exchange_ts = exchange_dt.timestamp()
                trade_date = datetime.fromtimestamp(exchange_ts, tz=IST).date()
                order_ts = float(intent.get("created_at") or 0)
                intent_date = datetime.fromtimestamp(order_ts, tz=IST).date()
            except (ValueError, TypeError, OverflowError):
                return f"Order {oid}: invalid historical exchange time"
            if (
                not order_ts
                or trade_date != intent_date
                or trade_date > today_ist
                or exchange_ts + 60 < order_ts
            ):
                return f"Order {oid}: exchange time does not match submitted order date"
            if str(row.get("dhanClientId") or "") != expected_account_id:
                return f"Order {oid}: historical account identity mismatch"
            if str(row.get("securityId") or "") != str(intent.get("security_id") or ""):
                return f"Order {oid}: historical security identity mismatch"
            sec = str(intent["security_id"])
            row_isin = str(row.get("isin") or "").strip().upper()
            if not row_isin:
                return f"Order {oid}: missing ISIN required for corroborating broker holdings"
            if sec in isins_by_security and row_isin != isins_by_security[sec]:
                return f"Order {oid}: conflicting ISIN for the same security ID"
            isins_by_security[sec] = row_isin
            required_by_security[sec] = required_by_security.get(sec, 0) + qty
            missing_id_intents.append(intent)

        if not missing_id_intents:
            return None

        profile_fn = getattr(self.broker, "get_authenticated_profile_id", None)
        if not callable(profile_fn):
            return "Broker profile identity verification unavailable for zero-ID historical proof"
        try:
            profile_acct = (GATE_BOOKS.get() or {}).get("account") or str(
                profile_fn(bypass_test_mode=True, allow_refresh=False) or ""
            ).strip()
        except Exception as exc:
            return f"Broker profile identity verification failed: {type(exc).__name__}"
        if profile_acct != expected_account_id:
            return "Broker /profile account missing or differs from historical account"

        ok_hold, holdings, hold_err = self._read_required_broker_collection(
            "get_holdings", "holdings"
        )
        if not ok_hold:
            return f"Missing-ID historical evidence cannot verify holdings: {hold_err}"
        if getattr(self, "_in_startup_reconciliation_pass", False):
            self._active_pass_holdings = list(holdings)
        holdings_by_security: Dict[str, int] = {}
        for holding in holdings:
            sec = str(holding.get("securityId") or "").strip()
            if sec not in required_by_security:
                continue
            if holding.get("dhanClientId") is not None and (
                str(holding["dhanClientId"]).strip() != expected_account_id
            ):
                return f"Broker holdings account mismatch for security {sec}"
            if str(holding.get("isin") or "").strip().upper() != isins_by_security[sec]:
                return f"Broker holdings ISIN mismatch/missing for security {sec}"
            raw_dp_qty = holding.get("dpQty")
            if isinstance(raw_dp_qty, bool) or not str(raw_dp_qty).strip().isdigit():
                return f"Invalid settled dpQty in broker holdings for security {sec}"
            dp_q = int(raw_dp_qty)
            raw_tot_qty = holding.get("totalQty")
            if raw_tot_qty is not None:
                if isinstance(raw_tot_qty, bool) or not str(raw_tot_qty).strip().isdigit() or int(raw_tot_qty) < dp_q:
                    return f"Inconsistent totalQty ({raw_tot_qty!r}) vs dpQty ({dp_q}) in broker holdings for security {sec}"
            holdings_by_security[sec] = (
                holdings_by_security.get(sec, 0) + dp_q
            )

        # Include previously reconciled bot-owned lots on the same security.
        # This prevents the same two DP shares from satisfying four bot orders.
        if self.db and hasattr(self.db, "get_open_positions_lifecycle"):
            try:
                previous_lots = self.db.get_open_positions_lifecycle()
            except Exception:
                return "Cannot inspect existing bot-owned settled position ledger"
            if not isinstance(previous_lots, list):
                return "Malformed bot-owned position ledger"
            candidate_oids = {
                str(r.get("broker_order_id") or "") for r in missing_id_intents
            }
            for row in previous_lots:
                sec = str(row.get("security_id") or "").strip()
                if (
                    sec in required_by_security
                    and str(row.get("parent_order_id") or "") not in candidate_oids
                    and str(row.get("product_type") or "").upper() == "CNC"
                ):
                    required_by_security[sec] += max(
                        0, int(row.get("confirmed_open_qty") or 0)
                    )

        for sec, expected_qty in required_by_security.items():
            if holdings_by_security.get(sec, 0) < expected_qty:
                return (
                    f"Insufficient verified settled broker holdings for security {sec}: "
                    f"DP={holdings_by_security.get(sec, 0)}, bot-owned required={expected_qty}"
                )
        return None

    def _reconcile_unresolved_intents_via_historical_trades(
        self,
        unresolved_intent_rows: List[Dict[str, Any]],
        *,
        now_ts: Optional[float] = None,
    ) -> Tuple[List[str], List[str], Optional[str]]:
        """
        H01-H15: Bounded historical trade fallback for intents absent from today's `/v2/orders`.
        Returns `(resolved_full_corr_ids, remaining_unresolved_reasons, fatal_error_or_none)`.
        """
        if not unresolved_intent_rows:
            return [], [], None

        hist_fn = getattr(self.broker, "get_historical_trades", None)
        if not callable(hist_fn):
            return [], [f"{r['correlation_id']} (unverified at broker)" for r in unresolved_intent_rows], None

        eval_now = float(now_ts if now_ts is not None else time.time())
        today_ist = datetime.fromtimestamp(eval_now, tz=IST).date()
        expected_acct = str(
            getattr(getattr(self.broker, "cfg", None), "dhan_client_id", "")
            or getattr(self.db, "account_id", "")
            or ""
        ).strip()

        eligible: List[Dict[str, Any]] = []
        eligible_dates = []
        remaining_reasons: List[str] = []

        for intent in unresolved_intent_rows:
            cid = str(intent.get("correlation_id") or "")
            boid = str(intent.get("broker_order_id") or "").strip()
            if not boid:
                remaining_reasons.append(
                    f"Intent {cid} (state={intent.get('state')}) missing broker_order_id; cannot verify via historical trades (manual review required)"
                )
                continue
            raw_created = float(intent.get("created_at") or eval_now)
            created_ist_date = datetime.fromtimestamp(raw_created, tz=IST).date()
            age_days = (today_ist - created_ist_date).days
            if age_days > MAX_HISTORICAL_TRADE_WINDOW_DAYS:
                remaining_reasons.append(
                    f"Intent {cid} (orderId={boid}, date={created_ist_date}) exceeds {MAX_HISTORICAL_TRADE_WINDOW_DAYS}-day historical trade retention window; manual review required"
                )
                continue
            eligible.append(intent)
            eligible_dates.append(min(created_ist_date, today_ist))

        if not eligible:
            return [], remaining_reasons, None

        from_date_str = min(eligible_dates).strftime("%Y-%m-%d")
        to_date_str = today_ist.strftime("%Y-%m-%d")

        try:
            hist_res = hist_fn(from_date_str, to_date_str, bypass_test_mode=True)
        except TypeError:
            try:
                hist_res = hist_fn(from_date_str, to_date_str)
            except Exception as exc:
                return [], remaining_reasons, f"Historical trade query raised exception ({from_date_str}..{to_date_str}): {exc}"
        except Exception as exc:
            return [], remaining_reasons, f"Historical trade query raised exception ({from_date_str}..{to_date_str}): {exc}"

        if isinstance(hist_res, BrokerReadFailure) or getattr(hist_res, "ok", True) is False:
            err_detail = getattr(hist_res, "error", "Historical trade read failed")
            return [], remaining_reasons, f"Historical trade reconciliation failed ({from_date_str}..{to_date_str}): {err_detail}"

        if not isinstance(hist_res, list):
            # Unconfigured MagicMock in legacy unit tests that do not mock get_historical_trades
            for intent in eligible:
                remaining_reasons.append(f"Intent {intent['correlation_id']} (state: {intent.get('state')}) unverified at broker")
            return [], remaining_reasons, None

        trades_by_oid: Dict[str, List[Dict[str, Any]]] = {}
        for idx, raw_tr in enumerate(hist_res):
            if not isinstance(raw_tr, dict):
                return [], remaining_reasons, f"Malformed non-dict historical trade record #{idx}"
            tr_acct = str(raw_tr.get("dhanClientId") or "").strip()
            if expected_acct and tr_acct != expected_acct:
                return (
                    [],
                    remaining_reasons,
                    f"Historical trade account mismatch on record #{idx}: expected {expected_acct!r}, got {tr_acct!r}",
                )
            oid_key = str(raw_tr.get("orderId") or "").strip()
            if oid_key:
                trades_by_oid.setdefault(oid_key, []).append(raw_tr)

        preflight_error = self._preflight_zero_id_historical_evidence(
            eligible, trades_by_oid, hist_res, expected_acct, eval_now,
        )
        if preflight_error:
            return [], remaining_reasons, (
                "Historical missing-execution-ID verification blocked: " + preflight_error
            )

        resolved_full_cids: List[str] = []
        batch_fo_fetched: bool = False
        batch_fo_ok: bool = False
        batch_fo_list: Optional[List[Dict[str, Any]]] = None
        for intent in eligible:
            cid = str(intent["correlation_id"])
            boid = str(intent["broker_order_id"]).strip()
            sym = str(intent.get("symbol") or "")
            sec_id = str(intent.get("security_id") or "").strip()
            seg = str(intent.get("exchange_segment") or "NSE_EQ").strip().upper()
            prod = str(intent.get("product_type") or "CNC").strip().upper()
            req_qty = int(intent.get("quantity") or 0)
            intent_acct = str(intent.get("account_id") or expected_acct).strip()

            cand_trades = trades_by_oid.get(boid, [])
            if not cand_trades:
                # H03 & H15: Never infer fill from holdings aggregate alone or assume cancelled!
                remaining_reasons.append(
                    f"Intent {cid} (orderId={boid}) absent from current order book and historical trade book ({from_date_str}..{to_date_str})"
                )
                continue

            validated_for_order: List[Dict[str, Any]] = []
            validation_err: Optional[str] = None
            for tr in cand_trades:
                ok_v, norm_tr, v_err = DhanClient.validate_historical_trade_record(
                    tr,
                    expected_account_id=intent_acct,
                    expected_order_id=boid,
                    expected_security_id=sec_id,
                    expected_exchange_segment=seg,
                    expected_product_type=prod,
                    expected_transaction_type="BUY",
                    allow_missing_exchange_trade_id=True,
                )
                if not ok_v or norm_tr is None:
                    validation_err = v_err
                    break
                validated_for_order.append(norm_tr)

            if validation_err or not validated_for_order:
                remaining_reasons.append(
                    f"Intent {cid} (orderId={boid}) rejected invalid historical trade proof: {validation_err or 'no valid trades'}"
                )
                continue

            try:
                if validated_for_order[0].get("_broker_attested_no_execution_id"):
                    # Preflight already rejected multi-row/mixed-ID fills,
                    # incomplete pagination, account and settled-share mismatches.
                    tx_res = self.db.apply_attested_historical_order_fill(
                        correlation_id=cid,
                        broker_order_id=boid,
                        expected_account_id=intent_acct,
                        symbol=sym,
                        security_id=sec_id,
                        exchange_segment=seg,
                        product_type=prod,
                        requested_quantity=req_qty,
                        attested_trade=validated_for_order[0],
                        now=eval_now,
                    )
                else:
                    tx_res = self.db.apply_verified_historical_fills(
                        correlation_id=cid,
                        broker_order_id=boid,
                        expected_account_id=intent_acct,
                        symbol=sym,
                        security_id=sec_id,
                        exchange_segment=seg,
                        product_type=prod,
                        requested_quantity=req_qty,
                        verified_trades=validated_for_order,
                        now=eval_now,
                    )
            except Exception as db_exc:
                return (
                    [],
                    remaining_reasons,
                    f"Failed to persist historical fills for {cid} (orderId={boid}): {db_exc}",
                )

            filled_q = int(tx_res["filled_quantity"])
            vwap_p = float(tx_res["vwap"])
            resolved_st = str(tx_res["resolved_state"])

            if not batch_fo_fetched:
                batch_fo_fetched = True
                if getattr(self, "_in_startup_reconciliation_pass", False) and self._active_pass_forever_orders is not None:
                    batch_fo_ok = True
                    batch_fo_list = self._active_pass_forever_orders
                elif hasattr(self.broker, "get_forever_orders"):
                    batch_fo_ok, fo_rows_res, _ = self._read_required_broker_collection("get_forever_orders", "forever_orders")
                    if batch_fo_ok:
                        batch_fo_list = fo_rows_res
                        if getattr(self, "_in_startup_reconciliation_pass", False):
                            self._active_pass_forever_orders = list(fo_rows_res)
                else:
                    batch_fo_ok = True
                    batch_fo_list = []

            matched_gids = []
            if batch_fo_ok and batch_fo_list is not None:
                ok_fo, ver_prot_q, matched_gids = self._compute_verified_oco_for_order(
                    parent_order_id=boid,
                    security_id=sec_id,
                    exchange_segment=seg,
                    product_type=prod,
                    expected_account_id=intent_acct,
                    forever_orders=batch_fo_list,
                )
            else:
                ok_fo, ver_prot_q = False, 0
            if not ok_fo:
                ver_prot_q = 0

            is_man_ack = (
                hasattr(self.db, "is_manual_risk_acknowledged")
                and self.db.is_manual_risk_acknowledged(
                    boid,
                    cid,
                    expected_account_id=intent_acct,
                    expected_security_id=sec_id,
                    required_qty=filled_q,
                )
            )
            acct_info = self.db.get_position_accounting(boid) if hasattr(self.db, "get_position_accounting") else {}
            closed_q = int(acct_info.get("sell_filled_qty") or 0)
            if ver_prot_q > max(0, filled_q - closed_q):
                # Resting exits exceeding the open lot cannot establish safe coverage.
                ver_prot_q = 0
                matched_gids = []

            if self.watcher and hasattr(self.watcher, "reconcile_historical_order_fills"):
                self.watcher.reconcile_historical_order_fills(
                    order_id=boid,
                    correlation_id=cid,
                    symbol=sym,
                    security_id=sec_id,
                    segment=seg,
                    product_type=prod,
                    requested_qty=req_qty,
                    filled_qty=filled_q,
                    avg_fill_price=vwap_p,
                    verified_protected_qty=min(filled_q, ver_prot_q),
                    verified_closed_qty=closed_q,
                    confirmed_protection_ids=matched_gids,
                    manual_risk_acknowledged=is_man_ack,
                    is_amo=bool(int(intent.get("is_amo") or 0)),
                    protection_route=str(intent.get("protection_route") or ""),
                    original_market_price=float(intent.get("original_market_price") or intent.get("price") or vwap_p),
                    now=eval_now,
                )

            if hasattr(self.stop_manager, "deregister_in_flight"):
                try:
                    self.stop_manager.deregister_in_flight(cid)
                except Exception:
                    pass

            if resolved_st == "TRADED" and filled_q == req_qty:
                resolved_full_cids.append(cid)
                self.last_historical_reconciled_ids.append(boid)
                logger.info(
                    "[RECONCILIATION] Historical recovery %s orderId=%s -> TRADED "
                    "(%s/%s at %.4f; evidence=%s)",
                    cid, boid, filled_q, req_qty, vwap_p,
                    tx_res.get("evidence_source", "EXCHANGE_TRADE_ID"),
                )
            else:
                # H07: Partial historical fill preserves unresolved remainder and blocks startup
                remaining_reasons.append(
                    f"Intent {cid} (orderId={boid}) partially filled ({filled_q}/{req_qty}) in historical trades; remainder ({req_qty - filled_q}) unverified"
                )

        return resolved_full_cids, remaining_reasons, None

    def reconcile_runtime_unknown_intents(self) -> int:
        if not self.db:
            return 0
        try:
            if hasattr(self.db, "get_non_terminal_intents"):
                unknowns = [
                    r for r in self.db.get_non_terminal_intents()
                    if str(r.get("state") or "").upper() in ("UNKNOWN", "ACKED", "PENDING")
                ]
            elif hasattr(self.db, "get_unknown_intents"):
                unknowns = self.db.get_unknown_intents()
            else:
                return 0
        except Exception:
            if self.state != ReconciliationState.BLOCKED:
                self.halt_new_entries("Runtime reconciliation could not read the intent journal")
            return 0
        if not unknowns:
            return 0

        order_book: List[Dict[str, Any]] = []
        if hasattr(self.broker, "get_order_book"):
            ok_ob, ob_list, _ = self._read_required_broker_collection("get_order_book", "order_book")
            if ok_ob:
                order_book = ob_list

        resolved_count = 0
        still_unresolved: List[Dict[str, Any]] = []
        for intent in unknowns:
            corr_id = intent["correlation_id"]
            broker_oid = intent.get("broker_order_id")
            st = self._lookup_intent_at_broker(corr_id, broker_oid, order_book, intent=intent)
            if isinstance(st, dict) and st.get("orderId"):
                order_status = str(st.get("orderStatus", "PENDING")).upper()
                resolved_broker_id = str(st.get("orderId"))
                filled_qty = int(st.get("filledQty") or 0)
                if order_status not in ("CANCELLED", "REJECTED", "EXPIRED") or filled_qty > 0:
                    self._track_or_merge_intent_in_watcher(intent, resolved_broker_id, st)
                self.db.update_order_intent(corr_id, state=order_status, broker_order_id=resolved_broker_id)
                if hasattr(self.stop_manager, "deregister_in_flight"):
                    self.stop_manager.deregister_in_flight(corr_id)
                resolved_count += 1
            else:
                still_unresolved.append(intent)

        if still_unresolved:
            if self.state != ReconciliationState.BLOCKED:
                self.halt_new_entries("Runtime order intent requires fresh broker evidence")
            # History pagination can take many seconds; never run it inside
            # ProtectionWatcher.check_once(). Schedule a serialized, bounded
            # full gate recheck instead. It remains fail-closed during recovery.
            self._schedule_historical_background_recheck()

        return resolved_count

    def _schedule_historical_background_recheck(self) -> None:
        if self._in_startup_reconciliation_pass or self.state != ReconciliationState.BLOCKED or not self.db:
            return
        now = time.monotonic()
        if now < self._historical_background_retry_after:
            return
        if not self._historical_background_lock.acquire(blocking=False):
            return
        if now < self._historical_background_retry_after:
            self._historical_background_lock.release()
            return
        # Preflight respects the account-scoped shared Dhan read governor.
        try:
            governor_getter = getattr(self.broker, "_get_active_read_governor", None)
            governor = governor_getter() if callable(governor_getter) else getattr(self.broker, "_read_governor", None)
            from src.broker.read_governor import ReadGovernor
            if isinstance(governor, ReadGovernor):
                wait = float(governor.seconds_until_capacity(required=8, priority="normal"))
                if not math.isfinite(wait) or wait < 0:
                    raise ValueError("Invalid read-governor preflight")
                if wait > 0:
                    self._historical_background_retry_after = now + max(2.0, min(wait, 60.0))
                    self._historical_background_lock.release()
                    return
        except Exception:
            self._historical_background_retry_after = now + 60.0
            self._historical_background_lock.release()
            return
        owner_retry = False
        try:
            account = str(getattr(self.db, "account_id", "") or "")
            for row in self.db.get_open_positions_lifecycle():
                if (row.get("position_state") == "RECONCILIATION_REQUIRED"
                        and row.get("product_type") in ("CNC", "MTF")
                        and int(row.get("confirmed_open_qty") or 0) > 0
                        and self.db.is_manual_risk_acknowledged(
                            str(row.get("parent_order_id") or ""),
                            str(row.get("parent_order_id") or ""),
                            expected_account_id=account,
                            expected_security_id=str(row.get("security_id") or ""),
                            required_qty=int(row.get("confirmed_open_qty") or 0),
                        ) and not self.db.owner_lot_review_reason(
                            account, str(row.get("parent_order_id") or "")
                        )):
                    owner_retry = True
                    break
        except Exception:
            owner_retry = False
        self._historical_background_retry_after = now + (120.0 if owner_retry else 600.0)
        try:
            if self.stop_manager.is_stopped():
                self._historical_background_lock.release()
                return
        except Exception:
            self._historical_background_lock.release()
            raise

        def _worker() -> None:
            try:
                ok, detail = self.recheck_and_recover_if_verified()
                if not ok:
                    logger.warning("[RECONCILIATION] Background historical recovery remains blocked: %s", detail)
            except Exception as exc:
                logger.exception("[RECONCILIATION] Background historical recheck failed: %s", exc)
            finally:
                self._historical_background_lock.release()

        threading.Thread(
            target=_worker,
            name="dhan-history-reconciliation",
            daemon=True,
        ).start()

    def _verify_open_positions_protected(self, positions: List[Dict[str, Any]], used_forever=None) -> Tuple[bool, str]:
        """
        Safety Correction C.B, C.C & CV13-05:
        Validates every position record strictly before evaluating coverage, then verifies that every
        open broker position (`netQty > 0`) is covered by current, authoritatively validated,
        deduplicated broker protection records (`forever_orders` or `super_orders`).
        """
        if not isinstance(positions, list):
            return False, "Broker positions payload is not a valid list"
        if not positions:
            return True, "No open positions"

        expected_acct = str(
            getattr(getattr(self.broker, "cfg", None), "dhan_client_id", "")
            or getattr(self.db, "account_id", "")
            or ""
        ).strip()

        open_positions: List[Tuple[Dict[str, Any], int]] = []
        for pos in positions:
            valid_rec, net_qty, val_msg = validate_position_record(pos, expected_account_id=expected_acct)
            if not valid_rec:
                return False, val_msg
            if net_qty > 0:
                open_positions.append((pos, net_qty))

        if not open_positions:
            return True, "No open long positions"

        # When open exposure exists, required protection reads must succeed
        forever_orders: List[Dict[str, Any]] = []
        if getattr(self, "_in_startup_reconciliation_pass", False) and self._active_pass_forever_orders is not None:
            forever_orders = list(self._active_pass_forever_orders)
        elif hasattr(self.broker, "get_forever_orders"):
            ok_fo, fo_list, fo_msg = self._read_required_broker_collection("get_forever_orders", "forever_orders")
            if not ok_fo:
                return False, fo_msg
            forever_orders = fo_list
            if getattr(self, "_in_startup_reconciliation_pass", False):
                self._active_pass_forever_orders = list(fo_list)

        super_orders: List[Dict[str, Any]] = []
        if hasattr(self.broker, "get_super_orders"):
            ok_so, so_list, so_msg = self._read_required_broker_collection("get_super_orders", "super_orders")
            if not ok_so:
                return False, so_msg
            super_orders = so_list

        # Group Forever OCO rows by stable orderId so two-leg pairs are validated and counted once
        forever_groups: Dict[str, List[Dict[str, Any]]] = {}
        for row in forever_orders:
            gid = str(row.get("orderId") or "").strip()
            if not gid:
                return False, "Malformed Forever OCO record missing orderId"
            forever_groups.setdefault(gid, []).append(row)

        # Group Super Orders by stable orderId
        super_groups: Dict[str, Dict[str, Any]] = {}
        for row in super_orders:
            gid = str(row.get("orderId") or "").strip()
            if not gid:
                return False, "Malformed Super Order record missing orderId"
            super_groups[gid] = row

        used_forever = {} if used_forever is None else used_forever
        used_super_ids: Set[str] = set()

        # Index local watcher records by security_id ONLY for metadata/reconciliation (never for coverage credit!)
        pending_map = getattr(self.watcher, "pending", None)
        local_pending_by_sec: Dict[str, List[Dict[str, Any]]] = {}
        if isinstance(pending_map, dict):
            for rec in pending_map.values():
                if isinstance(rec, dict):
                    s = str(rec.get("security_id") or "").strip()
                    if s:
                        local_pending_by_sec.setdefault(s, []).append(rec)

        for pos, net_qty in open_positions:
            sec_id = str(pos["securityId"]).strip()
            pos_seg = str(pos["exchangeSegment"]).strip().upper()
            pos_prod = str(pos["productType"]).strip().upper()
            pos_sym = str(pos.get("tradingSymbol") or pos.get("symbol") or sec_id).strip()

            local_recs = local_pending_by_sec.get(sec_id, [])

            covered_qty = 0
            unresolved_evidence: List[str] = []

            # 1. Validate Forever OCO groups for this securityId, segment, and productType
            for gid, grp_rows in forever_groups.items():
                if covered_qty >= net_qty:
                    break
                row_sec = str(grp_rows[0].get("securityId") or "").strip()
                if row_sec != sec_id:
                    continue

                ver = verify_forever_oco_group(
                    matching_rows=grp_rows,
                    forever_order_id=gid,
                    expected_security_id=sec_id,
                    expected_account_id=expected_acct or None,
                    expected_segment=pos_seg,
                    expected_product_type=pos_prod,
                )
                if ver.is_verified and ver.protected_quantity > 0:
                    available = max(0, ver.protected_quantity - used_forever.get(gid, 0))
                    allocated = min(net_qty - covered_qty, available)
                    used_forever[gid] = used_forever.get(gid, 0) + allocated
                    covered_qty += allocated
                else:
                    unresolved_evidence.append(f"Forever OCO {gid}: {ver.reason}")

            # 2. Validate Super Order groups for this securityId, segment, and productType
            for gid, so_row in super_groups.items():
                if gid in used_super_ids:
                    continue
                row_sec = str(so_row.get("securityId") or "").strip()
                if row_sec != sec_id:
                    continue

                ver = verify_super_order_record(
                    candidate=so_row,
                    order_id=gid,
                    expected_security_id=sec_id,
                    expected_account_id=expected_acct or None,
                    expected_segment=pos_seg,
                    expected_product_type=pos_prod,
                )
                if ver.is_verified and ver.protected_quantity > 0:
                    used_super_ids.add(gid)
                    covered_qty += ver.protected_quantity
                else:
                    unresolved_evidence.append(f"Super Order {gid}: {ver.reason}")

            # Sync down any stale local protected_qty if broker coverage is lower than local claim
            for rec in local_recs:
                if int(rec.get("protected_qty") or 0) > covered_qty:
                    rec["protected_qty"] = covered_qty

            if covered_qty < net_qty:
                ev_str = f", unresolved_evidence=[{'; '.join(unresolved_evidence)}]" if unresolved_evidence else ""
                return (
                    False,
                    f"Unprotected open broker position detected for {pos_sym} "
                    f"(securityId={sec_id}, segment={pos_seg}, product={pos_prod}, "
                    f"netQty={net_qty}, verified_protected_qty={covered_qty}{ev_str})",
                )

        return True, "All open broker positions have verified protective coverage"

    def _verify_bot_owned_holdings_protected(
        self,
        intraday_positions: List[Dict[str, Any]], current_trades=(), used_forever=None,
    ) -> Tuple[bool, str]:
        """
        H08 & H16: Verifies that bot-owned settled CNC/MTF holdings (from historically reconciled
        fills in `positions_lifecycle` where `confirmed_open_qty > 0` and not already accounted for
        in intraday `positions`) have either:
        1. Active broker-verified Forever OCO coverage (`verify_forever_oco_group`), OR
        2. An explicitly audited, narrowly scoped owner manual-risk acknowledgement (`UNPROTECTED_MANUAL_RISK`).
        Unrelated manual holdings in the user's Dhan account are never treated as bot-owned.
        """
        if not self.db or not hasattr(self.db, "get_open_positions_lifecycle"):
            return False, "Cannot verify settled holdings: positions_lifecycle storage unavailable"

        try:
            open_lifecycle_rows = self.db.get_open_positions_lifecycle()
            if not isinstance(open_lifecycle_rows, list):
                return False, "Cannot verify settled holdings: malformed positions_lifecycle response"
        except Exception as exc:
            return False, f"Cannot verify settled holdings: positions_lifecycle query failed: {exc}"

        from src.engine.holding_quantity import observed_open_quantity

        required = {}
        for row in open_lifecycle_rows:
            key = tuple(str(row.get(field) or "").upper() for field in
                        ("security_id", "exchange_segment", "product_type"))
            qty = int(row.get("confirmed_open_qty") or 0)
            if qty > 0 and key[2] not in ("CNC", "MTF"):
                required[key] = required.get(key, 0) + qty
        for (security, segment, product), qty in required.items():
            observed, status = observed_open_quantity(
                intraday_positions, None, security_id=security, segment=segment, product=product,
                account_id=str(getattr(self.db, "account_id", "") or ""))
            if status != "VERIFIED_POSITIONS" or observed < qty:
                return False, f"Open lot exposure mismatch for {security}/{segment}/{product}: expected={qty}, observed={observed}"

        # Filter to CNC/MTF bot-owned open positions that were historically reconciled (or settled into holdings)
        bot_settled_candidates = [
            row for row in open_lifecycle_rows
            if str(row.get("product_type") or "").strip().upper() in ("CNC", "MTF")
            and int(row.get("confirmed_open_qty") or 0) > 0
            # Never skip a persisted RECONCILIATION_REQUIRED or otherwise
            # open bot-owned settled position merely because its historical
            # fill is already TRADED (or the current intraday book has a row).
            and bool(str(row.get("parent_order_id") or "").strip())
            and bool(str(row.get("security_id") or "").strip())
        ]
        if not bot_settled_candidates:
            return True, "No settled bot-owned holdings requiring separate verification"

        # R06: manual-risk acknowledgement does not extinguish a *different*
        # unresolved reconciliation obligation. In particular, the old
        # watcher wrote manual_exit_detected=True on an unavailable GET.
        # Startup may validate that the two BUYs traded, but MUST NOT reopen
        # new entries until the watcher has independently repaired/persisted
        # that lifecycle using fresh complete broker books and account-bound
        # owner ACK. This check is deliberately before the manual-risk bypass
        # and before any status can be declared healthy.
        for row in bot_settled_candidates:
            lifecycle_state = str(row.get("position_state") or "").strip().upper()
            if row.get("manual_exit_detected") or row.get("orphaned_legs_detected") or lifecycle_state in (
                "RECONCILIATION_REQUIRED", "PERSISTENCE_UNCERTAIN",
                "MANUAL_INTERVENTION_REQUIRED", "UNKNOWN",
            ):
                return False, (
                    "Settled bot-owned holding remains unresolved: "
                    f"orderId={str(row.get('parent_order_id') or '')}, "
                    f"position_state={lifecycle_state}; "
                    "fresh watcher reconciliation and durable lifecycle recovery required"
                )

        expected_acct = str(
            getattr(getattr(self.broker, "cfg", None), "dhan_client_id", "")
            or getattr(self.db, "account_id", "")
            or ""
        ).strip()

        # A current-day BUY can be absent from holdings. Only its own fills and
        # an already protected position in the same contract can explain that lot.
        def contract(record):
            return tuple(str(record.get(k) or "").strip().upper()
                         for k in ("securityId", "exchangeSegment", "productType"))

        day_positions = {contract(p): int(p["netQty"]) for p in intraday_positions}
        day_buys = {}
        seen_fills = set()
        for trade in current_trades:
            identity = (str(trade.get("orderId") or ""), contract(trade))
            fill = (identity, trade.get("exchangeTradeId"))
            if (trade.get("transactionType") == "BUY" and fill[1] and fill not in seen_fills
                    and str(trade.get("tradedQuantity", "")).isdigit()):
                seen_fills.add(fill)
                day_buys[identity] = day_buys.get(identity, 0) + int(trade["tradedQuantity"])
        settled = []
        for row in bot_settled_candidates:
            key = tuple(str(row.get(k) or "").strip().upper()
                        for k in ("security_id", "exchange_segment", "product_type"))
            qty = int(row["confirmed_open_qty"])
            if day_buys.get((str(row["parent_order_id"]), key), 0) >= qty and day_positions.get(key, 0) >= qty:
                day_positions[key] -= qty
            else:
                settled.append(row)
        bot_settled_candidates = settled
        if not settled:
            return True, "Current-day lots verified in protected broker positions"
        # Check live holdings if get_holdings is available on broker (reusing in-pass snapshot if already fetched)
        holdings_by_sec: Dict[str, int] = {}
        has_holdings_api = False
        if getattr(self, "_in_startup_reconciliation_pass", False) and self._active_pass_holdings is not None:
            has_holdings_api = True
            try:
                from src.engine.holding_quantity import aggregate_holdings
                holdings_by_sec = aggregate_holdings(
                    self._active_pass_holdings, account_id=expected_acct
                )
            except ValueError as exc:
                return False, f"Broker holdings snapshot malformed: {exc}"
        elif hasattr(self.broker, "get_holdings"):
            try:
                h_res = self.broker.get_holdings()
                if isinstance(h_res, BrokerReadFailure) or getattr(h_res, "ok", True) is False:
                    err_h = getattr(h_res, "error", "Broker holdings read failed")
                    return False, f"Broker holdings read failed while verifying settled bot positions: {err_h}"
                if isinstance(h_res, list):
                    has_holdings_api = True
                    if getattr(self, "_in_startup_reconciliation_pass", False):
                        self._active_pass_holdings = list(h_res)
                    from src.engine.holding_quantity import aggregate_holdings
                    holdings_by_sec = aggregate_holdings(
                        list(h_res), account_id=expected_acct
                    )
            except Exception as exc:
                return False, f"Broker holdings query failed while verifying settled bot positions: {exc}"

        if not has_holdings_api:
            return False, "Cannot verify settled holdings: broker holdings API unavailable or malformed"
        required_by_security: Dict[str, int] = {}
        for row in bot_settled_candidates:
            sec = str(row.get("security_id") or "").strip()
            required_by_security[sec] = required_by_security.get(sec, 0) + int(row.get("confirmed_open_qty") or 0)
        for sec, required_qty in required_by_security.items():
            if holdings_by_sec.get(sec, 0) < required_qty:
                return False, (
                    f"Bot-owned settled holding quantity cannot be verified for securityId={sec}: "
                    f"sumOfBotOpenQty={required_qty}, brokerHoldingsQty={holdings_by_sec.get(sec, 'unreported')}"
                )

        forever_orders: List[Dict[str, Any]] = []
        if getattr(self, "_in_startup_reconciliation_pass", False) and self._active_pass_forever_orders is not None:
            forever_orders = list(self._active_pass_forever_orders)
        elif hasattr(self.broker, "get_forever_orders"):
            ok_fo, fo_list, fo_msg = self._read_required_broker_collection("get_forever_orders", "forever_orders")
            if not ok_fo:
                return False, fo_msg
            forever_orders = fo_list
            if getattr(self, "_in_startup_reconciliation_pass", False):
                self._active_pass_forever_orders = list(fo_list)

        forever_groups: Dict[str, List[Dict[str, Any]]] = {}
        for row in forever_orders:
            gid = str(row.get("orderId") or "").strip()
            if not gid:
                return False, "Malformed Forever OCO record missing orderId"
            forever_groups.setdefault(gid, []).append(row)

        used_forever = {} if used_forever is None else used_forever
        for row in bot_settled_candidates:
            p_oid = str(row.get("parent_order_id") or "").strip()
            sym = str(row.get("symbol") or "").strip()
            sec_id = str(row.get("security_id") or "").strip()
            seg = str(row.get("exchange_segment") or "NSE_EQ").strip().upper()
            prod = str(row.get("product_type") or "CNC").strip().upper()
            open_q = int(row.get("confirmed_open_qty") or 0)

            # An acknowledged, independently verified lot must not consume a
            # different parent's Forever coverage or be relabelled protected.
            batch = GATE_BOOKS.get()
            if (batch is not None and row.get("position_state") == "UNPROTECTED_MANUAL_RISK"
                    and batch["verified"].get(p_oid) == (expected_acct, sec_id, open_q)):
                continue

            covered_q = 0
            matched_gids = []
            associated = set(self.db.get_protection_order_ids_for_parent(p_oid)) if forever_groups else set()
            for gid, grp_rows in forever_groups.items():
                if gid not in associated:
                    continue
                if str(grp_rows[0].get("securityId") or "").strip() != sec_id:
                    continue
                ver = verify_forever_oco_group(
                    matching_rows=grp_rows, forever_order_id=gid, expected_security_id=sec_id,
                    expected_account_id=expected_acct or None, expected_segment=seg, expected_product_type=prod,
                )
                if not ver.is_verified:
                    continue
                available = int(ver.protected_quantity) - used_forever.get(gid, 0)
                if available > 0:
                    matched_gids.append(gid)
                    covered_q += available
                    used_forever[gid] = used_forever.get(gid, 0) + available

            if covered_q > open_q:
                return False, (
                    f"Excess verified Forever OCO quantity for order {p_oid}: "
                    f"openQty={open_q}, verified_protected_qty={covered_q}"
                )

            if covered_q >= open_q:
                if self.watcher and hasattr(self.watcher, "reconcile_historical_order_fills"):
                    existing_w = (getattr(self.watcher, "pending", None) or {}).get(p_oid) or {}
                    w_cid = str(existing_w.get("correlation_id") or p_oid)
                    self.watcher.reconcile_historical_order_fills(
                        order_id=p_oid,
                        correlation_id=w_cid,
                        symbol=sym,
                        security_id=sec_id,
                        segment=seg,
                        product_type=prod,
                        requested_qty=int(row.get("entry_qty") or open_q),
                        filled_qty=int(row.get("buy_filled_qty") or open_q),
                        avg_fill_price=float(row.get("buy_vwap") or 0.0),
                        confirmed_protection_ids=matched_gids,
                        verified_protected_qty=min(open_q, covered_q),
                        verified_closed_qty=int(row.get("sell_filled_qty") or 0),
                    )
                continue

            is_man_ack = (
                hasattr(self.db, "is_manual_risk_acknowledged")
                and self.db.is_manual_risk_acknowledged(
                    p_oid,
                    p_oid,
                    expected_account_id=expected_acct,
                    expected_security_id=sec_id,
                    required_qty=open_q,
                )
            )
            if is_man_ack:
                batch = GATE_BOOKS.get()
                if batch is not None and batch["verified"].get(p_oid) != (expected_acct, sec_id, open_q):
                    return False, f"No current account-bound execution proof for owner-managed order {p_oid}"
                logger.warning(
                    f"[RECONCILIATION] Settled bot holding for {sym} (orderId={p_oid}, qty={open_q}) "
                    f"is in audited UNPROTECTED_MANUAL_RISK state (owner acknowledged)."
                )
                continue

            holding_q_note = f", brokerHoldingsQty={holdings_by_sec.get(sec_id, 0)}" if has_holdings_api else ""
            return (
                False,
                f"Unprotected bot-owned settled holding detected for {sym} "
                f"(orderId={p_oid}, securityId={sec_id}, segment={seg}, product={prod}, "
                f"openQty={open_q}, verified_protected_qty={covered_q}{holding_q_note})",
            )

        return True, "All bot-owned settled holdings verified"

    def _restore_committed_historical_watcher_records(self) -> None:
        """Repair a crash AFTER verified SQLite commit but BEFORE watcher persistence.

        Use only durable, transactionally committed historical proof events. A
        missing/stale watcher is restored with ZERO assumed protection; active
        broker legs are revalidated separately before the gate can open.
        """
        if not self.db or not hasattr(self.db, "_get_conn"):
            return
        with self.db._get_conn() as conn:
            ev_rows = conn.execute(
                "SELECT payload FROM system_events WHERE event_type = 'HISTORICAL_FILL_RECONCILED'"
            ).fetchall()

        for ev in ev_rows:
            proof = json.loads(ev["payload"])
            oid = str(proof.get("broker_order_id") or "").strip()
            cid = str(proof.get("correlation_id") or "").strip()
            if not oid or not cid:
                raise ValueError("Incomplete committed historical fill proof event")
            with self.db._get_conn() as conn:
                intent = conn.execute(
                    "SELECT * FROM order_intents WHERE correlation_id=? AND broker_order_id=? LIMIT 1",
                    (cid, oid),
                ).fetchone()
                if intent is None:
                    raise ValueError(f"Historical proof missing corresponding intent ({cid})")
            current_acct = str(getattr(self.db, "account_id", "") or "").strip()
            intent_acct = str(intent["account_id"] or "").strip()
            if current_acct and intent_acct and current_acct != intent_acct:
                raise ValueError(f"Historical proof account mismatch on {oid}")
            accounting = self.db.get_position_accounting(oid)
            verified_qty = int(accounting.get("buy_filled_qty") or 0)
            expected_qty = int(intent["quantity"] or 0)
            if verified_qty <= 0 or verified_qty > expected_qty:
                raise ValueError(f"Historical proof fill quantity invalid on {oid}")
            existing = (getattr(self.watcher, "pending", {}) or {}).get(oid) or (
                getattr(self.watcher, "terminal_orders", {}) or {}
            ).get(oid) if self.watcher else None
            position = self.db.get_position_lifecycle(oid)
            if (existing and position
                    and int(existing.get("filled_qty") or 0) == verified_qty
                    and int(position.get("buy_filled_qty") or 0) == verified_qty):
                continue
            if not self.watcher or not hasattr(self.watcher, "reconcile_historical_order_fills"):
                raise ValueError(f"Cannot restore historical watcher for {oid}: watcher unavailable")
            acked = (hasattr(self.db, "is_manual_risk_acknowledged") and
                     self.db.is_manual_risk_acknowledged(
                         oid, cid, expected_account_id=current_acct,
                         expected_security_id=str(intent["security_id"]),
                         required_qty=max(0, verified_qty - int(accounting.get("sell_filled_qty") or 0)),
                     ))
            self.watcher.reconcile_historical_order_fills(
                order_id=oid,
                correlation_id=cid,
                symbol=str(intent["symbol"]),
                security_id=str(intent["security_id"]),
                segment=str(intent["exchange_segment"]),
                product_type=str(intent["product_type"]),
                requested_qty=expected_qty,
                filled_qty=verified_qty,
                avg_fill_price=float(accounting.get("buy_vwap") or 0.0),
                verified_protected_qty=0,
                verified_closed_qty=int(accounting.get("sell_filled_qty") or 0),
                manual_risk_acknowledged=bool(acked),
                is_amo=bool(int(intent["is_amo"] or 0)),
                protection_route=str(intent["protection_route"] or ""),
                original_market_price=float(intent["original_market_price"] or intent["price"] or 0.0),
            )
            logger.warning(
                "[RECONCILIATION] Rebuilt watcher state from committed verified historical fills: %s",
                oid,
            )

    def _fail_reconciliation_locked(self, reason: str, starting_halt_generation: int) -> Tuple[bool, str]:
        with self._entry_state_lock:
            self._accepting_entries = False
            self.state = ReconciliationState.BLOCKED
            if self._halt_generation != starting_halt_generation and self.last_error:
                return False, self.last_error
            self.last_error = reason
            return False, self.last_error

    def run_startup_reconciliation(self) -> Tuple[bool, str]:
        """
        Executes fail-closed startup reconciliation before listener accepts live trades.
        """
        with self._reconcile_lock:
            logger.info("🔄 [RECONCILIATION] Starting broker-authoritative startup reconciliation...")
            with self._entry_state_lock:
                starting_halt_generation = self._halt_generation
                self.state = ReconciliationState.RECONCILING
                self._accepting_entries = False
            self.last_historical_reconciled_ids = []
            self._in_startup_reconciliation_pass = True
            self._active_pass_holdings = None
            self._active_pass_forever_orders = None
            from src.broker.read_governor import RECONCILIATION_PACING
            books_token = GATE_BOOKS.set({"verified": {}, "errors": {}, "share": False})
            pacing_token = RECONCILIATION_PACING.set(True)
            try:
                result = self._run_startup_reconciliation_inner(starting_halt_generation)
                books = GATE_BOOKS.get()
                if books.get("repeat_after_readback"):
                    # Exactly one independent pass after the recovery writes and dual-store readback.
                    books.clear()
                    books.update(verified={}, errors={}, share=False)
                    self._active_pass_holdings = self._active_pass_forever_orders = None
                    result = self._run_startup_reconciliation_inner(starting_halt_generation)
                if (result[0] and self.watcher is not None
                        and getattr(self.watcher, "_supervision_read_complete", False) is True):
                    try:
                        # Cache only real historical SELL rows after the entire
                        # gate and durable watcher readback succeeded. Never
                        # persist them as a reusable authorization across restarts.
                        self.watcher._settled_owner_session = books.get("settled_session_history", {})
                        self.watcher.mark_completed_startup_supervision()
                    except (AttributeError, TypeError, ValueError):
                        pass  # Scheduling optimization only; never changes gate
                return result
            finally:
                GATE_BOOKS.reset(books_token)
                RECONCILIATION_PACING.reset(pacing_token)
                self._in_startup_reconciliation_pass = False
                self._active_pass_holdings = None
                self._active_pass_forever_orders = None

    def _run_startup_reconciliation_inner(self, starting_halt_generation: int) -> Tuple[bool, str]:

        # 0. Repair any interrupted SQLite fill/order state before querying broker (H09)
        if self.db and hasattr(self.db, "repair_interrupted_fill_states"):
            try:
                self.db.repair_interrupted_fill_states()
            except Exception as rep_exc:
                self.state = ReconciliationState.BLOCKED
                self.last_error = f"Failed to repair interrupted SQLite fill state: {rep_exc}"
                logger.critical(f"[RECONCILIATION] {self.last_error}")
                return False, self.last_error

        # H09 post-commit crash window: fill journal may have committed just
        # before the process died, leaving watcher/lifecycle unpersisted.
        try:
            self._restore_committed_historical_watcher_records()
        except Exception as restore_exc:
            self.state = ReconciliationState.BLOCKED
            self.last_error = f"Historical watcher restoration failed: {restore_exc}"
            logger.critical("[RECONCILIATION] %s", self.last_error)
            return False, self.last_error

        # 1. Check emergency stop first (H13: allow historical read-only recovery first if intents pending,
        #    but NEVER open the entry gate when Emergency STOP is active!)
        stop_active_at_start = bool(self.stop_manager.is_stopped())

        # The reconciliation context selects the funds admission tier, including on auth retry.
        try:
            ok, avail, msg = self.broker.get_fund_limits()
            if not ok:
                self.state = ReconciliationState.BLOCKED
                self.last_error = f"Broker funds check failed: {msg}"
                logger.critical(f"[RECONCILIATION] {self.last_error}")
                return False, self.last_error
        except Exception as e:
            self.state = ReconciliationState.BLOCKED
            self.last_error = f"Broker connection exception: {e}"
            logger.critical(f"[RECONCILIATION] {self.last_error}")
            return False, self.last_error

        # Verify token identity before broker rows from this pass can enter the journal.
        cfg = getattr(self.broker, "cfg", None)
        if getattr(cfg, "trading_mode", None) == "LIVE":
            expected = str(getattr(cfg, "dhan_client_id", "") or "").strip()
            try:
                account = self.broker.get_authenticated_profile_id(allow_refresh=False)
            except Exception:
                account = None
            if not expected or account != expected or str(getattr(self.db, "account_id", "") or "") != expected:
                return self._fail_reconciliation_locked("Dhan profile or journal account unverified", starting_halt_generation)
            GATE_BOOKS.get()["account"] = account

        # 3. Query broker trade book and positions (Safety Correction C.A: fail closed on read error/malformed)
        trade_book = []
        if hasattr(self.broker, "get_trade_book"):
            ok_tb, trade_book, tb_msg = self._read_required_broker_collection("get_trade_book", "trade_book")
            if not ok_tb:
                self.state = ReconciliationState.BLOCKED
                self.last_error = tb_msg
                logger.critical(f"[RECONCILIATION] {self.last_error}")
                return False, self.last_error

            expected_tb_acct = str(
                getattr(getattr(self.broker, "cfg", None), "dhan_client_id", "")
                or getattr(self.db, "account_id", "")
                or ""
            ).strip()
            for trade in trade_book:
                if not isinstance(trade, dict):
                    return self._fail_reconciliation_locked("Malformed non-dict record in trade_book", starting_halt_generation)
                tr_acct = str(trade.get("dhanClientId") or "").strip()
                if expected_tb_acct and tr_acct and tr_acct != expected_tb_acct:
                    return self._fail_reconciliation_locked(
                        f"Tradebook account mismatch: expected {expected_tb_acct!r}, got {tr_acct!r}",
                        starting_halt_generation,
                    )
                if not trade.get("orderId"):
                    return self._fail_reconciliation_locked("Missing orderId in current-day trade_book", starting_halt_generation)
                if hasattr(self.db, "record_fill"):
                    raw_etid = trade.get("exchangeTradeId")
                    etid_str = str(raw_etid).strip() if not isinstance(raw_etid, bool) else ""
                    if (
                        not etid_str
                        or etid_str.lower() in ("none", "null", "na", "nan", "inf", "infinity")
                        or re.fullmatch(r"[+-]?0+(?:\.0+)?", etid_str)
                        or any(m in etid_str for m in ("-TRD-", "-FILL-", "-RECON-"))
                    ):
                        return self._fail_reconciliation_locked(
                            f"Invalid or zero exchangeTradeId ({etid_str!r}) in current-day trade_book for order {trade.get('orderId')}",
                            starting_halt_generation,
                        )
                    try:
                        side = str(trade.get("transactionType") or "").strip().upper()
                        if side not in ("BUY", "SELL"):
                            raise ValueError("Missing or invalid executed trade side")
                        raw_qty = trade.get("tradedQuantity")
                        if isinstance(raw_qty, bool) or not re.fullmatch(r"[+]?[0-9]+", str(raw_qty)):
                            raise ValueError("invalid integer tradedQuantity")
                        t_qty = int(raw_qty)
                        if isinstance(trade.get("tradedPrice"), bool):
                            raise ValueError("boolean tradedPrice")
                        t_price = float(trade.get("tradedPrice") or 0.0)
                        if t_qty <= 0 or not math.isfinite(t_price) or t_price <= 0.0:
                            raise ValueError(f"invalid quantity/price ({t_qty}, {t_price})")
                        recorded = self.db.record_fill(
                            broker_order_id=str(trade["orderId"]),
                            exchange_trade_id=etid_str,
                            symbol=str(trade.get("tradingSymbol") or trade.get("customSymbol") or ""),
                            traded_price=t_price,
                            traded_quantity=t_qty,
                            traded_at=_exchange_time(trade["exchangeTime"]) if trade.get("exchangeTime") else None,
                            transaction_type=side,
                            security_id=str(trade.get("securityId") or ""),
                            exchange_segment=str(trade.get("exchangeSegment") or ""),
                            product_type=str(trade.get("productType") or ""),
                            is_verified_trade=True,
                        )
                        if recorded is False:
                            # False can mean a harmless identical replay OR a
                            # refused persistence. Read back the exact row;
                            # never infer success from the boolean alone.
                            lookup = getattr(self.db, "get_fill_by_exchange_trade_id", None)
                            persisted = lookup(etid_str) if callable(lookup) else None
                            if not isinstance(persisted, dict):
                                raise ValueError("Verified exchange fill not persisted")
                            if (str(persisted.get("broker_order_id") or "").strip() != str(trade["orderId"]).strip()
                                    or str(persisted.get("transaction_type") or "").strip().upper() != side
                                    or persisted.get("is_verified_trade") not in (True, 1)
                                    or int(persisted.get("traded_quantity") or 0) != t_qty
                                    or not math.isfinite(float(persisted.get("traded_price") or 0))
                                    or abs(float(persisted.get("traded_price") or 0) - t_price) >= 1e-6
                                    or any(
                                        str(persisted.get(k) or "").strip().upper() != str(trade.get(bk) or "").strip().upper()
                                        for k, bk in (("security_id", "securityId"),
                                                      ("exchange_segment", "exchangeSegment"),
                                                      ("product_type", "productType"))
                                        if str(persisted.get(k) or "").strip() and str(trade.get(bk) or "").strip()
                                    )):
                                raise ValueError("Replayed exchange fill conflicts with persisted broker evidence")
                    except Exception as fill_exc:
                        # P1: Never silently swallow fill persistence failures!
                        self.state = ReconciliationState.BLOCKED
                        self.last_error = f"Failed to persist broker trade fill for order {trade.get('orderId')}: {fill_exc}"
                        logger.critical(f"[RECONCILIATION] {self.last_error}")
                        if hasattr(self.db, "record_system_event"):
                            try:
                                self.db.record_system_event("FILL_PERSISTENCE_ERROR", self.last_error)
                            except Exception:
                                pass
                        return False, self.last_error

        positions: List[Dict[str, Any]] = []
        if hasattr(self.broker, "get_positions"):
            ok_pos, pos_list, pos_msg = self._read_required_broker_collection("get_positions", "positions")
            if not ok_pos:
                self.state = ReconciliationState.BLOCKED
                self.last_error = pos_msg
                logger.critical(f"[RECONCILIATION] {self.last_error}")
                return False, self.last_error
            positions = pos_list

        # 4. Reconcile all non-terminal intents from journal (current-day book first, then bounded historical fallback)
        try:
            if hasattr(self.db, "get_non_terminal_intents"):
                pending_intents = self.db.get_non_terminal_intents()
            else:
                pending_intents = self.db.get_unknown_intents()

            unresolved_intents: List[str] = []
            needs_historical_fallback: List[Dict[str, Any]] = []
            if pending_intents:
                logger.warning(f"[RECONCILIATION] Found {len(pending_intents)} pending intent(s) to reconcile.")
                order_book: List[Dict[str, Any]] = []
                if hasattr(self.broker, "get_order_book"):
                    ok_ob, ob_list, _ = self._read_required_broker_collection("get_order_book", "order_book")
                    if ok_ob:
                        order_book = ob_list

                for intent in pending_intents:
                    corr_id = intent["correlation_id"]
                    broker_oid = intent.get("broker_order_id")
                    st = self._lookup_intent_at_broker(corr_id, broker_oid, order_book, intent=intent)

                    if isinstance(st, dict) and st.get("orderId"):
                        order_status = str(st.get("orderStatus", "PENDING")).upper()
                        resolved_broker_id = str(st.get("orderId"))
                        filled_qty = int(st.get("filledQty") or 0)
                        existing_in_watcher = (
                            hasattr(self.watcher, "pending")
                            and isinstance(self.watcher.pending, dict)
                            and resolved_broker_id in self.watcher.pending
                        )
                        if order_status not in ("CANCELLED", "REJECTED", "EXPIRED") or filled_qty > 0 or existing_in_watcher:
                            self._track_or_merge_intent_in_watcher(intent, resolved_broker_id, st)
                        self.db.update_order_intent(corr_id, state=order_status, broker_order_id=resolved_broker_id)
                        logger.info(f"[RECONCILIATION] Resolved intent {corr_id} -> {order_status} (Broker ID: {resolved_broker_id})")
                    else:
                        needs_historical_fallback.append(intent)

                if needs_historical_fallback:
                    _, hist_unres_reasons, hist_fatal_err = self._reconcile_unresolved_intents_via_historical_trades(
                        needs_historical_fallback
                    )
                    if hist_fatal_err:
                        self.state = ReconciliationState.BLOCKED
                        self.last_error = hist_fatal_err
                        self.unresolved_count = len(needs_historical_fallback)
                        logger.critical(f"[RECONCILIATION] {self.last_error}")
                        return False, self.last_error
                    for reason_str in hist_unres_reasons:
                        unresolved_intents.append(reason_str)
                        logger.warning(f"[RECONCILIATION] {reason_str}")

                self.unresolved_count = len(unresolved_intents)
                if unresolved_intents:
                    self.state = ReconciliationState.BLOCKED
                    self.last_error = (
                        f"Unresolved order intent(s) present: {len(unresolved_intents)} unverified order(s) require broker reconciliation "
                        f"({'; '.join(unresolved_intents)})"
                    )
                    logger.critical(f"[RECONCILIATION] {self.last_error}")
                    return False, self.last_error
            else:
                self.unresolved_count = 0
        except Exception as e:
            self.state = ReconciliationState.BLOCKED
            self.last_error = f"Journal intent reconciliation exception: {e}"
            logger.critical(f"[RECONCILIATION] {self.last_error}")
            return False, self.last_error

        # H13: If Emergency STOP is active, read-only historical fill recovery above was permitted,
        #      but the new-entry gate MUST remain BLOCKED!
        if stop_active_at_start or self.stop_manager.is_stopped():
            self.state = ReconciliationState.BLOCKED
            self.last_error = "Durable EMERGENCY STOP is active"
            logger.warning(f"[RECONCILIATION] {self.last_error}. Remaining in fail-closed state.")
            return False, self.last_error

        # A broker-verified SELL is allocated before owner-lot/watch checks.
        # Any persisted change requires a fresh, independent whole-gate pass.
        try:
            linked, link_msg = reconcile_verified_exits(
                broker=self.broker, db=self.db, watcher=self.watcher,
                trade_book=trade_book, positions=positions, initial_holdings=self._active_pass_holdings,
                read_required=self._read_required_broker_collection,
            )
        except ReconciliationEvidenceError as exc:
            return self._fail_reconciliation_locked(
                f"BUY/SELL reconciliation evidence blocked: {exc}", starting_halt_generation,
            )
        except Exception as exc:
            logger.exception("[RECONCILIATION] Verified SELL allocation failed")
            return self._fail_reconciliation_locked(
                f"BUY/SELL reconciliation error: {type(exc).__name__}", starting_halt_generation,
            )
        if linked:
            GATE_BOOKS.get()["repeat_after_readback"] = True
            return self._fail_reconciliation_locked(link_msg, starting_halt_generation)

        # This earlier book is reusable only before the watcher runs.
        pre_watcher_holdings = self._active_pass_holdings
        pre_watcher_forever = self._active_pass_forever_orders
        # Broker mutations during watcher reconciliation invalidate earlier proof snapshots.
        self._active_pass_holdings = None
        self._active_pass_forever_orders = None
        books = GATE_BOOKS.get()
        if books is not None:
            try:
                prepare_owner_lots(self.broker, self.db, books, positions, trade_book, time.time(),
                                   pre_watcher_holdings, pre_watcher_forever)
                prepare_protected_prior_day_buy_history(
                    self.broker, self.db, books, positions, trade_book, time.time()
                )
            except Exception as exc:
                return self._fail_reconciliation_locked(
                    str(exc) if isinstance(exc, ValueError) else f"Owner-lot evidence unavailable ({type(exc).__name__})", starting_halt_generation)
        if books is not None and books.get("verified") and not pending_intents:
            books.update(share=True, get_trade_book=trade_book, get_positions=positions)
        # 5. Check existing pending protection orders in watcher
        if self.watcher and hasattr(self.watcher, "check_once"):
            try:
                self.watcher.check_once()
            except Exception as e:
                self.state = ReconciliationState.BLOCKED
                self.last_error = f"Watcher reconciliation pass failed: {e}"
                logger.critical(f"[RECONCILIATION] {self.last_error}")
                return False, self.last_error

        if books is not None and books["share"]:
            self._active_pass_holdings = books.get("shared_holdings")
            self._active_pass_forever_orders = books.get("shared_forever")
        if books is not None and books["errors"]:
            oid, reason = next(iter(books["errors"].items()))
            return self._fail_reconciliation_locked(f"Owner holding {oid}: {reason}", starting_halt_generation)

        # Broker proof verifies holdings and executions. Acknowledged parents
        # must also have a durable watcher record free of unresolved risks.
        if books is not None and books["verified"]:
            try:
                pending, terminal = self.db.load_watcher_state()
                for oid, (account, security, quantity) in books["verified"].items():
                    record = terminal.get(oid)
                    if (oid in pending or not isinstance(record, dict)
                            or record.get("order_id") != oid
                            or record.get("security_id") != security
                            or record.get("account_id") not in (None, "", account)
                            or (self.db.account_id and self.db.account_id != account)
                            or type(record.get("confirmed_position_open_qty")) is not int
                            or record["confirmed_position_open_qty"] != quantity
                            or record != self.watcher.terminal_orders.get(oid)):
                        return self._fail_reconciliation_locked(
                            f"Owner lot {oid}: durable watcher parent missing or ambiguous",
                            starting_halt_generation,
                        )
                    risks = legacy_risks(record)
                    if risks:
                        return self._fail_reconciliation_locked(
                            f"Owner lot {oid}: unresolved watcher risk ({', '.join(risks)})",
                            starting_halt_generation,
                        )
            except (AttributeError, OSError, TypeError, ValueError, sqlite3.Error):
                return self._fail_reconciliation_locked(
                    "Owner lot watcher readback unavailable", starting_halt_generation,
                )

        # 6a. Verify all open intraday broker positions are covered by active broker protection (Safety Correction C.B & CV13-05)
        used_forever = {}
        coverage_positions = []
        for position in positions:
            if (isinstance(position, dict) and position.get("productType") in ("CNC", "MTF")
                    and re.fullmatch(r"-[1-9][0-9]*", str(position.get("netQty")))
                    and books.get("account")):
                if self._active_pass_holdings is None:
                    ok, rows, reason = self._read_required_broker_collection("get_holdings", "holdings")
                    if not ok:
                        return self._fail_reconciliation_locked(reason, starting_halt_generation)
                    self._active_pass_holdings = rows
                try:
                    contract = (str(position.get("securityId") or "").strip(),
                                str(position.get("exchangeSegment") or "").strip().upper(),
                                str(position.get("productType") or "").strip().upper())
                    open_rows = [
                        row for row in self.db.get_open_positions_lifecycle()
                        if (str(row.get("security_id") or "").strip(),
                            str(row.get("exchange_segment") or "").strip().upper(),
                            str(row.get("product_type") or "").strip().upper()) == contract
                    ]
                    # Existing single-parent signed delivery checks remain
                    # unchanged. For two acknowledged surviving old lots after
                    # a different sibling's OCO exit, also require the strict
                    # shared journal/closed-child proof.
                    owner_survivors = [
                        row for row in open_rows
                        if str(row.get("position_state") or "").upper() in (
                            "UNPROTECTED_MANUAL_RISK", "RECONCILIATION_REQUIRED"
                        ) and int(row.get("protected_qty") or 0) == 0
                    ]
                    signed_session = None
                    if owner_survivors:
                        from src.engine.signed_cnc_delivery import verify_signed_cnc_delivery_quantity, signed_delivery_session_date
                        from src.engine.signed_delivery_live_evidence import attest_signed_holdings
                        holdings_account = attest_signed_holdings(
                            self.broker, self._active_pass_holdings, books["account"],
                            books.setdefault("signed_holdings_provenance", {}),
                        )
                        expected = sum(int(row.get("confirmed_open_qty") or 0) for row in open_rows)
                        verify_signed_cnc_delivery_quantity(
                            db=self.db, positions=positions,
                            holdings=self._active_pass_holdings, trade_book=trade_book,
                            account=books["account"], security=contract[0],
                            segment=contract[1], product=contract[2],
                            expected_open_qty=expected, now=time.time(),
                            holdings_profile_account=holdings_account,
                        )
                        signed_session = signed_delivery_session_date(
                            trade_book=trade_book, account=books["account"], security=contract[0],
                            segment=contract[1], product=contract[2], now=time.time(),
                        )
                    flat = verified_flat_delivery_day(
                        position, positions, self._active_pass_holdings,
                        trade_book, self.db, books["account"],
                        self._read_required_broker_collection, session_date=signed_session,
                    )
                except (ValueError, TypeError, KeyError, sqlite3.Error):
                    flat = False
                if flat:
                    continue
            coverage_positions.append(position)
        pos_ok, pos_msg = self._verify_open_positions_protected(coverage_positions, used_forever)
        if not pos_ok:
            self.state = ReconciliationState.BLOCKED
            self.last_error = pos_msg
            logger.critical(f"[RECONCILIATION] {self.last_error}")
            return False, self.last_error

        # 6b. Verify all bot-owned settled CNC/MTF holdings have active Forever OCO protection or audited manual-risk acknowledgement (H08 & H16)
        hld_ok, hld_msg = self._verify_bot_owned_holdings_protected(positions, trade_book, used_forever)
        if not hld_ok:
            self.state = ReconciliationState.BLOCKED
            self.last_error = hld_msg
            logger.critical(f"[RECONCILIATION] {self.last_error}")
            return False, self.last_error

        # 7. Verify no UNPROTECTED fills or unresolved protection attempts remain in journal
        if hasattr(self.db, "get_unprotected_orders"):
            unprot = self.db.get_unprotected_orders()
            if unprot:
                self.state = ReconciliationState.BLOCKED
                self.last_error = f"Unprotected filled position(s) present: {len(unprot)} order(s) lack active broker SL/Target"
                logger.critical(f"[RECONCILIATION] {self.last_error}")
                return False, self.last_error

        if hasattr(self.db, "get_unresolved_protection_attempts"):
            unres_att = self.db.get_unresolved_protection_attempts()
            if unres_att:
                self.state = ReconciliationState.BLOCKED
                self.last_error = f"Unresolved protection attempt(s) present: {len(unres_att)} attempt(s) awaiting broker verification"
                logger.critical(f"[RECONCILIATION] {self.last_error}")
                return False, self.last_error

        # 8. Invariant check passed -> open the gate
        # C12: Acquire unified broker evidence OUTSIDE self._entry_state_lock (zero lock-reentry deadlock!)
        _unified_precheck_ok = True
        _unified_precheck_msg = ""
        if getattr(self, "_require_unified_verdict", False) and not (books is not None and books.get("recovered")):
            _unified_precheck_ok, _unified_precheck_msg = self.run_unified_startup_verification()
            if not _unified_precheck_ok:
                return False, f"Unified startup verification blocked entry admission: {_unified_precheck_msg}"

        with self._entry_state_lock:
            if self._halt_generation != starting_halt_generation or self.stop_manager.is_stopped():
                self._accepting_entries = False
                self.state = ReconciliationState.BLOCKED
                self.last_error = self.last_error or "Safety halt occurred during reconciliation"
                return False, self.last_error
            if books is not None and books.get("recovered"):
                books["repeat_after_readback"] = True
                self.state = ReconciliationState.BLOCKED
                self.last_error = "Recovered owner lots persisted; independent verification pending"
                return False, self.last_error
            self._accepting_entries = True
            self.state = ReconciliationState.HEALTHY
            self.last_reconciled_at = time.time()
            self.last_error = ""
        logger.info("✅ [RECONCILIATION] Invariant checks passed! Gate opened: ACCEPTING_NEW_ENTRIES=True.")
        # Notification-only: a subsequent broker-verified HEALTHY gate can close
        # an earlier 17:00 auth incident even when recovery used the startup
        # path instead of the background recheck path. Durable dedup guarantees
        # one card per account/day; failures here cannot change gate outcomes.
        try:
            from src.notifier.health_recovery import queue_verified_dhan_recovery
            queue_verified_dhan_recovery(self)
        except Exception:
            logger.exception("Unable to queue verified Dhan recovery notification")
        return True, "Reconciliation successful, system healthy and accepting new trades."

    def recheck_and_recover_if_verified(self) -> Tuple[bool, str]:
        """
        Section 3.7: Bounded, serialized runtime recheck so the reconciliation gate can recover
        and emit a deduplicated transition alert once broker status and journal persistence are verified,
        without requiring repeated manual service restarts.
        """
        prev_state = self.state
        ok, msg = self.run_startup_reconciliation()
        new_state = self.state
        if prev_state != new_state and self.db and hasattr(self.db, "record_system_event"):
            ev_type = "RECONCILIATION_GATE_RECOVERED" if ok else "RECONCILIATION_GATE_BLOCKED"
            try:
                self.db.record_system_event(ev_type, f"Reconciliation gate transitioned {prev_state.value} -> {new_state.value}: {msg}")
            except Exception:
                pass
        return ok, msg
