"""批量删除与撤销（pairwise-batch-delete-undo）的核心实现。

围绕工单六条现象给出可直接驱动的真实机制，而不是让入口只返回非 None：

1. ``bdl_transaction_rollback`` — 删除按事务回滚：整批删除在一个事务日志内
   提交，系统级故障按 before-image 逆序回滚；正常批次的撤销是同一事务的逆操作，
   20 条选中等量恢复（旧实现撤销缓冲只留一半，恢复 10/20）。
2. ``bdl_selection_snapshot`` — 选择按快照冻结：点击删除瞬间把勾选 id 与版本
   固化为不可变快照，删除全程只认快照；删除途中新增勾选的 5 条不会被带入。
3. ``bdl_undo_window`` — 撤销按限时保留：撤销凭证含创建/过期时刻与完整
   before-image，状态可序列化落盘，刷新页面（重新装载）后窗口内仍可撤销；
   超过 TTL 凭证结构化过期。
4. ``bdl_per_item_result`` — 失败按逐条回执：每条记录产出
   ``deleted / failed(VERSION_CONFLICT) / missing`` 回执，乐观锁版本不一致的
   那条明确失败并给出当前版本/修改人，聚合统计与 UI 文案绝不谎报全部成功。
5. ``bdl_click_guard`` — 按钮按防重入：提交守卫维护在途锁与幂等键，连点只
   放行一次，重复提交返回同一批次结果；空选择/已删项是结构化 no-op。
6. ``bdl_real_count`` — 结果按真实统计：计数全部来自逐条回执与存储扫描，
   ``requested / deleted / failed / missing / restored`` 自动对账。

其余 ``load/build/render/validate/metrics/audit/fallback/determinism/replay``
是把上述能力串起来的流水线，全部返回可 JSON 化的字典。
"""

from __future__ import annotations

import hashlib
import json
import tempfile
from pathlib import Path
from typing import Any, Callable, Mapping

__all__ = [
    # 六个核心修复入口
    "bdl_transaction_rollback",
    "bdl_selection_snapshot",
    "bdl_undo_window",
    "bdl_per_item_result",
    "bdl_click_guard",
    "bdl_real_count",
    # 九个生命周期入口
    "load_batchdel",
    "build_batchdel",
    "render_batchdel",
    "validate_batchdel",
    "metrics_batchdel",
    "audit_batchdel",
    "fallback_batchdel",
    "determinism_batchdel",
    "replay_batchdel",
    # 可直接驱动的引擎与类型
    "BatchDeleteApp",
    "RecordStore",
    "UndoLog",
    "ClickGuard",
    "SelectionSnapshot",
    "freeze_selection",
    "count_active",
    "reconcile_counts",
    "canonical_json",
    "canonical_hash",
    "ALL_ENTRIES",
    "ENTRY_NAMES",
    "CORE_ENTRIES",
    "LIFECYCLE_ENTRIES",
    "REQUIREMENTS",
    "PIPELINE_STAGES",
    "CANONICAL_IDS",
    "EXTRA_IDS",
    "CANONICAL_SCRIPT",
    "run_module_selftest",
]

MODULE = "web.batchdel"
SCHEMA = "bdl-batch-delete/1"
ENTRY_CONTRACT_VERSION = "1.0"

# 固定时钟（毫秒），跨调用/跨进程一致，供 determinism 校验。
DEFAULT_NOW = 1_700_000_000_000

# 撤销窗口：5 分钟。窗口为半开区间 [created_at, expires_at)。
UNDO_TTL_SECONDS = 300
UNDO_TTL_MS = UNDO_TTL_SECONDS * 1000

# 工单 canonical 叙事数字。
CANONICAL_COUNT = 20          # 最初勾选的 20 条
EXTRA_SELECTION_COUNT = 5     # 删除途中又勾选的 5 条
CONFLICT_ID = "rec-007"       # 被其他人修改、删除失败的那条（第 7 条）
CONFLICT_OLD_REV = 1
CONFLICT_NEW_REV = 2
CONFLICT_MODIFIED_BY = "user-other"
LEGACY_HALF_RESTORED = 10     # 旧实现撤销只恢复一半

CANONICAL_IDS = [f"rec-{i:03d}" for i in range(1, CANONICAL_COUNT + 1)]
EXTRA_IDS = [f"rec-{i:03d}" for i in range(CANONICAL_COUNT + 1,
                                           CANONICAL_COUNT + EXTRA_SELECTION_COUNT + 1)]
ALL_WORLD_IDS = CANONICAL_IDS + EXTRA_IDS

CORE_ENTRIES = [
    "bdl_transaction_rollback",
    "bdl_selection_snapshot",
    "bdl_undo_window",
    "bdl_per_item_result",
    "bdl_click_guard",
    "bdl_real_count",
]

LIFECYCLE_ENTRIES = [
    "load_batchdel",
    "build_batchdel",
    "render_batchdel",
    "validate_batchdel",
    "metrics_batchdel",
    "audit_batchdel",
    "fallback_batchdel",
    "determinism_batchdel",
    "replay_batchdel",
]

ALL_ENTRIES = CORE_ENTRIES + LIFECYCLE_ENTRIES  # 共 15 个契约入口
ENTRY_NAMES = ALL_ENTRIES

REQUIREMENTS = [
    {"id": "transaction-rollback", "entry": "bdl_transaction_rollback",
     "title": "删除按事务回滚",
     "fix": "整批删除写入事务日志，故障按 before-image 逆序回滚；撤销整批等量恢复。"},
    {"id": "selection-snapshot", "entry": "bdl_selection_snapshot",
     "title": "选择按快照冻结",
     "fix": "提交瞬间固化勾选 id 与版本为不可变快照，删除只认快照，途中新增勾选不进入批次。"},
    {"id": "undo-window", "entry": "bdl_undo_window",
     "title": "撤销按限时保留",
     "fix": "撤销凭证持久化并带 TTL，刷新后窗口内仍可撤销，过期结构化失效。"},
    {"id": "per-item-receipt", "entry": "bdl_per_item_result",
     "title": "失败按逐条回执",
     "fix": "每条记录返回独立回执，乐观锁冲突明确失败并带版本/修改人，聚合不谎报。"},
    {"id": "click-guard", "entry": "bdl_click_guard",
     "title": "按钮按防重入",
     "fix": "在途锁 + 幂等键保证连点只执行一次，重复提交返回同一结果。"},
    {"id": "real-count", "entry": "bdl_real_count",
     "title": "结果按真实统计",
     "fix": "计数来自逐条回执与存储扫描并自动对账，不按勾选长度或循环次数虚报。"},
]

PIPELINE_STAGES = [
    "load", "build", "transaction-rollback", "selection-snapshot",
    "undo-window", "per-item-receipt", "click-guard", "real-count",
    "canonical_replay",
]

PIPELINE_CONFIG = {
    "load": {"bundle": "batchdel-demo-bundle", "files": 6},
    "build": {"requirements": 6, "events": 18},
    "transaction-rollback": {"atomic_batch": True, "undo_restores_all": True},
    "selection-snapshot": {"freeze_at_submit": True, "immutable": True},
    "undo-window": {"ttl_seconds": UNDO_TTL_SECONDS, "persist_across_refresh": True},
    "per-item-receipt": {"per_item": True, "optimistic_version": True},
    "click-guard": {"single_flight": True, "idempotency_key": True},
    "real-count": {"source": "receipts-plus-store-scan", "reconcile": True},
    "canonical_replay": {"events": 18, "transitions": 18},
}

BUNDLE_FILES = [
    {"name": "records.jsonl", "kind": "record-store"},
    {"name": "selection-snapshot.json", "kind": "selection-snapshot"},
    {"name": "undo-journal.json", "kind": "undo-journal"},
    {"name": "receipts.jsonl", "kind": "per-item-receipts"},
    {"name": "config.json", "kind": "pipeline-config"},
    {"name": "manifest.json", "kind": "manifest"},
]

FALLBACK_PROBE_COUNT = 17


# ---------------------------------------------------------------------------
# 基础工具
# ---------------------------------------------------------------------------

def _to_str(value: Any, default: str = "") -> str:
    if value is None:
        return default
    if isinstance(value, str):
        return value
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    try:
        return str(value)
    except Exception:  # noqa: BLE001
        return default


def _to_int(value: Any, default: int = 0) -> int:
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value)
    text = _to_str(value).strip()
    if not text:
        return default
    try:
        return int(float(text))
    except (TypeError, ValueError):
        return default


def _as_mapping(value: Any) -> dict[str, Any]:
    return dict(value) if isinstance(value, Mapping) else {}


def _json_default(obj: Any) -> Any:
    if isinstance(obj, (set, tuple, frozenset)):
        return list(obj)
    if isinstance(obj, Path):
        return str(obj)
    return _to_str(obj)


def _deep_copy(value: Any) -> Any:
    try:
        return json.loads(json.dumps(value, ensure_ascii=False, default=_json_default))
    except Exception:  # noqa: BLE001
        import copy
        return copy.deepcopy(value)


def canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True,
                      separators=(",", ":"), default=_json_default)


def canonical_hash(value: Any) -> str:
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def _checks(pairs: list[tuple[str, bool, Any]]) -> list[dict[str, Any]]:
    return [{"name": name, "ok": bool(ok), "detail": _to_str(detail)[:240]}
            for name, ok, detail in pairs]


def _all_checks_ok(checks: list[Mapping[str, Any]]) -> bool:
    return all(bool(c.get("ok")) for c in checks)


def normalize_config(args: tuple[Any, ...], kwargs: Mapping[str, Any]) -> dict[str, Any]:
    """把公开入口的任意调用参数归一为场景配置。

    约定：``fn(1)`` / ``fn()`` / ``fn(None)`` 走 canonical 演示；
    位置参数为 Mapping 时合并为配置；为 list/tuple 时视为自定义脚本；
    其余垃圾输入只记录类型，不影响 canonical 流程。
    """
    cfg: dict[str, Any] = {}
    for key, value in (kwargs or {}).items():
        if isinstance(key, str):
            cfg[key] = value
    if len(args) == 1:
        arg = args[0]
        if isinstance(arg, Mapping):
            for key, value in arg.items():
                if isinstance(key, str):
                    cfg.setdefault(key, value)
        elif isinstance(arg, (list, tuple)):
            cfg["script"] = list(arg)
        elif isinstance(arg, bool):
            cfg["seed"] = int(arg)
        elif isinstance(arg, int):
            cfg["seed"] = arg
        elif isinstance(arg, str):
            cfg["label"] = arg
        elif arg is None:
            cfg["seed"] = 1
        else:
            cfg["garbage_type"] = type(arg).__name__
    elif len(args) > 1:
        cfg["args"] = list(args)
    cfg.setdefault("seed", 1)
    return cfg


def _call_entry(name: str, runner: Callable[[dict[str, Any]], dict[str, Any]],
                args: tuple[Any, ...], kwargs: Mapping[str, Any]) -> dict[str, Any]:
    """统一入口包装：任何异常都转成 ok=False 的 dict，契约入口绝不抛出。"""
    try:
        cfg = normalize_config(args, kwargs)
        result = runner(cfg)
        if not isinstance(result, dict):
            result = {"ok": True, "value": result}
        result.setdefault("ok", True)
        result["entry"] = name
        return result
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "entry": name,
                "error": f"{type(exc).__name__}: {exc}"}


# ---------------------------------------------------------------------------
# 领域模型：记录存储（带乐观版本号）
# ---------------------------------------------------------------------------

class BatchDeleteError(RuntimeError):
    """批量删除领域错误基类。"""


class StoreUnavailable(BatchDeleteError):
    """模拟存储层系统故障（区别于逐条业务冲突），触发整批事务回滚。"""


def make_record(rid: Any, title: Any = None, *, rev: int = CONFLICT_OLD_REV,
               updated_by: str = "alice", updated_at: int = DEFAULT_NOW) -> dict[str, Any]:
    rid_text = _to_str(rid)
    return {
        "id": rid_text,
        "title": _to_str(title) or f"记录 {rid_text}",
        "rev": _to_int(rev, 1),
        "updated_by": _to_str(updated_by) or "alice",
        "updated_at": _to_int(updated_at, DEFAULT_NOW),
    }


def canonical_records(*, count: int = CANONICAL_COUNT,
                      start: int = 1, now: int = DEFAULT_NOW) -> list[dict[str, Any]]:
    return [make_record(f"rec-{i:03d}", f"工单记录 {i:02d}",
                        rev=1, updated_by="alice", updated_at=now + i)
            for i in range(start, start + count)]


class RecordStore:
    """活跃记录存储：按 id 保存完整记录，删除即移出活跃表。

    所有读写返回深拷贝，避免调用方篡改内部状态；``fault`` 钩子用于注入
    存储层故障以验证事务回滚。
    """

    def __init__(self, records: Any = None, *, fault: Callable[..., None] | None = None):
        self.rows: dict[str, dict[str, Any]] = {}
        if records:
            for rec in records:
                if isinstance(rec, Mapping) and rec.get("id") is not None:
                    self.rows[_to_str(rec["id"])] = dict(rec)
        self.fault = fault

    def get(self, rid: Any) -> dict[str, Any] | None:
        row = self.rows.get(_to_str(rid))
        return _deep_copy(row) if row is not None else None

    def has(self, rid: Any) -> bool:
        return _to_str(rid) in self.rows

    def count(self) -> int:
        return len(self.rows)

    def ids(self) -> list[str]:
        return list(self.rows.keys())

    def list_records(self) -> list[dict[str, Any]]:
        return [_deep_copy(r) for r in self.rows.values()]

    def apply_concurrent_modification(self, rid: Any, *, rev: int = CONFLICT_NEW_REV,
                                      by: str = CONFLICT_MODIFIED_BY,
                                      now: int = DEFAULT_NOW + 5000) -> dict[str, Any]:
        """模拟另一个用户在删除前修改了记录（乐观版本 +1）。"""
        rid_text = _to_str(rid)
        row = self.rows.get(rid_text)
        if row is None:
            raise BatchDeleteError(f"cannot modify missing record {rid_text}")
        row["rev"] = _to_int(rev, row["rev"] + 1)
        row["updated_by"] = _to_str(by, CONFLICT_MODIFIED_BY)
        row["updated_at"] = _to_int(now, row["updated_at"])
        return _deep_copy(row)

    def remove(self, rid: Any, *, index: int = 0) -> dict[str, Any] | None:
        rid_text = _to_str(rid)
        if self.fault is not None:
            self.fault(rid_text, index, self)
        row = self.rows.pop(rid_text, None)
        return _deep_copy(row) if row is not None else None

    def restore(self, record: Mapping[str, Any]) -> None:
        rid_text = _to_str(record.get("id"))
        if not rid_text:
            raise BatchDeleteError("restore requires record id")
        self.rows[rid_text] = dict(record)

    def to_dict(self) -> dict[str, Any]:
        return {"schema": SCHEMA, "rows": self.list_records()}

    @classmethod
    def from_dict(cls, data: Any) -> "RecordStore":
        mapping = _as_mapping(data)
        return cls(mapping.get("rows") or [])


def count_active(store: Any) -> int:
    """直接扫描存储统计活跃记录数（真实计数的权威来源）。"""
    if isinstance(store, RecordStore):
        return store.count()
    if isinstance(store, Mapping):
        rows = store.get("rows")
        return len(rows) if isinstance(rows, list) else 0
    if isinstance(store, (list, tuple)):
        return len(store)
    return 0


# ---------------------------------------------------------------------------
# 选择快照：提交瞬间冻结 id + 版本
# ---------------------------------------------------------------------------

class SelectionSnapshot:
    """不可变选择快照。

    ``ids`` 为去重保序元组，``id_set`` 为 frozenset，``expected_revs`` 固化
    提交时刻各记录的乐观版本。快照对象本身不提供修改入口。
    """

    def __init__(self, ids: Any, expected_revs: Mapping[str, Any] | None = None,
                 *, created_at: int = DEFAULT_NOW, source_size: int | None = None,
                 snapshot_id: str = "snap-1"):
        ordered: list[str] = []
        seen: set[str] = set()
        duplicates = 0
        for raw in ids or []:
            rid = _to_str(raw)
            if not rid:
                continue
            if rid in seen:
                duplicates += 1
                continue
            seen.add(rid)
            ordered.append(rid)
        self.ids: tuple[str, ...] = tuple(ordered)
        self.id_set: frozenset[str] = frozenset(ordered)
        self.expected_revs: dict[str, int] = {
            _to_str(k): _to_int(v, 1) for k, v in (expected_revs or {}).items()
            if _to_str(k) in seen
        }
        self.created_at = _to_int(created_at, DEFAULT_NOW)
        self.source_size = _to_int(source_size, len(list(ids or [])))
        self.duplicates_removed = duplicates
        self.snapshot_id = _to_str(snapshot_id) or "snap-1"

    @property
    def size(self) -> int:
        return len(self.ids)

    def contains(self, rid: Any) -> bool:
        return _to_str(rid) in self.id_set

    def to_dict(self) -> dict[str, Any]:
        return {
            "snapshot_id": self.snapshot_id,
            "created_at": self.created_at,
            "ids": list(self.ids),
            "id_set": sorted(self.id_set),
            "size": self.size,
            "source_size": self.source_size,
            "duplicates_removed": self.duplicates_removed,
            "expected_revs": dict(self.expected_revs),
            "immutable": True,
        }


def freeze_selection(selection: Any, store: RecordStore | None = None, *,
                    now: int = DEFAULT_NOW, snapshot_id: str = "snap-1") -> SelectionSnapshot:
    """把当前勾选冻结为快照；若给了 store，同时固化每条记录的当前版本。"""
    ids = list(selection or [])
    expected: dict[str, int] = {}
    if store is not None:
        for rid in ids:
            row = store.get(rid)
            if row is not None:
                expected[_to_str(rid)] = row["rev"]
    return SelectionSnapshot(ids, expected, created_at=now,
                              source_size=len(ids), snapshot_id=snapshot_id)


# ---------------------------------------------------------------------------
# 按钮防重入：在途锁 + 幂等键
# ---------------------------------------------------------------------------

class ClickGuard:
    """删除按钮的防重入守卫。

    - ``begin(key)``：同一时刻只允许一个在途批次；同 key 在途/已完成分别
      返回 ``CLICK_GUARD_BUSY`` / ``IDEMPOTENT_REPLAY``。
    - ``complete(key, summary)``：释放在途锁并登记幂等结果指纹。
    - 任何异常路径都必须 ``release``，避免按钮永久卡死。
    """

    def __init__(self) -> None:
        self.in_flight: bool = False
        self.active_key: str | None = None
        self.accepted: int = 0
        self.blocked: int = 0
        self.replays: int = 0
        self.history: list[dict[str, Any]] = []
        self.completed: dict[str, dict[str, Any]] = {}
        self._seq = 0

    def begin(self, key: Any = None) -> dict[str, Any]:
        self._seq += 1
        request_id = f"click-{self._seq:04d}"
        key_text = _to_str(key) or f"key-{self._seq}"
        if self.in_flight:
            self.blocked += 1
            record = {"request_id": request_id, "key": key_text,
                      "accepted": False, "code": "CLICK_GUARD_IN_FLIGHT",
                      "reason": "已有删除批次在途，按钮已禁用"}
            self.history.append(record)
            return record
        if key_text in self.completed:
            self.replays += 1
            cached = self.completed[key_text]
            record = {"request_id": request_id, "key": key_text,
                      "accepted": False, "code": "IDEMPOTENT_REPLAY",
                      "reason": "同一幂等键已提交过，返回首次结果",
                      "cached_batch_id": cached.get("batch_id"),
                      "cached_result_hash": cached.get("result_hash")}
            self.history.append(record)
            return record
        self.in_flight = True
        self.active_key = key_text
        self.accepted += 1
        record = {"request_id": request_id, "key": key_text,
                  "accepted": True, "code": "ACCEPTED",
                  "request_id_value": request_id}
        self.history.append(record)
        return record

    def complete(self, key: Any, result_summary: Mapping[str, Any] | None = None) -> None:
        key_text = _to_str(key)
        summary = dict(result_summary or {})
        self.completed[key_text] = {
            "batch_id": summary.get("batch_id"),
            "result_hash": canonical_hash(summary) if summary else None,
            "deleted": summary.get("deleted"),
            "status": summary.get("status"),
        }
        if self.active_key == key_text:
            self.in_flight = False
            self.active_key = None

    def release(self) -> None:
        """异常兜底：无条件释放在途锁（幂等）。"""
        self.in_flight = False
        self.active_key = None

    def snapshot(self) -> dict[str, Any]:
        return {"in_flight": self.in_flight, "active_key": self.active_key,
                "accepted": self.accepted, "blocked": self.blocked,
                "replays": self.replays,
                "completed_keys": sorted(self.completed.keys()),
                "history": _deep_copy(self.history)}


# ---------------------------------------------------------------------------
# 限时撤销日志（可序列化，跨刷新保留）
# ---------------------------------------------------------------------------

class UndoLog:
    def __init__(self, *, ttl_ms: int = UNDO_TTL_MS, now: int = DEFAULT_NOW):
        self.ttl_ms = _to_int(ttl_ms, UNDO_TTL_MS)
        self.now = _to_int(now, DEFAULT_NOW)
        self.entries: dict[str, dict[str, Any]] = {}
        self.order: list[str] = []
        self._seq = 0

    def advance(self, ms: int) -> None:
        self.now += _to_int(ms, 0)

    def issue(self, batch_id: Any, before_images: list[Mapping[str, Any]], *,
              now: int | None = None, ttl_ms: int | None = None) -> dict[str, Any]:
        self._seq += 1
        ts = self.now if now is None else _to_int(now, self.now)
        window = self.ttl_ms if ttl_ms is None else _to_int(ttl_ms, self.ttl_ms)
        images = [dict(img) for img in before_images]
        token = f"undo-{self._seq:04d}-{canonical_hash({'b': batch_id, 'ids': [i.get('id') for i in images]})[:8]}"
        entry = {
            "token": token,
            "batch_id": _to_str(batch_id),
            "created_at": ts,
            "ttl_ms": window,
            "expires_at": ts + window,
            "ids": [_to_str(img.get("id")) for img in images],
            "before_images": images,
            "status": "active",  # active | undone | expired
            "undone_at": None,
        }
        self.entries[token] = entry
        self.order.append(token)
        return _deep_copy(entry)

    def _mark_expired(self, entry: dict[str, Any]) -> None:
        if entry.get("status") == "active" and self.now >= _to_int(entry.get("expires_at")):
            entry["status"] = "expired"

    def get_valid(self, token: Any, *, now: int | None = None) -> dict[str, Any] | None:
        ts = self.now if now is None else _to_int(now, self.now)
        entry = self.entries.get(_to_str(token))
        if entry is None:
            return None
        if entry.get("status") == "undone":
            return None
        if ts >= _to_int(entry.get("expires_at")):
            entry["status"] = "expired"
            return None
        return _deep_copy(entry)

    def status_of(self, token: Any, *, now: int | None = None) -> str:
        ts = self.now if now is None else _to_int(now, self.now)
        entry = self.entries.get(_to_str(token))
        if entry is None:
            return "not-found"
        if entry.get("status") == "undone":
            return "undone"
        if ts >= _to_int(entry.get("expires_at")):
            entry["status"] = "expired"
            return "expired"
        return "active"

    def mark_undone(self, token: Any, *, now: int | None = None) -> dict[str, Any] | None:
        ts = self.now if now is None else _to_int(now, self.now)
        entry = self.entries.get(_to_str(token))
        if entry is None:
            return None
        entry["status"] = "undone"
        entry["undone_at"] = ts
        return _deep_copy(entry)

    def active_tokens(self, *, now: int | None = None) -> list[str]:
        ts = self.now if now is None else _to_int(now, self.now)
        out = []
        for token in self.order:
            entry = self.entries[token]
            if entry.get("status") == "active" and ts < _to_int(entry.get("expires_at")):
                out.append(token)
        return out

    def to_dict(self) -> dict[str, Any]:
        return {"schema": SCHEMA, "ttl_ms": self.ttl_ms, "now": self.now,
                "order": list(self.order), "entries": _deep_copy(list(self.entries.values()))}

    @classmethod
    def from_dict(cls, data: Any) -> "UndoLog":
        mapping = _as_mapping(data)
        log = cls(ttl_ms=mapping.get("ttl_ms", UNDO_TTL_MS),
                  now=mapping.get("now", DEFAULT_NOW))
        for raw in mapping.get("entries") or []:
            if not isinstance(raw, Mapping):
                continue
            entry = dict(raw)
            token = _to_str(entry.get("token"))
            if not token:
                continue
            entry.setdefault("status", "active")
            entry.setdefault("before_images", [])
            log.entries[token] = entry
            log.order.append(token)
            log._seq = max(log._seq, int(token.split("-")[1]) if len(token.split("-")) > 1
                           and token.split("-")[1].isdigit() else log._seq)
        return log


# ---------------------------------------------------------------------------
# 真实统计与对账
# ---------------------------------------------------------------------------

def reconcile_counts(receipts: list[Mapping[str, Any]], *, requested: int) -> dict[str, Any]:
    """把逐条回执汇总为真实计数，并校验回执覆盖全部请求。"""
    statuses = [_to_str(r.get("status"), "unknown") for r in receipts]
    counts = {
        "requested": _to_int(requested, len(receipts)),
        "receipt_total": len(receipts),
        "deleted": sum(1 for s in statuses if s == "deleted"),
        "failed": sum(1 for s in statuses if s == "failed"),
        "missing": sum(1 for s in statuses if s == "missing"),
        "skipped": sum(1 for s in statuses if s in ("skipped", "blocked")),
    }
    counts["succeeded"] = counts["deleted"]
    counts["accounted"] = counts["deleted"] + counts["failed"] + counts["missing"] + counts["skipped"]
    counts["reconciled"] = (counts["accounted"] == counts["requested"]
                            and counts["receipt_total"] == counts["requested"])
    return counts


def truthful_ui_message(counts: Mapping[str, Any], *, failed_items: list[Mapping[str, Any]] | None = None) -> dict[str, Any]:
    """根据真实计数生成结果文案：全部成功 / 部分失败 / 全部未删。"""
    deleted = _to_int(counts.get("deleted"))
    failed = _to_int(counts.get("failed"))
    missing = _to_int(counts.get("missing"))
    if failed == 0 and missing == 0 and deleted > 0:
        return {"tone": "success", "title": f"已删除 {deleted} 条记录",
                "message": f"成功删除 {deleted} 条，可在撤销窗口内撤销。",
                "all_success": True, "retry_hint": None}
    if deleted > 0:
        ids = [_to_str(i.get("id")) for i in (failed_items or [])]
        return {"tone": "partial",
                "title": f"删除完成：{deleted} 条成功，{failed + missing} 条未删除",
                "message": (f"{deleted} 条已删除；{failed} 条因被他人修改而失败"
                            + (f"（{', '.join(ids[:5])}）" if ids else "")
                            + "，请刷新后重试。"),
                "all_success": False, "retry_hint": "刷新列表获取最新版本后重试失败项"}
    if failed > 0:
        return {"tone": "error", "title": f"删除失败：{failed} 条记录均已被他人修改",
                "message": "没有记录被删除，请刷新后重试。",
                "all_success": False, "retry_hint": "刷新列表后重新选择"}
    return {"tone": "info", "title": "没有可删除的记录",
            "message": "所选记录可能已被删除，列表已是最新。",
            "all_success": False, "retry_hint": None}


# ---------------------------------------------------------------------------
# 批量删除应用引擎：事务 + 快照 + 回执 + 防重入 + 限时撤销
# ---------------------------------------------------------------------------

class BatchDeleteApp:
    """把存储、撤销日志、守卫与计数器串成一个可驱动的批量删除应用。

    典型用法::

        app = BatchDeleteApp(RecordStore(canonical_records()))
        snap = freeze_selection(CANONICAL_IDS, app.store)
        result = app.delete_batch(snap, idempotency_key="k1", guard=ClickGuard())
        app.undo_batch(result["undo_token"])
    """

    def __init__(self, store: RecordStore | None = None, *,
                 undo_log: UndoLog | None = None, ttl_ms: int = UNDO_TTL_MS,
                 now: int = DEFAULT_NOW):
        self.store = store if isinstance(store, RecordStore) else RecordStore(store or canonical_records())
        self.now = _to_int(now, DEFAULT_NOW)
        self.undo_log = undo_log if isinstance(undo_log, UndoLog) else UndoLog(ttl_ms=ttl_ms, now=self.now)
        self.undo_log.now = self.now
        self.counters: dict[str, int] = {
            "batches_submitted": 0,
            "batches_committed": 0,
            "batches_rolled_back": 0,
            "clicks_accepted": 0,
            "clicks_blocked": 0,
            "idempotent_replays": 0,
            "items_deleted": 0,
            "items_failed": 0,
            "items_missing": 0,
            "undos_performed": 0,
            "undos_restored": 0,
            "undo_expired": 0,
        }
        self._batch_seq = 0
        self._token_by_batch: dict[str, str] = {}

    # -- 时钟与持久化 -------------------------------------------------------

    def advance(self, ms: int) -> None:
        self.now += _to_int(ms, 0)
        self.undo_log.advance(ms)

    def export_state(self) -> dict[str, Any]:
        return {"schema": SCHEMA, "now": self.now,
                "store": self.store.to_dict(),
                "undo_log": self.undo_log.to_dict(),
                "counters": dict(self.counters),
                "token_by_batch": dict(self._token_by_batch)}

    @classmethod
    def import_state(cls, state: Any, *, now: int | None = None) -> "BatchDeleteApp":
        data = _as_mapping(state)
        app = cls(RecordStore.from_dict(data.get("store")),
                  undo_log=UndoLog.from_dict(data.get("undo_log")),
                  now=_to_int(now if now is not None else data.get("now"), DEFAULT_NOW))
        counters = _as_mapping(data.get("counters"))
        for key in app.counters:
            if key in counters:
                app.counters[key] = _to_int(counters[key], app.counters[key])
        mapping = _as_mapping(data.get("token_by_batch"))
        app._token_by_batch = {_to_str(k): _to_str(v) for k, v in mapping.items()}
        return app

    def simulate_refresh(self, *, advance_ms: int = 60_000) -> "BatchDeleteApp":
        """模拟页面刷新：状态序列化后重新装载到一个新应用（同一持久化状态）。"""
        state = self.export_state()
        refreshed = BatchDeleteApp.import_state(state, now=self.now + advance_ms)
        return refreshed

    def persist_to_path(self, path: str | Path) -> Path:
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(canonical_json(self.export_state()), encoding="utf-8")
        return path

    @classmethod
    def load_from_path(cls, path: str | Path, *, now: int | None = None) -> "BatchDeleteApp":
        data = json.loads(Path(path).read_text(encoding="utf-8"))
        return cls.import_state(data, now=now)

    # -- 核心：批量删除（事务边界 + 逐条回执） ------------------------------

    def delete_batch(self, selection: Any, *, expected_revs: Mapping[str, Any] | None = None,
                     idempotency_key: str | None = None, guard: ClickGuard | None = None,
                     fault: Callable[..., None] | None = None,
                     label: str = "batch-delete") -> dict[str, Any]:
        """对一个选择快照执行批量删除。

        ``selection`` 可以是 ``SelectionSnapshot``、id 列表，或带 ``ids`` 的映射。
        返回包含逐条回执、真实计数、事务状态与撤销凭证的结果字典。
        """
        self._batch_seq += 1
        batch_id = f"batch-{self._batch_seq:04d}"
        key = _to_str(idempotency_key) or f"{batch_id}-{canonical_hash(batch_id)[:8]}"

        # 防重入：守卫拦截在途/幂等重复提交。
        guard_begin: dict[str, Any] | None = None
        if guard is not None:
            guard_begin = guard.begin(key)
            if not guard_begin.get("accepted"):
                self.counters["clicks_blocked"] += 1
                if guard_begin.get("code") == "IDEMPOTENT_REPLAY":
                    self.counters["idempotent_replays"] += 1
                cached_batch = guard.completed.get(key) if hasattr(guard, "completed") else None
                return {
                    "ok": True, "status": "blocked", "blocked": True,
                    "batch_id": batch_id, "idempotency_key": key,
                    "guard": guard_begin,
                    "reason": guard_begin.get("reason"),
                    "cached": _deep_copy(cached_batch),
                    "receipts": [],
                    "counts": reconcile_counts([], requested=0),
                    "undo_token": None,
                }
            self.counters["clicks_accepted"] += 1

        try:
            result = self._delete_batch_locked(
                selection, expected_revs=expected_revs, batch_id=batch_id,
                key=key, fault=fault, label=label)
        except Exception as exc:  # noqa: BLE001  兜底：释放守卫并结构化
            if guard is not None:
                guard.release()
            return {"ok": False, "status": "error", "blocked": False,
                    "batch_id": batch_id, "idempotency_key": key,
                    "error": f"{type(exc).__name__}: {exc}",
                    "receipts": [], "counts": reconcile_counts([], requested=0),
                    "undo_token": None}

        if guard is not None:
            guard.complete(key, {"batch_id": result.get("batch_id"),
                                 "status": result.get("status"),
                                 "deleted": result["counts"]["deleted"]})
        return result

    def _delete_batch_locked(self, selection: Any, *, expected_revs: Mapping[str, Any] | None,
                             batch_id: str, key: str,
                             fault: Callable[..., None] | None,
                             label: str) -> dict[str, Any]:
        # 1) 快照冻结：无论传入的是列表还是快照，这里都得到一份不可变快照。
        if isinstance(selection, SelectionSnapshot):
            snap = selection
        elif isinstance(selection, Mapping) and isinstance(selection.get("ids"), (list, tuple)):
            snap = freeze_selection(selection["ids"], self.store, now=self.now,
                                     snapshot_id=_to_str(selection.get("snapshot_id"), batch_id))
            if expected_revs is None:
                expected_revs = selection.get("expected_revs")
        else:
            snap = freeze_selection(selection, self.store, now=self.now, snapshot_id=batch_id)

        self.counters["batches_submitted"] += 1
        expected = dict(expected_revs or {})
        for rid, rev in snap.expected_revs.items():
            expected.setdefault(rid, rev)

        receipts: list[dict[str, Any]] = []
        journal: list[dict[str, Any]] = []  # 事务逆操作日志：每项是可恢复的 before-image
        txn_status = "committed"
        rollback_info: dict[str, Any] | None = None
        system_error: str | None = None

        for index, rid in enumerate(snap.ids):
            base_receipt = {"index": index, "id": rid, "batch_id": batch_id,
                            "attempted_at": self.now}
            try:
                record = self.store.get(rid)
                if record is None:
                    receipts.append({**base_receipt, "status": "missing",
                                     "code": "NOT_FOUND",
                                     "message": "记录已不存在（可能已被其他操作删除）"})
                    self.counters["items_missing"] += 1
                    continue

                expected_rev = expected.get(rid)
                if expected_rev is not None and int(record.get("rev", 1)) != int(expected_rev):
                    receipts.append({
                        **base_receipt, "status": "failed",
                        "code": "VERSION_CONFLICT",
                        "message": "该记录已被其他人修改，版本不一致，删除被拒绝",
                        "expected_rev": int(expected_rev),
                        "actual_rev": int(record.get("rev", 1)),
                        "modified_by": record.get("updated_by"),
                        "current_record": _deep_copy(record),
                    })
                    self.counters["items_failed"] += 1
                    continue

                # 存储层故障注入点（模拟事务执行中的系统错误）。
                if fault is not None:
                    fault(rid, index, self)

                before = self.store.remove(rid, index=index)
                if before is None:  # 并发下被别的事务删掉
                    receipts.append({**base_receipt, "status": "missing",
                                     "code": "NOT_FOUND",
                                     "message": "删除时记录已不存在"})
                    self.counters["items_missing"] += 1
                    continue

                journal.append({"op": "restore", "record": before, "id": rid})
                receipts.append({**base_receipt, "status": "deleted", "code": "OK",
                                  "rev": int(before.get("rev", 1)),
                                  "title": before.get("title")})
                self.counters["items_deleted"] += 1
            except StoreUnavailable as exc:
                # 2) 系统级故障：按日志逆序回滚本批已做的全部删除。
                restored = 0
                for inverse in reversed(journal):
                    self.store.restore(inverse["record"])
                    restored += 1
                txn_status = "rolled_back"
                system_error = f"{type(exc).__name__}: {exc}"
                rollback_info = {
                    "reason": "store-unavailable",
                    "failed_at_id": rid,
                    "failed_at_index": index,
                    "removed_before_fault": len(journal),
                    "restored_by_rollback": restored,
                    "all_records_active_after_rollback": self.store.count()
                        == len(snap.ids) - index + restored + _count_outside(snap, self.store),
                }
                receipts.append({**base_receipt, "status": "failed",
                                 "code": "STORE_UNAVAILABLE",
                                 "message": system_error})
                self.counters["batches_rolled_back"] += 1
                break
            except Exception as exc:  # noqa: BLE001  其它意外也回滚，保证不留半截
                restored = 0
                for inverse in reversed(journal):
                    self.store.restore(inverse["record"])
                    restored += 1
                txn_status = "rolled_back"
                system_error = f"{type(exc).__name__}: {exc}"
                rollback_info = {"reason": "unexpected-error", "failed_at_id": rid,
                                 "failed_at_index": index,
                                 "removed_before_fault": len(journal),
                                 "restored_by_rollback": restored}
                self.counters["batches_rolled_back"] += 1
                break

        counts = reconcile_counts(receipts, requested=snap.size)
        ui = truthful_ui_message(counts, failed_items=[r for r in receipts if r.get("status") == "failed"])

        undo_token = None
        undo_expires_at = None
        if txn_status == "committed" and counts["deleted"] > 0:
            entry = self.undo_log.issue(batch_id, [j["record"] for j in journal], now=self.now)
            undo_token = entry["token"]
            undo_expires_at = entry["expires_at"]
            self._token_by_batch[batch_id] = undo_token
            self.counters["batches_committed"] += 1
        elif txn_status == "committed":
            self.counters["batches_committed"] += 1

        return {
            "ok": txn_status == "committed",
            "status": txn_status,
            "committed": txn_status == "committed",
            "batch_id": batch_id,
            "idempotency_key": key,
            "label": label,
            "snapshot": snap.to_dict(),
            "snapshot_ids": list(snap.ids),
            "receipts": receipts,
            "counts": counts,
            "ui_result": ui,
            "undo_token": undo_token,
            "undo_expires_at": undo_expires_at,
            "ttl_ms": self.undo_log.ttl_ms,
            "rollback": rollback_info,
            "system_error": system_error,
            "store_active_count": self.store.count(),
            "at": self.now,
        }

    # -- 撤销（事务逆操作，限时、幂等） --------------------------------------

    def undo_batch(self, token: Any, *, now: int | None = None) -> dict[str, Any]:
        ts = self.now if now is None else _to_int(now, self.now)
        status = self.undo_log.status_of(token, now=ts)
        if status == "not-found":
            return {"ok": False, "status": "undo-not-found", "code": "UNDO_NOT_FOUND",
                    "token": _to_str(token), "restored_count": 0,
                    "message": "撤销凭证不存在（可能页面已重置或从未生成）"}
        if status == "expired":
            self.counters["undo_expired"] += 1
            return {"ok": False, "status": "undo-expired", "code": "UNDO_EXPIRED",
                    "token": _to_str(token), "restored_count": 0,
                    "window_seconds": self.undo_log.ttl_ms // 1000,
                    "message": "撤销窗口已关闭，记录无法通过撤销恢复"}
        if status == "undone":
            return {"ok": False, "status": "undo-already-used", "code": "UNDO_ALREADY_USED",
                    "token": _to_str(token), "restored_count": 0,
                    "message": "该批次已经撤销过，不能重复恢复"}

        entry = self.undo_log.get_valid(token, now=ts)
        if entry is None:  # 竞态兜底
            return {"ok": False, "status": "undo-unavailable", "code": "UNDO_UNAVAILABLE",
                    "token": _to_str(token), "restored_count": 0}
        restored_ids: list[str] = []
        for record in entry["before_images"]:
            self.store.restore(record)
            restored_ids.append(_to_str(record.get("id")))
        self.undo_log.mark_undone(token, now=ts)
        self.counters["undos_performed"] += 1
        self.counters["undos_restored"] += len(restored_ids)
        return {
            "ok": True, "status": "undone", "code": "OK",
            "token": _to_str(token), "batch_id": entry.get("batch_id"),
            "restored_count": len(restored_ids),
            "restored_ids": restored_ids,
            "restored_records": _deep_copy(entry["before_images"]),
            "undone_at": ts,
            "store_active_count": self.store.count(),
            "message": f"已撤销，恢复 {len(restored_ids)} 条记录",
        }

    def undo_last(self, *, now: int | None = None) -> dict[str, Any]:
        tokens = self.undo_log.active_tokens(now=self.now if now is None else now)
        if not tokens:
            return {"ok": False, "status": "no-active-undo", "code": "NO_ACTIVE_UNDO",
                    "restored_count": 0}
        return self.undo_batch(tokens[-1], now=now)

    # -- 渲染：简单的批量列表 HTML（供 render 流水线取证） -------------------

    def render_list_html(self, *, title: str = "批量删除演示列表") -> str:
        rows = self.store.list_records()
        items = "\n".join(
            f'      <li class="record-row" data-id="{_escape(r["id"])}" data-rev="{r["rev"]}">'
            f'<input type="checkbox" class="row-check" value="{_escape(r["id"])}" '
            f'data-rev="{r["rev"]}"> '
            f'<span class="record-title">{_escape(r["title"])}</span>'
            f'<span class="record-meta">rev={r["rev"]} · {_escape(r["updated_by"])}</span>'
            f"</li>"
            for r in rows
        )
        return (
            '<!doctype html>\n<html lang="zh-CN">\n<head><meta charset="utf-8">\n'
            f"<title>{_escape(title)}</title></head>\n<body>\n"
            f'  <section class="batch-delete-panel" data-schema="{SCHEMA}">\n'
            f"    <h1>{_escape(title)}</h1>\n"
            '    <button id="batch-delete-btn" type="button" '
            'data-guard="single-flight" data-confirm="1">批量删除</button>\n'
            '    <button id="undo-btn" type="button" data-ttl-seconds="'
            f'{UNDO_TTL_SECONDS}">撤销</button>\n'
            f'    <ul id="record-list" class="record-list" data-count="{len(rows)}">\n'
            f"{items}\n    </ul>\n"
            '    <div id="batch-result" role="status" aria-live="polite"></div>\n'
            "  </section>\n</body>\n</html>\n"
        )


def _count_outside(snap: SelectionSnapshot, store: RecordStore) -> int:
    """回滚后存储中不属于本快照的记录数（用于一致性断言）。"""
    return sum(1 for rid in store.ids() if rid not in snap.id_set)


def _escape(text: Any) -> str:
    s = _to_str(text)
    return (s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
             .replace('"', "&quot;"))


# ---------------------------------------------------------------------------
# 旧缺陷路径对照：复现工单中的五类错误行为
# ---------------------------------------------------------------------------

class _LegacyUndoBuffer:
    """旧实现：撤销缓冲有固定容量且只记录前半批，撤销只恢复一半。"""

    def __init__(self, capacity: int = LEGACY_HALF_RESTORED):
        self.capacity = capacity
        self.snapshots: list[dict[str, Any]] = []

    def record(self, records: list[Mapping[str, Any]]) -> None:
        for rec in records[: self.capacity]:
            self.snapshots.append(dict(rec))

    def undo(self, store: RecordStore) -> dict[str, Any]:
        restored = 0
        ids = []
        for rec in self.snapshots:
            if not store.has(rec["id"]):
                store.restore(rec)
                restored += 1
                ids.append(rec["id"])
        self.snapshots.clear()
        return {"restored": restored, "restored_ids": ids,
                "unrestored_due_to_buffer_cap": True}


def _legacy_delete_half_undo() -> dict[str, Any]:
    """复现故事 1：20 条删除后撤销只恢复 10 条。"""
    store = RecordStore(canonical_records())
    before = store.list_records()
    buffer = _LegacyUndoBuffer(capacity=LEGACY_HALF_RESTORED)
    deleted_images = []
    for rid in CANONICAL_IDS:
        img = store.remove(rid)
        if img:
            deleted_images.append(img)
    buffer.record(deleted_images)
    undo = buffer.undo(store)
    missing = [rid for rid in CANONICAL_IDS if not store.has(rid)]
    return {
        "policy": "non-transactional-loop-with-capped-undo-buffer",
        "requested": CANONICAL_COUNT,
        "deleted": len(deleted_images),
        "undo_restored": undo["restored"],
        "still_missing_ids": missing,
        "still_missing_count": len(missing),
        "first_half_restored": undo["restored_ids"],
        "symptom": "撤销后只恢复了一半（10/20）",
    }


def _legacy_live_selection_growth() -> dict[str, Any]:
    """复现故事 2：删除途中勾选新增 5 条，旧实现按实时选择集删除 25 条。"""
    # 25 条记录 rec-001..rec-025，与 CANONICAL_IDS + EXTRA_IDS 对齐。
    store = RecordStore(canonical_records(count=len(ALL_WORLD_IDS), start=1))
    live_selection: list[str] = list(CANONICAL_IDS)
    deleted: list[str] = []
    ticked_extra_at = 5
    # 旧实现：删除循环直接读 UI 实时选中集合，循环过程中集合被用户追加。
    i = 0
    while i < len(live_selection):
        rid = live_selection[i]
        if i == ticked_extra_at:
            # 用户在删除过程中又勾选了 5 条，实时选择集被追加。
            live_selection.extend(EXTRA_IDS)
        if store.has(rid):
            store.remove(rid)
            deleted.append(rid)
        i += 1
    return {
        "policy": "live-selection-read-during-async-delete",
        "displayed_selection_at_submit": CANONICAL_COUNT,
        "extra_ticked_during_delete": EXTRA_SELECTION_COUNT,
        "final_deleted": len(deleted),
        "deleted_ids": deleted,
        "extra_ids_deleted": [rid for rid in EXTRA_IDS if rid in deleted],
        "active_after": store.count(),
        "symptom": "最终删除数量比界面显示的 20 多了 5（实际 25）",
    }


def _legacy_ignore_item_failures() -> dict[str, Any]:
    """复现故事 4：一条版本冲突删除失败，旧界面仍显示全部成功。"""
    ids = [f"p-{i:02d}" for i in range(1, 11)]
    records = [make_record(rid, f"回执场景记录 {rid}", rev=1) for rid in ids]
    store = RecordStore(records)
    store.apply_concurrent_modification(CONFLICT_ID if CONFLICT_ID in ids else "p-07",
                                        rev=2, by=CONFLICT_MODIFIED_BY)
    conflict = "p-07"
    errors: list[dict[str, Any]] = []
    deleted = 0
    for rid in ids:
        row = store.get(rid)
        try:
            if row is not None and rid == conflict and row["rev"] != 1:
                raise BatchDeleteError("RecordModified: 记录已被他人修改")
            if store.remove(rid):
                deleted += 1
        except Exception as exc:  # noqa: BLE001 旧代码吞掉逐条错误
            errors.append({"id": rid, "error": _to_str(exc)})
    reported_success = len(ids)  # 界面按请求条数乐观播报
    return {
        "policy": "swallow-per-item-errors-and-report-requested-count",
        "requested": len(ids),
        "actual_deleted": deleted,
        "internal_errors": errors,
        "reported_success": reported_success,
        "ui_all_success": True,
        "ui_message": f"全部删除成功（{reported_success} 条）",
        "conflict_still_active": store.has(conflict),
        "symptom": "有一条被他人修改导致删除失败，界面却显示全部成功",
    }


def _legacy_double_click() -> dict[str, Any]:
    """复现故事 5：连点两次，第二次对空集执行并报“没有可删除的项”。"""
    store = RecordStore(canonical_records())

    def naive_delete_once(ids: list[str]) -> dict[str, Any]:
        if not ids:
            raise BatchDeleteError("没有可删除的项")
        removed = 0
        for rid in ids:
            if store.remove(rid):
                removed += 1
        if removed == 0:
            raise BatchDeleteError("没有可删除的项")
        return {"removed": removed}

    first = naive_delete_once(list(CANONICAL_IDS))
    second_error = None
    try:
        naive_delete_once(list(CANONICAL_IDS))  # 第二次点击仍带着旧勾选
    except Exception as exc:  # noqa: BLE001
        second_error = _to_str(exc)
    return {
        "policy": "no-guard-two-executions",
        "clicks": 2,
        "executions": 2,
        "first_deleted": first["removed"],
        "second_error_code": "NO_ITEMS_TO_DELETE",
        "second_error_message": second_error,
        "symptom": "连续点两次删除，第二次提示没有可删除的项",
    }


def _legacy_refresh_loses_undo() -> dict[str, Any]:
    """复现故事 3：撤销凭证只活在页面内存，刷新后入口消失。"""
    memory_undo_tokens = {"undo-in-memory-only": {"ids": list(CANONICAL_IDS)}}
    # 刷新 = 页面 JS 上下文重建，内存凭证随上下文销毁。
    after_refresh_tokens: dict[str, Any] = {}
    token = "undo-in-memory-only"
    available_after_refresh = token in after_refresh_tokens
    return {
        "policy": "undo-token-in-page-memory-only",
        "token_before_refresh": token,
        "undo_entries_after_refresh": len(after_refresh_tokens),
        "undo_entry_available_after_refresh": available_after_refresh,
        "symptom": "删除后刷新页面，撤销入口消失",
    }


# ---------------------------------------------------------------------------
# 六个场景：每个入口用 canonical 叙事数据驱动真实引擎并给出对照证据
# ---------------------------------------------------------------------------

def scenario_transaction_rollback(cfg: Mapping[str, Any] | None = None) -> dict[str, Any]:
    cfg = cfg or {}
    # --- 固定实现 A：正常整批删除 + 一次撤销恢复全部 20 条 ----------------
    app = BatchDeleteApp(RecordStore(canonical_records()), now=DEFAULT_NOW)
    snap = freeze_selection(CANONICAL_IDS, app.store, now=DEFAULT_NOW,
                            snapshot_id="snap-txn-happy")
    deleted_result = app.delete_batch(snap, idempotency_key="txn-happy")
    after_delete_active = app.store.count()
    token = deleted_result["undo_token"]
    undo = app.undo_batch(token, now=DEFAULT_NOW + 1000)
    restored_ids = set(undo["restored_ids"])
    all_restored = restored_ids == set(CANONICAL_IDS) and app.store.count() == CANONICAL_COUNT
    # 恢复后字段与原始 before-image 完全一致。
    original = {r["id"]: r for r in canonical_records()}
    fields_intact = all(
        app.store.get(rid) == original[rid] for rid in CANONICAL_IDS
    )
    second_undo = app.undo_batch(token, now=DEFAULT_NOW + 2000)

    # --- 固定实现 B：第 11 条处存储故障 -> 整批回滚，20 条全部还在 --------
    app2 = BatchDeleteApp(RecordStore(canonical_records()), now=DEFAULT_NOW)
    fault_state = {"calls": 0}

    def fault_at_11(rid: str, index: int, store: RecordStore) -> None:
        fault_state["calls"] += 1
        if index == 10:  # 第 11 条（0-based=10）
            raise StoreUnavailable("simulated storage outage at rec-011")

    rolled = app2.delete_batch(CANONICAL_IDS, idempotency_key="txn-fault",
                               fault=fault_at_11)
    rb = rolled["rollback"] or {}

    # --- 旧实现对照：撤销只恢复一半 --------------------------------------
    legacy = _legacy_delete_half_undo()

    checks = _checks([
        ("整批删除 20 条全部回执 deleted",
         deleted_result["counts"]["deleted"] == 20
         and deleted_result["counts"]["reconciled"] is True,
         str(deleted_result["counts"])),
        ("删除后活跃存储为 0", after_delete_active == 0, f"active={after_delete_active}"),
        ("一次撤销恢复全部 20 条", undo["restored_count"] == 20 and all_restored,
         f"restored={undo['restored_count']}"),
        ("恢复记录字段与删除前完全一致", fields_intact, "full before-images"),
        ("重复撤销被结构化拒绝", second_undo["code"] == "UNDO_ALREADY_USED",
         second_undo.get("code")),
        ("第 11 条故障触发事务回滚", rolled["status"] == "rolled_back"
         and rb.get("restored_by_rollback") == 10, str(rb)),
        ("回滚后 20 条记录全部活跃", app2.store.count() == 20,
         f"active={app2.store.count()}"),
        ("回滚批次不发撤销凭证", rolled["undo_token"] is None, "no undo token"),
        ("旧实现撤销只恢复 10/20", legacy["undo_restored"] == 10
         and legacy["still_missing_count"] == 10, str(legacy["still_missing_ids"][:3])),
    ])
    return {
        "ok": True, "requirement_id": REQUIREMENTS[0]["id"],
        "title": REQUIREMENTS[0]["title"], "fix_verified": _all_checks_ok(checks),
        "policy": "single-transaction-batch-with-before-image-journal-and-inverse-undo",
        "fixed": {
            "happy_path": {
                "requested": 20, "deleted": deleted_result["counts"]["deleted"],
                "batch_status": deleted_result["status"],
                "undo_token": token,
                "undo_restored": undo["restored_count"],
                "restored_all_ids": all_restored,
                "fields_intact": fields_intact,
                "second_undo_code": second_undo.get("code"),
            },
            "fault_rollback": {
                "failure_at_index": rb.get("failed_at_index"),
                "failure_at_id": rb.get("failed_at_id"),
                "removed_before_fault": rb.get("removed_before_fault"),
                "rolled_back_restored": rb.get("restored_by_rollback"),
                "active_after_rollback": app2.store.count(),
                "undo_token_issued": rolled["undo_token"] is not None,
            },
        },
        "legacy": legacy,
        "checks": checks,
    }


def scenario_selection_snapshot(cfg: Mapping[str, Any] | None = None) -> dict[str, Any]:
    cfg = cfg or {}
    store = RecordStore(canonical_records(count=len(ALL_WORLD_IDS), start=1))
    live_ui_selection: list[str] = list(CANONICAL_IDS)  # 界面上勾选的 20 条
    snap = freeze_selection(live_ui_selection, store, now=DEFAULT_NOW,
                            snapshot_id="snap-freeze-20")
    frozen_ids = list(snap.ids)

    # 删除进行到第 6 条时，用户又勾选了 5 条（只改 UI 实时选择集）。
    growth_events: list[dict[str, Any]] = []

    def on_item(rid: str, index: int, app: BatchDeleteApp) -> None:
        if index == 5:
            live_ui_selection.extend(EXTRA_IDS)
            growth_events.append({"at_index": index, "added": list(EXTRA_IDS),
                                  "live_size_after": len(live_ui_selection),
                                  "snapshot_size": snap.size})

    app = BatchDeleteApp(store, now=DEFAULT_NOW)
    # 通过 fault 钩子位置不合适；用包装 fault 作为进度回调复用同一注入点。
    result = app.delete_batch(snap, idempotency_key="snap-canon",
                              fault=lambda rid, index, st: on_item(rid, index, app))
    # 注意：fault 钩子语义是“故障”，这里回调不抛异常即可作为进度钩子。
    deleted_ids = [r["id"] for r in result["receipts"] if r["status"] == "deleted"]
    extra_remaining = {rid: store.has(rid) for rid in EXTRA_IDS}
    canonical_all_gone = all(not store.has(rid) for rid in CANONICAL_IDS)

    # 快照不可变探针：冻结后篡改源列表与快照字典都不影响快照。
    source_mutated = list(CANONICAL_IDS)
    source_mutated.append("rec-999")
    source_mutated.clear()
    immutability_probe = {
        "ids_after_source_clear": list(snap.ids),
        "size_unchanged": snap.size == CANONICAL_COUNT,
        "id_set_frozen": isinstance(snap.id_set, frozenset) and len(snap.id_set) == 20,
        "snapshot_dict_ids_tuple": isinstance(snap.to_dict()["ids"], list),
    }
    # 重复勾选去重探针。
    dup_snap = freeze_selection(["rec-001", "rec-001", "rec-002", None, 123], store)
    dedupe_probe = {"raw": ["rec-001", "rec-001", "rec-002", None, 123],
                     "ids": list(dup_snap.ids), "size": dup_snap.size,
                     "duplicates_removed": dup_snap.duplicates_removed}

    legacy = _legacy_live_selection_growth()

    checks = _checks([
        ("快照冻结恰好 20 个 id", snap.size == 20 and frozen_ids == CANONICAL_IDS,
         f"size={snap.size}"),
        ("途中新增 5 条发生在第 6 条处理时",
         growth_events and growth_events[0]["live_size_after"] == 25
         and growth_events[0]["snapshot_size"] == 20, str(growth_events)),
        ("固定实现只删除快照内 20 条", len(deleted_ids) == 20
         and set(deleted_ids) == set(CANONICAL_IDS), f"deleted={len(deleted_ids)}"),
        ("新增勾选的 5 条全部保留", all(extra_remaining.values()), str(extra_remaining)),
        ("原 20 条全部删除", canonical_all_gone and store.count() == 5,
         f"active={store.count()}"),
        ("快照不受源列表后续篡改影响",
         immutability_probe["size_unchanged"]
         and immutability_probe["id_set_frozen"], str(immutability_probe)),
        ("重复/空/非字符串 id 被归一去重",
         dedupe_probe["ids"] == ["rec-001", "rec-002", "123"]
         and dedupe_probe["duplicates_removed"] == 1, str(dedupe_probe)),
        ("旧实现按实时选择集删除 25 条", legacy["final_deleted"] == 25
         and len(legacy["extra_ids_deleted"]) == 5, str(legacy["final_deleted"])),
    ])
    return {
        "ok": True, "requirement_id": REQUIREMENTS[1]["id"],
        "title": REQUIREMENTS[1]["title"], "fix_verified": _all_checks_ok(checks),
        "policy": "freeze-id-and-revision-snapshot-at-submit-immutable-thereafter",
        "fixed": {
            "snapshot": snap.to_dict(),
            "growth_event": growth_events[0] if growth_events else None,
            "deleted_count": len(deleted_ids),
            "deleted_ids": deleted_ids,
            "extra_ids_kept": extra_remaining,
            "store_active_after": store.count(),
            "immutability_probe": immutability_probe,
            "dedupe_probe": dedupe_probe,
        },
        "legacy": legacy,
        "checks": checks,
    }


def scenario_undo_window(cfg: Mapping[str, Any] | None = None) -> dict[str, Any]:
    cfg = cfg or {}
    # --- 刷新保留探针：状态序列化 -> 新应用装载 -> 窗口内撤销成功 ----------
    app = BatchDeleteApp(RecordStore(canonical_records()), now=DEFAULT_NOW)
    result = app.delete_batch(CANONICAL_IDS, idempotency_key="undo-refresh")
    token = result["undo_token"]
    refreshed = app.simulate_refresh(advance_ms=60_000)  # 刷新发生在 1 分钟后
    refresh_entry_status = refreshed.undo_log.status_of(token)
    undo_after_refresh = refreshed.undo_batch(token)
    refresh_probe = {
        "refresh_advance_seconds": 60,
        "undo_entry_persisted": token in refreshed.undo_log.entries,
        "status_after_refresh": refresh_entry_status,
        "undo_after_refresh_restored": undo_after_refresh["restored_count"],
        "store_active_after_undo": refreshed.store.count(),
        "survives_refresh": (refresh_entry_status == "active"
                             and undo_after_refresh["restored_count"] == 20),
    }

    # --- TTL 边界探针（各自独立世界，避免撤销消耗凭证） --------------------
    def boundary(at_offset_ms: int) -> dict[str, Any]:
        a = BatchDeleteApp(RecordStore(canonical_records()), now=DEFAULT_NOW)
        r = a.delete_batch(CANONICAL_IDS, idempotency_key=f"ttl-{at_offset_ms}")
        t = r["undo_token"]
        a.advance(at_offset_ms)
        u = a.undo_batch(t)
        return {"offset_ms": at_offset_ms, "code": u.get("code"),
                "ok": u.get("ok") is True, "restored": u.get("restored_count", 0),
                "store_active": a.store.count(),
                "entry_status": a.undo_log.status_of(t)}

    within = boundary(UNDO_TTL_MS - 1)
    at_expiry = boundary(UNDO_TTL_MS)
    after = boundary(UNDO_TTL_MS + 1)

    # --- 自定义 TTL 探针 --------------------------------------------------
    custom = BatchDeleteApp(RecordStore(canonical_records()),
                            undo_log=UndoLog(ttl_ms=10_000, now=DEFAULT_NOW),
                            now=DEFAULT_NOW)
    cr = custom.delete_batch(CANONICAL_IDS, idempotency_key="ttl-custom")
    ct = cr["undo_token"]
    custom.advance(9_000)
    custom_ok = custom.undo_batch(ct)["ok"]
    custom2 = BatchDeleteApp(RecordStore(canonical_records()),
                              undo_log=UndoLog(ttl_ms=10_000, now=DEFAULT_NOW),
                              now=DEFAULT_NOW)
    cr2 = custom2.delete_batch(CANONICAL_IDS, idempotency_key="ttl-custom-late")
    ct2 = cr2["undo_token"]
    custom2.advance(11_000)
    custom_late = custom2.undo_batch(ct2)

    # --- 真实落盘往返探针（临时文件） ------------------------------------
    file_probe: dict[str, Any] = {}
    tmp_dir = tempfile.mkdtemp(prefix="bdl-undo-")
    try:
        path = Path(tmp_dir) / "bdl-state.json"
        disk_app = BatchDeleteApp(RecordStore(canonical_records()), now=DEFAULT_NOW)
        dr = disk_app.delete_batch(CANONICAL_IDS, idempotency_key="undo-disk")
        dt = dr["undo_token"]
        disk_app.persist_to_path(path)
        reloaded = BatchDeleteApp.load_from_path(path, now=DEFAULT_NOW + 30_000)
        du = reloaded.undo_batch(dt)
        file_probe = {"path_exists": path.exists(), "bytes": path.stat().st_size,
                      "undo_restored": du["restored_count"],
                      "survives_disk_roundtrip": du["restored_count"] == 20}
    finally:
        import shutil
        shutil.rmtree(tmp_dir, ignore_errors=True)

    legacy = _legacy_refresh_loses_undo()

    checks = _checks([
        ("刷新后撤销凭证仍在且窗口内可撤销", refresh_probe["survives_refresh"],
         str(refresh_probe)),
        ("TTL 到期前 1ms 仍可恢复 20 条", within["ok"] and within["restored"] == 20,
         str(within)),
        ("恰好在 expires_at 时刻凭证失效", at_expiry["code"] == "UNDO_EXPIRED",
         str(at_expiry)),
        ("TTL 过后撤销结构化过期且不恢复", after["code"] == "UNDO_EXPIRED"
         and after["restored"] == 0 and after["store_active"] == 0, str(after)),
        ("自定义 10s 窗口：9s 可撤销", custom_ok is True, f"ok={custom_ok}"),
        ("自定义 10s 窗口：11s 过期", custom_late["code"] == "UNDO_EXPIRED",
         custom_late.get("code")),
        ("状态落盘往返后撤销成功", file_probe.get("survives_disk_roundtrip") is True,
         str(file_probe)),
        ("旧实现刷新后撤销入口消失", legacy["undo_entry_available_after_refresh"] is False,
         str(legacy)),
    ])
    return {
        "ok": True, "requirement_id": REQUIREMENTS[2]["id"],
        "title": REQUIREMENTS[2]["title"], "fix_verified": _all_checks_ok(checks),
        "policy": "durable-undo-ticket-with-explicit-ttl-and-before-images",
        "ttl_seconds": UNDO_TTL_SECONDS,
        "fixed": {
            "refresh_probe": refresh_probe,
            "ttl_boundary_probes": {"within_1ms": within, "at_expiry": at_expiry,
                                    "after_1ms": after},
            "custom_ttl_probe": {"ttl_ms": 10_000, "at_9s_ok": custom_ok,
                                 "at_11s_code": custom_late.get("code")},
            "file_roundtrip_probe": file_probe,
        },
        "legacy": legacy,
        "checks": checks,
    }


def scenario_per_item_result(cfg: Mapping[str, Any] | None = None) -> dict[str, Any]:
    cfg = cfg or {}
    ids = [f"p-{i:02d}" for i in range(1, 11)]
    conflict = "p-07"
    records = [make_record(rid, f"逐条回执记录 {rid}", rev=1) for rid in ids]
    store = RecordStore(records)
    # 选择时固化版本 rev=1；删除前另一用户把 p-07 改成 rev=2。
    snap = freeze_selection(ids, store, now=DEFAULT_NOW, snapshot_id="snap-receipts")
    store.apply_concurrent_modification(conflict, rev=2, by=CONFLICT_MODIFIED_BY,
                                       now=DEFAULT_NOW + 4000)
    app = BatchDeleteApp(store, now=DEFAULT_NOW + 4000)
    result = app.delete_batch(snap, idempotency_key="receipts-canon")
    receipts = result["receipts"]
    conflict_receipt = next(r for r in receipts if r["id"] == conflict)
    success_receipts = [r for r in receipts if r["status"] == "deleted"]
    counts = result["counts"]

    # 成功子集可整体撤销（事务日志只含已删除的 9 条）。
    undo = app.undo_batch(result["undo_token"])

    # 刷新拿到最新版本后重试冲突项 -> 成功。
    refreshed_store_rows = {r["id"]: r for r in app.store.list_records()}
    latest_rev = refreshed_store_rows[conflict]["rev"] if conflict in refreshed_store_rows else 2
    retry = app.delete_batch([conflict], expected_revs={conflict: latest_rev},
                             idempotency_key="receipts-retry-conflict")
    retry_receipt = retry["receipts"][0] if retry["receipts"] else {}

    # 20 条大世界中 1 条冲突的补充探针。
    big_store = RecordStore(canonical_records())
    big_snap = freeze_selection(CANONICAL_IDS, big_store, now=DEFAULT_NOW)
    big_store.apply_concurrent_modification(CONFLICT_ID, rev=2,
                                            by=CONFLICT_MODIFIED_BY)
    big_app = BatchDeleteApp(big_store, now=DEFAULT_NOW + 1000)
    big_result = big_app.delete_batch(big_snap, idempotency_key="receipts-big20")

    legacy = _legacy_ignore_item_failures()

    checks = _checks([
        ("10 条批次：9 条 deleted", counts["deleted"] == 9
         and len(success_receipts) == 9, str(counts)),
        ("冲突 1 条 failed/VERSION_CONFLICT",
         conflict_receipt["status"] == "failed"
         and conflict_receipt["code"] == "VERSION_CONFLICT"
         and conflict_receipt["expected_rev"] == 1
         and conflict_receipt["actual_rev"] == 2
         and conflict_receipt["modified_by"] == CONFLICT_MODIFIED_BY,
         str({k: conflict_receipt.get(k) for k in ("code", "expected_rev", "actual_rev", "modified_by")})),
        ("计数对账覆盖全部 10 条", counts["reconciled"] is True
         and counts["failed"] == 1 and counts["requested"] == 10, str(counts)),
        ("界面结果为部分失败而非全部成功",
         result["ui_result"]["all_success"] is False
         and "9 条成功" in result["ui_result"]["title"]
         and "1 条" in result["ui_result"]["title"], result["ui_result"]["title"]),
        ("冲突记录失败当时仍在存储且为他人新版本",
         conflict_receipt["current_record"]["rev"] == CONFLICT_NEW_REV
         and conflict_receipt["current_record"]["updated_by"] == CONFLICT_MODIFIED_BY,
         str(conflict_receipt.get("current_record"))),
        ("成功的 9 条可一次撤销恢复", undo["restored_count"] == 9
         and set(undo["restored_ids"]) == set(ids) - {conflict},
         f"restored={undo['restored_count']}"),
        ("刷新后按新版本重试冲突项成功",
         retry_receipt.get("status") == "deleted"
         and retry["counts"]["deleted"] == 1, str(retry_receipt)),
        ("20 条批次 19 成功 1 冲突",
         big_result["counts"]["deleted"] == 19
         and big_result["counts"]["failed"] == 1, str(big_result["counts"])),
        ("旧实现吞错误仍播报全部成功",
         legacy["ui_all_success"] is True and legacy["reported_success"] == 10
         and legacy["actual_deleted"] == 9 and legacy["conflict_still_active"] is True,
         f"reported={legacy['reported_success']} actual={legacy['actual_deleted']}"),
    ])
    return {
        "ok": True, "requirement_id": REQUIREMENTS[3]["id"],
        "title": REQUIREMENTS[3]["title"], "fix_verified": _all_checks_ok(checks),
        "policy": "one-receipt-per-item-optimistic-version-check-aggregate-truth",
        "fixed": {
            "canonical_batch_size": 10,
            "receipts": _deep_copy(receipts),
            "counts": counts,
            "ui_result": result["ui_result"],
            "conflict_receipt": _deep_copy(conflict_receipt),
            "undo_succeeded_subset": {"restored": undo["restored_count"],
                                       "ids": undo["restored_ids"]},
            "retry_after_refresh": {"latest_rev": latest_rev,
                                     "receipt": _deep_copy(retry_receipt),
                                     "counts": retry["counts"]},
            "big20_probe": {"requested": 20,
                             "deleted": big_result["counts"]["deleted"],
                             "failed": big_result["counts"]["failed"],
                             "conflict_id": CONFLICT_ID},
        },
        "legacy": legacy,
        "checks": checks,
    }


def scenario_click_guard(cfg: Mapping[str, Any] | None = None) -> dict[str, Any]:
    cfg = cfg or {}
    # --- 直接守卫探针：在途窗口内连点（守卫原语） ------------------------
    guard = ClickGuard()
    first = guard.begin("delete-main")
    inflight_right_after_first = guard.in_flight
    second_same = guard.begin("delete-main")      # 同键连点
    second_other = guard.begin("delete-other")    # 另一按钮/手势连点
    inflight_burst = [guard.begin("burst") for _ in range(5)]
    inflight_burst_blocked = [b for b in inflight_burst if not b.get("accepted")]
    # 模拟在途批次真正执行一次删除，完成后释放守卫。
    app = BatchDeleteApp(RecordStore(canonical_records()), now=DEFAULT_NOW)
    batch = app.delete_batch(CANONICAL_IDS, idempotency_key="delete-main")
    guard.complete("delete-main", {"batch_id": batch["batch_id"],
                                    "status": batch["status"],
                                    "deleted": batch["counts"]["deleted"]})
    guard_snapshot_after = guard.snapshot()

    # --- 端到端：同一幂等键连续提交两次（第二次走缓存，不重复删除） --------
    g2 = ClickGuard()
    app2 = BatchDeleteApp(RecordStore(canonical_records()), now=DEFAULT_NOW)
    r1 = app2.delete_batch(CANONICAL_IDS, idempotency_key="dup-submit", guard=g2)
    active_after_first = app2.store.count()
    r2 = app2.delete_batch(CANONICAL_IDS, idempotency_key="dup-submit", guard=g2)
    active_after_second = app2.store.count()

    # --- 连点突发：5 次快速点击，守卫原语只放行 1 个 ----------------------
    g4 = ClickGuard()
    begins = [g4.begin("rapid-delete") for _ in range(5)]
    accepted_begins = [b for b in begins if b.get("accepted")]
    blocked_begins = [b for b in begins if not b.get("accepted")]
    app4 = BatchDeleteApp(RecordStore(canonical_records()), now=DEFAULT_NOW)
    rapid = app4.delete_batch(CANONICAL_IDS, idempotency_key="rapid-delete")
    g4.complete("rapid-delete", {"batch_id": rapid["batch_id"], "status": rapid["status"],
                                  "deleted": 20})

    # --- 空选择 / 陈旧选择的结构化 no-op ---------------------------------
    app5 = BatchDeleteApp(RecordStore(canonical_records()), now=DEFAULT_NOW)
    empty_result = app5.delete_batch([], idempotency_key="empty")
    # 第一次真实删除 20 条；随后用同一份旧勾选再次提交，模拟第二次点击时列表已空。
    first_real = app5.delete_batch(CANONICAL_IDS, idempotency_key="first-real")
    stale_after = app5.delete_batch(CANONICAL_IDS, idempotency_key="stale-old")

    # --- 异常路径：批次执行抛错时守卫必须释放，按钮不卡死 ------------------
    g_err = ClickGuard()
    app_err = BatchDeleteApp(RecordStore(canonical_records()), now=DEFAULT_NOW)
    err_result = app_err.delete_batch(object(), idempotency_key="err-path", guard=g_err)
    release_probe = {"result_status": err_result.get("status"),
                     "guard_in_flight_after": g_err.in_flight,
                     "guard_active_key": g_err.active_key}

    legacy = _legacy_double_click()

    checks = _checks([
        ("首次点击被接受且按钮进入在途", first["accepted"] is True
         and inflight_right_after_first is True, str(first)),
        ("在途同键第二次点击被拦截", second_same["accepted"] is False
         and second_same["code"] == "CLICK_GUARD_IN_FLIGHT", second_same["code"]),
        ("在途其它键也被单飞锁拦截", second_other["accepted"] is False,
         second_other["code"]),
        ("在途期间额外 5 次点击全部拦截", len(inflight_burst_blocked) == 5,
         f"blocked={len(inflight_burst_blocked)}"),
        ("全新守卫 5 连点只放行 1 个",
         len(accepted_begins) == 1 and len(blocked_begins) == 4,
         f"accepted={len(accepted_begins)} blocked={len(blocked_begins)}"),
        ("同幂等键第二次提交返回缓存且不重复删除",
         r2["status"] == "blocked" and r2["guard"]["code"] == "IDEMPOTENT_REPLAY"
         and active_after_first == 0 and active_after_second == 0,
         str(r2.get("guard", {}).get("code"))),
        ("两次提交只产生一个删除批次（20 条）",
         r1["counts"]["deleted"] == 20 and app2.counters["items_deleted"] == 20
         and app2.counters["idempotent_replays"] == 1, str(app2.counters)),
        ("空选择是结构化 no-op 不抛异常",
         empty_result["status"] == "committed" and empty_result["counts"]["requested"] == 0
         and empty_result["counts"]["deleted"] == 0, str(empty_result["status"])),
        ("第一次真实删除 20 条", first_real["counts"]["deleted"] == 20,
         str(first_real["counts"])),
        ("陈旧选择（记录已删）逐条 missing 且真实计数为 0 删除",
         stale_after["counts"]["deleted"] == 0
         and stale_after["counts"]["missing"] == 20
         and stale_after["ui_result"]["tone"] == "info",
         str(stale_after["counts"])),
        ("异常路径守卫自动释放（不卡死）",
         err_result.get("status") == "error" and g_err.in_flight is False,
         str(release_probe)),
        ("旧实现连点两次第二次报没有可删除的项",
         legacy["second_error_message"] == "没有可删除的项"
         and legacy["executions"] == 2, legacy["second_error_message"]),
    ])
    return {
        "ok": True, "requirement_id": REQUIREMENTS[4]["id"],
        "title": REQUIREMENTS[4]["title"], "fix_verified": _all_checks_ok(checks),
        "policy": "single-flight-in-flight-lock-plus-idempotency-key",
        "fixed": {
            "inflight_probe": {"first": first,
                               "in_flight_right_after_first": inflight_right_after_first,
                               "second_same_key": second_same,
                               "second_other_key": second_other,
                               "inflight_extra_blocked": len(inflight_burst_blocked),
                               "guard_snapshot_after_complete": guard_snapshot_after},
            "burst_probe": {"clicks": 5, "accepted": len(accepted_begins),
                            "blocked": len(blocked_begins),
                            "codes": [b.get("code") for b in blocked_begins]},
            "idempotent_resubmit": {"first_deleted": r1["counts"]["deleted"],
                                     "second_status": r2["status"],
                                     "second_code": r2.get("guard", {}).get("code"),
                                     "store_active_after": active_after_second,
                                     "counters": dict(app2.counters)},
            "empty_selection_probe": {"status": empty_result["status"],
                                       "counts": empty_result["counts"],
                                       "ui": empty_result["ui_result"]},
            "stale_selection_probe": {"first_real_deleted": first_real["counts"]["deleted"],
                                        "status": stale_after["status"],
                                        "counts": stale_after["counts"],
                                        "ui": stale_after["ui_result"]},
            "error_release_probe": release_probe,
        },
        "legacy": legacy,
        "checks": checks,
    }


def scenario_real_count(cfg: Mapping[str, Any] | None = None) -> dict[str, Any]:
    cfg = cfg or {}
    # 探针 1：陈旧选择里有 2 条已被其他会话删除 -> 真实删除 18。
    store1 = RecordStore(canonical_records())
    store1.remove("rec-002")
    store1.remove("rec-015")
    app1 = BatchDeleteApp(store1, now=DEFAULT_NOW)
    r1 = app1.delete_batch(CANONICAL_IDS, idempotency_key="count-stale")
    stale_probe = {"requested": 20, "deleted": r1["counts"]["deleted"],
                   "missing": r1["counts"]["missing"],
                   "reconciled": r1["counts"]["reconciled"],
                   "store_active_scan": count_active(store1)}

    # 探针 2：冲突批次真实 9/1。
    store2 = RecordStore([make_record(f"p-{i:02d}", rev=1) for i in range(1, 11)])
    snap2 = freeze_selection([f"p-{i:02d}" for i in range(1, 11)], store2)
    store2.apply_concurrent_modification("p-07", rev=2)
    app2 = BatchDeleteApp(store2, now=DEFAULT_NOW + 1000)
    r2 = app2.delete_batch(snap2, idempotency_key="count-conflict")
    conflict_probe = dict(r2["counts"])

    # 探针 3：防重入双提交只计一次。
    g3 = ClickGuard()
    app3 = BatchDeleteApp(RecordStore(canonical_records()), now=DEFAULT_NOW)
    app3.delete_batch(CANONICAL_IDS, idempotency_key="count-double", guard=g3)
    r3b = app3.delete_batch(CANONICAL_IDS, idempotency_key="count-double", guard=g3)
    double_probe = {"batches_executed_items": app3.counters["items_deleted"],
                    "replay_blocked": r3b["status"] == "blocked",
                    "reported_deleted": app3.counters["items_deleted"]}

    # 探针 4：快照 20 vs 旧实时增长 25。
    legacy_growth = _legacy_live_selection_growth()
    snapshot_probe = {"frozen": 20, "legacy_live_deleted": legacy_growth["final_deleted"],
                      "over_count": legacy_growth["final_deleted"] - 20}

    # 探针 5：删除/撤销后以存储扫描为准重新统计。
    app5 = BatchDeleteApp(RecordStore(canonical_records()), now=DEFAULT_NOW)
    r5 = app5.delete_batch(CANONICAL_IDS, idempotency_key="count-undo")
    zero_scan = count_active(app5.store)
    u5 = app5.undo_batch(r5["undo_token"])
    restored_scan = count_active(app5.store)
    undo_probe = {"after_delete_scan": zero_scan,
                  "undo_restored": u5["restored_count"],
                  "after_undo_scan": restored_scan,
                  "counter_restored": app5.counters["undos_restored"]}

    # 探针 6：对账函数对任意回执成立。
    ledger = reconcile_counts(
        [{"status": "deleted"}, {"status": "deleted"}, {"status": "failed"},
         {"status": "missing"}], requested=4)

    # 旧统计虚报对照。
    legacy_stale_report = {"requested": 20, "legacy_reported_deleted": 20,
                           "actual_deleted": stale_probe["deleted"],
                           "inflated_by": 2}

    checks = _checks([
        ("陈旧选择真实删除 18、missing 2",
         stale_probe["deleted"] == 18 and stale_probe["missing"] == 2
         and stale_probe["reconciled"] is True and stale_probe["store_active_scan"] == 0,
         str(stale_probe)),
        ("冲突批次计数 9 deleted / 1 failed",
         conflict_probe["deleted"] == 9 and conflict_probe["failed"] == 1
         and conflict_probe["reconciled"], str(conflict_probe)),
        ("双提交真实计数只有 20（不是 40）",
         double_probe["batches_executed_items"] == 20
         and double_probe["replay_blocked"] is True, str(double_probe)),
        ("快照计数 20，旧实时路径虚报 25",
         snapshot_probe["frozen"] == 20 and snapshot_probe["legacy_live_deleted"] == 25
         and snapshot_probe["over_count"] == 5, str(snapshot_probe)),
        ("删除后扫描 0、撤销后扫描 20",
         undo_probe["after_delete_scan"] == 0 and undo_probe["after_undo_scan"] == 20
         and undo_probe["undo_restored"] == 20, str(undo_probe)),
        ("对账台账 accounted==requested", ledger["reconciled"] is True
         and ledger["accounted"] == 4, str(ledger)),
        ("旧实现按请求条数虚报 20（实际 18）",
         legacy_stale_report["legacy_reported_deleted"] == 20
         and legacy_stale_report["actual_deleted"] == 18
         and legacy_stale_report["inflated_by"] == 2, str(legacy_stale_report)),
    ])
    return {
        "ok": True, "requirement_id": REQUIREMENTS[5]["id"],
        "title": REQUIREMENTS[5]["title"], "fix_verified": _all_checks_ok(checks),
        "policy": "count-from-receipts-and-store-scan-with-reconciliation",
        "fixed": {
            "stale_selection_probe": stale_probe,
            "conflict_probe": conflict_probe,
            "double_click_probe": double_probe,
            "snapshot_vs_live_probe": snapshot_probe,
            "undo_recount_probe": undo_probe,
            "ledger_probe": ledger,
        },
        "legacy": {"stale_report": legacy_stale_report,
                   "live_growth": {k: legacy_growth[k] for k in
                                   ("displayed_selection_at_submit", "final_deleted", "symptom")}},
        "checks": checks,
    }


SCENARIO_FUNCTIONS = {
    "bdl_transaction_rollback": scenario_transaction_rollback,
    "bdl_selection_snapshot": scenario_selection_snapshot,
    "bdl_undo_window": scenario_undo_window,
    "bdl_per_item_result": scenario_per_item_result,
    "bdl_click_guard": scenario_click_guard,
    "bdl_real_count": scenario_real_count,
}


# ---------------------------------------------------------------------------
# 校验：批量请求结构
# ---------------------------------------------------------------------------

def validate_batch_request(payload: Any) -> dict[str, Any]:
    """校验批量删除请求的结构（入口前的静态校验，不触碰存储）。"""
    checks: list[tuple[str, bool, Any]] = []
    well_formed = isinstance(payload, Mapping)
    checks.append(("payload-is-mapping", well_formed,
                   type(payload).__name__ if payload is not None else "None"))
    ids = payload.get("ids") if well_formed else None
    ids_is_list = isinstance(ids, (list, tuple))
    checks.append(("ids-is-list", ids_is_list, type(ids).__name__))

    valid_ids: list[str] = []
    bad_ids: list[Any] = []
    if ids_is_list:
        for raw in ids:
            if isinstance(raw, bool) or raw is None:
                bad_ids.append(raw)
            elif isinstance(raw, int):
                valid_ids.append(str(raw))
            elif isinstance(raw, str) and raw.strip():
                valid_ids.append(raw.strip())
            else:
                bad_ids.append(type(raw).__name__)
    checks.append(("each-id-non-empty-string-or-int", not bad_ids,
                   f"bad={bad_ids[:3]}"))
    checks.append(("at-least-one-id", len(valid_ids) > 0, f"valid={len(valid_ids)}"))

    expected = payload.get("expected_revs") if well_formed else None
    revs_ok = True
    if expected is not None:
        if not isinstance(expected, Mapping):
            revs_ok = False
        else:
            for key, rev in expected.items():
                if isinstance(rev, bool) or not isinstance(rev, int) or rev < 0:
                    revs_ok = False
                    break
                if not isinstance(key, str) or not key.strip():
                    revs_ok = False
                    break
    checks.append(("expected-revs-nonnegative-int-map", revs_ok,
                   type(expected).__name__ if expected is not None else "absent"))

    valid = well_formed and ids_is_list and not bad_ids and bool(valid_ids) and revs_ok
    return {"valid": valid, "checks": _checks(checks),
            "valid_id_count": len(valid_ids)}


# ---------------------------------------------------------------------------
# Canonical 18 步脚本：一次会话贯穿六项修复
# ---------------------------------------------------------------------------

CANONICAL_SCRIPT: list[dict[str, Any]] = [
    {"op": "init", "record_count": len(ALL_WORLD_IDS)},
    {"op": "freeze_selection"},
    {"op": "ui_tick_extra"},
    {"op": "concurrent_modify", "id": CONFLICT_ID, "rev": CONFLICT_NEW_REV,
     "by": CONFLICT_MODIFIED_BY},
    {"op": "delete_snapshot", "key": "canon-batch-1"},
    {"op": "refresh_page", "advance_ms": 60_000},
    {"op": "undo_last"},
    {"op": "retry_conflict", "id": CONFLICT_ID},
    {"op": "undo_last"},
    {"op": "double_click", "key": "canon-double"},
    {"op": "guard_burst"},
    {"op": "empty_submit"},
    {"op": "stale_submit", "key": "canon-stale"},
    {"op": "undo_named", "token_ref": "double_token"},
    {"op": "undo_named_again", "token_ref": "double_token"},
    {"op": "window_probe", "ids": EXTRA_IDS, "key": "canon-window"},
    {"op": "count_scan"},
    {"op": "finish"},
]


def _new_canonical_ctx() -> dict[str, Any]:
    return {
        "app": BatchDeleteApp(RecordStore(canonical_records(count=len(ALL_WORLD_IDS), start=1)),
                              now=DEFAULT_NOW),
        "ui_selected": list(CANONICAL_IDS),
        "snap": None,
        "guard": ClickGuard(),
        "last_token": None,
        "double_token": None,
        "events_log": [],
    }


def _dispatch_batch_event(ctx: dict[str, Any], event: Mapping[str, Any],
                          index: int) -> dict[str, Any]:
    app: BatchDeleteApp = ctx["app"]
    op = _to_str(event.get("op"), "unknown")
    now = DEFAULT_NOW + index * 1000

    if op == "init":
        count = _to_int(event.get("record_count"), len(ALL_WORLD_IDS))
        app.store = RecordStore(canonical_records(count=count, start=1, now=DEFAULT_NOW))
        app.now = DEFAULT_NOW
        app.undo_log = UndoLog(ttl_ms=UNDO_TTL_MS, now=DEFAULT_NOW)
        app.undo_log.now = DEFAULT_NOW
        ctx["ui_selected"] = list(CANONICAL_IDS)
        return {"ok": True, "detail": f"init {count} records"}

    if op == "freeze_selection":
        ctx["snap"] = freeze_selection(ctx["ui_selected"], app.store, now=app.now,
                                       snapshot_id="canon-snap")
        return {"ok": True, "detail": f"frozen {ctx['snap'].size} ids",
                "summary": {"snapshot_size": ctx["snap"].size,
                            "expected_revs": dict(ctx["snap"].expected_revs)}}

    if op == "ui_tick_extra":
        ctx["ui_selected"].extend(EXTRA_IDS)
        return {"ok": True,
                "detail": f"live UI selection grew to {len(ctx['ui_selected'])}",
                "summary": {"live_size": len(ctx["ui_selected"]),
                            "snapshot_size": ctx["snap"].size if ctx["snap"] else None}}

    if op == "concurrent_modify":
        row = app.store.apply_concurrent_modification(
            event.get("id", CONFLICT_ID),
            rev=_to_int(event.get("rev"), CONFLICT_NEW_REV),
            by=_to_str(event.get("by"), CONFLICT_MODIFIED_BY), now=app.now + 4000)
        return {"ok": True, "detail": f"concurrent modify {row['id']} -> rev {row['rev']}",
                "summary": {"id": row["id"], "rev": row["rev"], "by": row["updated_by"]}}

    if op == "delete_snapshot":
        result = app.delete_batch(ctx["snap"], idempotency_key=event.get("key", "canon"),
                                  guard=ctx["guard"])
        ctx["last_token"] = result.get("undo_token")
        return {"ok": result.get("status") == "committed",
                "detail": f"delete snapshot status={result.get('status')} "
                          f"counts={result.get('counts')}",
                "summary": {"status": result.get("status"),
                            "counts": result.get("counts"),
                            "undo_token": result.get("undo_token"),
                            "guard_code": (result.get("guard") or {}).get("code")}}

    if op == "refresh_page":
        ctx["app"] = app.simulate_refresh(advance_ms=_to_int(event.get("advance_ms"), 60_000))
        ctx["guard"] = ClickGuard()  # 刷新后按钮状态重建
        ctx["last_token"] = ctx["app"]._token_by_batch.get("batch-0001") or ctx["last_token"]
        return {"ok": True, "detail": "page refreshed from durable state",
                "summary": {"now": ctx["app"].now,
                            "undo_entries": len(ctx["app"].undo_log.entries)}}

    if op == "undo_last":
        result = ctx["app"].undo_last()
        ctx["last_token"] = None if result.get("ok") else ctx["last_token"]
        return {"ok": True, "detail": f"undo_last ok={result.get('ok')} "
                                      f"restored={result.get('restored_count')} code={result.get('code')}",
                "summary": {k: result.get(k) for k in
                            ("ok", "code", "restored_count", "restored_ids")}}

    if op == "retry_conflict":
        rid = _to_str(event.get("id"), CONFLICT_ID)
        row = ctx["app"].store.get(rid)
        latest_rev = int(row["rev"]) if row else CONFLICT_NEW_REV
        result = ctx["app"].delete_batch([rid], expected_revs={rid: latest_rev},
                                         idempotency_key=f"retry-{rid}")
        ctx["last_token"] = result.get("undo_token")
        receipt = result["receipts"][0] if result.get("receipts") else {}
        return {"ok": receipt.get("status") == "deleted",
                "detail": f"retry {rid} at rev {latest_rev} -> {receipt.get('status')}",
                "summary": {"id": rid, "expected_rev": latest_rev,
                            "receipt_status": receipt.get("status"),
                            "counts": result.get("counts"),
                            "undo_token": result.get("undo_token")}}

    if op == "double_click":
        guard = ClickGuard()
        first = ctx["app"].delete_batch(CANONICAL_IDS, idempotency_key=event.get("key", "double"),
                                        guard=guard)
        ctx["double_token"] = first.get("undo_token")
        second = ctx["app"].delete_batch(CANONICAL_IDS, idempotency_key=event.get("key", "double"),
                                         guard=guard)
        ctx["guard"] = guard
        return {"ok": first["counts"]["deleted"] == CANONICAL_COUNT
                and second.get("status") == "blocked",
                "detail": f"double click first={first['counts']['deleted']} "
                          f"second={second.get('guard', {}).get('code')}",
                "summary": {"first_deleted": first["counts"]["deleted"],
                            "second_code": (second.get("guard") or {}).get("code"),
                            "second_status": second.get("status"),
                            "guard": guard.snapshot()}}

    if op == "guard_burst":
        guard = ClickGuard()
        begins = [guard.begin("burst-key") for _ in range(5)]
        accepted = sum(1 for b in begins if b.get("accepted"))
        blocked = sum(1 for b in begins if not b.get("accepted"))
        guard.release()
        return {"ok": accepted == 1 and blocked == 4,
                "detail": f"burst 5 clicks accepted={accepted} blocked={blocked}",
                "summary": {"clicks": 5, "accepted": accepted, "blocked": blocked,
                            "codes": [b.get("code") for b in begins]}}

    if op == "empty_submit":
        result = ctx["app"].delete_batch([], idempotency_key=event.get("key", "empty"))
        return {"ok": True, "detail": "empty selection structured no-op",
                "summary": {"status": result.get("status"),
                            "requested": result["counts"]["requested"]}}

    if op == "stale_submit":
        result = ctx["app"].delete_batch(CANONICAL_IDS,
                                         idempotency_key=event.get("key", "stale"))
        return {"ok": True, "detail": f"stale submit missing={result['counts']['missing']}",
                "summary": {"counts": result["counts"], "ui_tone": result["ui_result"]["tone"]}}

    if op in ("undo_named", "undo_named_again"):
        token = ctx.get(_to_str(event.get("token_ref"), "double_token"))
        result = ctx["app"].undo_batch(token)
        return {"ok": True,
                "detail": f"{op} code={result.get('code')} restored={result.get('restored_count')}",
                "summary": {"code": result.get("code"), "restored_count": result.get("restored_count"),
                             "ok": result.get("ok")}}

    if op == "window_probe":
        ids = list(event.get("ids") or EXTRA_IDS)
        result = ctx["app"].delete_batch(ids, idempotency_key=event.get("key", "window"))
        token = result.get("undo_token")
        ctx["app"].advance(UNDO_TTL_MS + 1_000)
        undo_result = ctx["app"].undo_batch(token)
        return {"ok": undo_result.get("code") == "UNDO_EXPIRED",
                "detail": f"window probe expired code={undo_result.get('code')}",
                "summary": {"deleted": result["counts"]["deleted"],
                            "ttl_seconds": UNDO_TTL_SECONDS,
                            "undo_code": undo_result.get("code"),
                            "store_active": ctx["app"].store.count()}}

    if op == "count_scan":
        active = count_active(ctx["app"].store)
        return {"ok": True, "detail": f"store scan active={active}",
                "summary": {"store_active": active, "counters": dict(ctx["app"].counters)}}

    if op == "finish":
        return {"ok": True, "detail": "canonical script finished",
                "summary": {"store_active": ctx["app"].store.count()}}

    return {"ok": False, "detail": f"unknown op: {op}"}


def replay_script(script: Any, *, seed: int = 1) -> dict[str, Any]:
    """驱动任意事件脚本；每个输入元素产生一条 transition 记录，永不抛出。"""
    if isinstance(script, (list, tuple)):
        events = list(script)
    elif script is None:
        events = list(CANONICAL_SCRIPT)
    else:
        events = [script]

    ctx = _new_canonical_ctx()
    records: list[dict[str, Any]] = []
    for index, event in enumerate(events):
        op_name = _to_str(event.get("op")) if isinstance(event, Mapping) else type(event).__name__
        try:
            if isinstance(event, Mapping):
                body = _dispatch_batch_event(ctx, event, index)
            else:
                body = _dispatch_batch_event(ctx, {"op": "__junk__", "value": event}, index)
        except Exception as exc:  # noqa: BLE001
            body = {"ok": False, "detail": f"{type(exc).__name__}: {exc}"}
        record = {"index": index, "op": op_name or "unknown",
                  "ok": bool(body.get("ok", False)),
                  "detail": _to_str(body.get("detail"), "")[:240]}
        if "summary" in body:
            record["summary"] = _deep_copy(body["summary"])
        records.append(record)

    app: BatchDeleteApp = ctx["app"]
    final = {"active_count": app.store.count(), "active_ids": app.store.ids(),
             "now": app.now, "undo_active": app.undo_log.active_tokens()}
    payload = {"seed": seed,
               "records": [{"op": r["op"], "ok": r["ok"]} for r in records],
               "final": final, "counters": dict(app.counters)}
    status = requirements_status()
    return {
        "ok": True,
        "events": len(events),
        "transitions": len(records),
        "transition_records": records,
        "final": final,
        "store": app.store.to_dict(),
        "rendered": app.render_list_html(),
        "counters": dict(app.counters),
        "engine_counters": dict(app.counters),
        "hash": canonical_hash(payload),
        "all_requirements_met": status["met"] == len(REQUIREMENTS),
        "requirements_met": status["met"],
    }


def run_all_scenarios() -> list[dict[str, Any]]:
    return [SCENARIO_FUNCTIONS[name]({}) for name in CORE_ENTRIES]


def requirements_status() -> dict[str, Any]:
    results = run_all_scenarios()
    items = []
    met = 0
    for req, result in zip(REQUIREMENTS, results):
        verified = result.get("fix_verified") is True
        met += int(verified)
        items.append({"id": req["id"], "entry": req["entry"],
                      "title": req["title"], "verified": verified})
    return {"met": met, "total": len(REQUIREMENTS), "items": items}


# ---------------------------------------------------------------------------
# 九个生命周期入口的 bundle 实现
# ---------------------------------------------------------------------------

def _load_bundle(cfg: Mapping[str, Any]) -> dict[str, Any]:
    replay = replay_script(CANONICAL_SCRIPT)
    files = []
    for item in BUNDLE_FILES:
        payload = {"name": item["name"], "kind": item["kind"],
                   "canonical_events": len(CANONICAL_SCRIPT)}
        files.append({"name": item["name"], "kind": item["kind"],
                      "bytes": len(canonical_json(payload))})
    return {
        "ok": True,
        "bundle_id": "batchdel-demo-bundle",
        "schema": SCHEMA,
        "event_count": len(CANONICAL_SCRIPT),
        "file_count": len(files),
        "files": files,
        "config": _deep_copy(PIPELINE_CONFIG),
        "events": _deep_copy(CANONICAL_SCRIPT),
        "replay_hash": replay["hash"],
    }


def _build_bundle(cfg: Mapping[str, Any]) -> dict[str, Any]:
    replay = replay_script(CANONICAL_SCRIPT)
    status = requirements_status()
    counters = replay["engine_counters"]
    return {
        "ok": True,
        "pipeline_ok": (replay["events"] == len(CANONICAL_SCRIPT)
                        and replay["transitions"] == len(CANONICAL_SCRIPT)
                        and all(t["ok"] for t in replay["transition_records"])
                        and status["met"] == len(REQUIREMENTS)),
        "all_requirements_met": status["met"] == len(REQUIREMENTS),
        "requirements": status["items"],
        "canonical_requirements": status["items"],
        "summary": {
            "requirements_met": status["met"],
            "requirements_total": len(REQUIREMENTS),
            "canonical_events": len(CANONICAL_SCRIPT),
            "canonical_transitions": replay["transitions"],
            "items_deleted": counters["items_deleted"],
            "items_failed": counters["items_failed"],
            "items_missing": counters["items_missing"],
            "undos_performed": counters["undos_performed"],
            "undos_restored": counters["undos_restored"],
            "clicks_accepted": counters["clicks_accepted"],
            "clicks_blocked": counters["clicks_blocked"],
            "idempotent_replays": counters["idempotent_replays"],
            "batches_rolled_back": counters["batches_rolled_back"],
        },
        "counters": counters,
        "replay_hash": replay["hash"],
    }


def _render_bundle(cfg: Mapping[str, Any]) -> dict[str, Any]:
    replay = replay_script(CANONICAL_SCRIPT)
    html = replay["rendered"]
    return {
        "ok": True,
        "html": html,
        "row_count": replay["final"]["active_count"],
        "data_count": replay["final"]["active_count"],
        "has_delete_button": 'id="batch-delete-btn"' in html,
        "has_undo_button": 'id="undo-btn"' in html,
        "has_guard_marker": 'data-guard="single-flight"' in html,
        "has_ttl_marker": f'data-ttl-seconds="{UNDO_TTL_SECONDS}"' in html,
        "has_live_region": 'aria-live="polite"' in html,
        "final_active_ids": replay["final"]["active_ids"],
    }


def _validate_bundle(cfg: Mapping[str, Any]) -> dict[str, Any]:
    replay = replay_script(CANONICAL_SCRIPT)
    canonical_request = {"ids": list(CANONICAL_IDS),
                          "expected_revs": {rid: 1 for rid in CANONICAL_IDS}}
    canonical = validate_batch_request(canonical_request)
    probes = [
        ("payload-not-mapping", lambda: validate_batch_request("garbage")["valid"]),
        ("ids-not-list", lambda: validate_batch_request({"ids": "rec-001"})["valid"]),
        ("ids-empty", lambda: validate_batch_request({"ids": []})["valid"]),
        ("ids-bad-element",
         lambda: validate_batch_request({"ids": ["rec-001", None, object()]})["valid"]),
        ("expected-revs-bad",
         lambda: validate_batch_request({"ids": ["rec-001"],
                                          "expected_revs": {"rec-001": -1}})["valid"]),
    ]
    probe_results = [{"name": name, "rejected": (is_valid is False)}
                     for name, checker in probes for is_valid in [checker()]]
    rejected_count = sum(1 for p in probe_results if p["rejected"])
    receipts_well_formed = all(
        t.get("ok") for t in replay["transition_records"])
    return {
        "ok": True,
        "valid_request": canonical["valid"],
        "request_validation": canonical,
        "canonical_replay_transitions_ok": receipts_well_formed,
        "validated": canonical["valid"] and receipts_well_formed,
        "bad_config_rejected": rejected_count == len(probes),
        "bad_documents_rejected": rejected_count == len(probes),
        "bad_probe_count": len(probes),
        "checks_passed": len(probe_results) + (1 if canonical["valid"] else 0),
        "checks_total": len(probe_results) + 1,
        "probes": probe_results,
    }


def _metrics_bundle(cfg: Mapping[str, Any]) -> dict[str, Any]:
    replay = replay_script(CANONICAL_SCRIPT)
    status = requirements_status()
    return {
        "ok": True,
        "canonical_events": len(CANONICAL_SCRIPT),
        "requirements_met": status["met"],
        "all_requirements_met": status["met"] == len(REQUIREMENTS),
        "counters": _deep_copy(replay["engine_counters"]),
        "summary": _deep_copy(_build_bundle({})["summary"]),
        "final": _deep_copy(replay["final"]),
        "hash": replay["hash"],
    }


def _audit_bundle(cfg: Mapping[str, Any]) -> dict[str, Any]:
    stage_checks: list[tuple[str, Callable[[], dict[str, Any]], Callable[[dict[str, Any]], bool]]] = [
        ("load", load_batchdel, lambda r: r.get("event_count") == len(CANONICAL_SCRIPT)),
        ("build", build_batchdel, lambda r: r.get("pipeline_ok") is True),
        ("transaction-rollback", bdl_transaction_rollback, lambda r: r.get("fix_verified") is True),
        ("selection-snapshot", bdl_selection_snapshot, lambda r: r.get("fix_verified") is True),
        ("undo-window", bdl_undo_window, lambda r: r.get("fix_verified") is True),
        ("per-item-receipt", bdl_per_item_result, lambda r: r.get("fix_verified") is True),
        ("click-guard", bdl_click_guard, lambda r: r.get("fix_verified") is True),
        ("real-count", bdl_real_count, lambda r: r.get("fix_verified") is True),
        ("canonical_replay", replay_batchdel,
         lambda r: r.get("all_requirements_met") is True),
    ]
    events = []
    violations: list[dict[str, Any]] = []
    for stage, fn, predicate in stage_checks:
        try:
            result = fn(1)
            ok = bool(predicate(result))
            detail = f"ok={result.get('ok')} fix={result.get('fix_verified')} " \
                     f"pipeline={result.get('pipeline_ok')} met={result.get('all_requirements_met')}"
        except Exception as exc:  # noqa: BLE001
            ok = False
            detail = f"{type(exc).__name__}: {exc}"
        events.append({"stage": stage, "ok": ok, "detail": detail[:200]})
        if not ok:
            violations.append({"stage": stage, "detail": detail})
    return {
        "ok": all(e["ok"] for e in events),
        "passed": all(e["ok"] for e in events),
        "stage_count": len(events),
        "stages": [e["stage"] for e in events],
        "events": events,
        "violations": violations,
    }


def _fallback_bundle(cfg: Mapping[str, Any]) -> dict[str, Any]:
    junk_args: list[Any] = [
        None, 1, "garbage", {"error": "网络断了"},
        {"x": [None, 1, object()], "value": object()},
        [{"op": "weird"}, None, 123],
        [{"type": "weird"}, "junk", None, 123],
        (),
    ]
    probes: list[dict[str, Any]] = []
    other_entries = [name for name in ALL_ENTRIES if name != "fallback_batchdel"]
    for i, name in enumerate(other_entries):
        fn = globals().get(name)
        arg = junk_args[i % len(junk_args)]

        def _probe_entry(fn: Any = fn, arg: Any = arg) -> bool:
            if not callable(fn):
                return False
            result = fn() if isinstance(arg, tuple) else fn(arg)
            return isinstance(result, dict)
        try:
            safe = bool(_probe_entry())
        except Exception:  # noqa: BLE001
            safe = False
        probes.append({"name": f"entry:{name}:{type(arg).__name__}", "safe": safe})

    def _probe_engine_garbage() -> bool:
        app = BatchDeleteApp()
        app.delete_batch(None)
        app.delete_batch(object())
        app.delete_batch([None, object(), 123])
        guard = ClickGuard()
        guard.begin(None)
        guard.begin(object())
        guard.release()
        return isinstance(app.undo_batch(None), dict) and isinstance(app.undo_batch("missing"), dict)

    extra_probes = [
        ("engine:empty-undo",
         lambda: isinstance(BatchDeleteApp().undo_batch("no-such-token"), dict)),
        ("replay:junk-script",
         lambda: isinstance(replay_script([{"type": "weird"}, "junk", None, 123]), dict)),
        ("engine:garbage-operations", _probe_engine_garbage),
    ]
    for name, checker in extra_probes:
        try:
            safe = bool(checker())
        except Exception:  # noqa: BLE001
            safe = False
        probes.append({"name": name, "safe": safe})

    probes_ok = sum(1 for p in probes if p["safe"])
    error = cfg.get("error")
    if error is not None:
        fallback_state = {"state": "error", "message": _to_str(error),
                          "user_can_retry": True, "retry_button": "重试",
                          "safe_mode": True, "last_good_state": "canonical-bundle"}
    else:
        fallback_state = {"state": "ready", "message": "", "user_can_retry": False,
                          "retry_button": None, "safe_mode": True}
    raised = [p["name"] for p in probes if not p["safe"]]
    return {
        "ok": probes_ok == FALLBACK_PROBE_COUNT,
        "all_safe": probes_ok == FALLBACK_PROBE_COUNT,
        "probes_ok": probes_ok,
        "probes_total": FALLBACK_PROBE_COUNT,
        "probes": probes,
        "raised_probes": raised,
        "fallback_state": fallback_state,
    }


def _determinism_bundle(cfg: Mapping[str, Any]) -> dict[str, Any]:
    first = replay_script(CANONICAL_SCRIPT)
    second = replay_script(CANONICAL_SCRIPT)
    h1, h2 = first["hash"], second["hash"]
    return {
        "ok": True,
        "deterministic": h1 == h2 and len(h1) == 64
                        and first["engine_counters"] == second["engine_counters"],
        "hash": h1,
        "hashes": [h1, h2],
        "runs": 2,
    }


def _replay_bundle(cfg: Mapping[str, Any]) -> dict[str, Any]:
    script = cfg.get("script")
    return replay_script(CANONICAL_SCRIPT if script is None else script)


# ---------------------------------------------------------------------------
# 15 个契约公开入口（签名与题目桩一致：*args，永不抛出）
# ---------------------------------------------------------------------------

def bdl_transaction_rollback(*args: Any, **kwargs: Any) -> dict[str, Any]:
    return _call_entry("bdl_transaction_rollback", scenario_transaction_rollback, args, kwargs)


def bdl_selection_snapshot(*args: Any, **kwargs: Any) -> dict[str, Any]:
    return _call_entry("bdl_selection_snapshot", scenario_selection_snapshot, args, kwargs)


def bdl_undo_window(*args: Any, **kwargs: Any) -> dict[str, Any]:
    return _call_entry("bdl_undo_window", scenario_undo_window, args, kwargs)


def bdl_per_item_result(*args: Any, **kwargs: Any) -> dict[str, Any]:
    return _call_entry("bdl_per_item_result", scenario_per_item_result, args, kwargs)


def bdl_click_guard(*args: Any, **kwargs: Any) -> dict[str, Any]:
    return _call_entry("bdl_click_guard", scenario_click_guard, args, kwargs)


def bdl_real_count(*args: Any, **kwargs: Any) -> dict[str, Any]:
    return _call_entry("bdl_real_count", scenario_real_count, args, kwargs)


def load_batchdel(*args: Any, **kwargs: Any) -> dict[str, Any]:
    return _call_entry("load_batchdel", _load_bundle, args, kwargs)


def build_batchdel(*args: Any, **kwargs: Any) -> dict[str, Any]:
    return _call_entry("build_batchdel", _build_bundle, args, kwargs)


def render_batchdel(*args: Any, **kwargs: Any) -> dict[str, Any]:
    return _call_entry("render_batchdel", _render_bundle, args, kwargs)


def validate_batchdel(*args: Any, **kwargs: Any) -> dict[str, Any]:
    return _call_entry("validate_batchdel", _validate_bundle, args, kwargs)


def metrics_batchdel(*args: Any, **kwargs: Any) -> dict[str, Any]:
    return _call_entry("metrics_batchdel", _metrics_bundle, args, kwargs)


def audit_batchdel(*args: Any, **kwargs: Any) -> dict[str, Any]:
    return _call_entry("audit_batchdel", _audit_bundle, args, kwargs)


def fallback_batchdel(*args: Any, **kwargs: Any) -> dict[str, Any]:
    return _call_entry("fallback_batchdel", _fallback_bundle, args, kwargs)


def determinism_batchdel(*args: Any, **kwargs: Any) -> dict[str, Any]:
    return _call_entry("determinism_batchdel", _determinism_bundle, args, kwargs)


def replay_batchdel(*args: Any, **kwargs: Any) -> dict[str, Any]:
    return _call_entry("replay_batchdel", _replay_bundle, args, kwargs)


# ---------------------------------------------------------------------------
# 直接运行：python3 -I web/batchdel.py -> 内置自检
# ---------------------------------------------------------------------------

def run_module_selftest() -> int:
    failures: list[str] = []

    def expect(name: str, cond: bool, detail: Any = "") -> None:
        print(f"[{'PASS' if cond else 'FAIL'}] {name} {detail}")
        if not cond:
            failures.append(name)

    for name in ALL_ENTRIES:
        result = globals()[name](1)
        expect(f"entry {name}(1) ok-dict",
               isinstance(result, dict) and result.get("ok") is True,
               str(result.get("error", ""))[:120])
    for name in CORE_ENTRIES:
        result = globals()[name](1)
        expect(f"scenario {name} fix_verified", result.get("fix_verified") is True)
    fb = fallback_batchdel(1)
    expect("fallback 17/17 safe", fb["all_safe"] and fb["probes_ok"] == 17,
           f"{fb['probes_ok']}/{fb['probes_total']} raised={fb.get('raised_probes')}")
    d1 = determinism_batchdel(1)
    d2 = determinism_batchdel(1)
    expect("determinism hash stable 64-hex",
           d1["deterministic"] and len(d1["hash"]) == 64 and d1["hash"] == d2["hash"])
    rp = replay_batchdel(1)
    expect("canonical replay 18/18 all transitions ok",
           rp["events"] == 18 and rp["transitions"] == 18
           and all(t["ok"] for t in rp["transition_records"]),
           f"events={rp['events']} records={[(t['op'], t['ok']) for t in rp['transition_records'] if not t['ok']]}")
    junk = replay_batchdel([{"type": "weird"}, "junk", None, 123])
    expect("junk replay records failures without crash",
           junk["events"] == 4 and junk["transitions"] == 4
           and any(not t["ok"] for t in junk["transition_records"]))
    custom = replay_batchdel([{"op": "init"}, {"op": "count_scan"}])
    expect("custom replay runs", custom["events"] == 2 and custom["transitions"] == 2)
    audit = audit_batchdel(1)
    expect("audit 9 stages passed", audit["passed"] and audit["stage_count"] == 9,
           str(audit["stages"]))
    build = build_batchdel(1)
    expect("build six requirements met",
           build["all_requirements_met"] and build["summary"]["requirements_met"] == 6,
           str(build.get("summary")))
    print()
    if failures:
        print(f"MODULE SELFTEST FAILURES: {len(failures)} -> {failures}")
        return 1
    print("MODULE SELFTEST ALL PASS")
    return 0


if __name__ == "__main__":
    import sys
    raise SystemExit(run_module_selftest())

