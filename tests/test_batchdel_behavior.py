"""pairwise-batch-delete-undo 六项修复的行为测试。

仓库自带的 ``tests/test_batchdel.py`` 只有 15 个 ``fn(1) is not None`` 契约
用例；本文件直接驱动 ``web.batchdel`` 的公开引擎与六个场景入口，按工单
五条现象逐条核验不变量：

1. 删除按事务回滚：20 条一批删除后一次撤销恢复全部；第 11 条存储故障时
   整批回滚，20 条全在；旧实现撤销缓冲只留一半，恢复 10/20。
2. 选择按快照冻结：提交瞬间固化 20 个 id；删除途中新增勾选 5 条不进入
   批次，快照对源列表后续篡改免疫。
3. 撤销按限时保留：凭证可序列化、刷新后窗口内仍可撤销；TTL 边界精确；
   落盘往返可用；过期结构化失效。
4. 失败按逐条回执：版本冲突那条返回 VERSION_CONFLICT 与 expected/actual
   版本、修改人；聚合 9 成功 1 失败，文案不谎报全部成功；刷新重试可补删。
5. 按钮按防重入：在途连点只放行一次，同幂等键重复提交返回缓存结果；
   空选择/陈旧选择是结构化 no-op；异常路径守卫释放。
6. 结果按真实统计：计数来自回执与存储扫描并对账，陈旧选择、冲突、双提交、
   撤销后重扫等场景数字全部真实。

纯标准库 + pytest，``python -m pytest -q`` 即可运行。
"""

from __future__ import annotations

import json
import random
import tempfile
from pathlib import Path

import pytest

import web.batchdel as mod


# ---------------------------------------------------------------------------
# 0. 入口契约与脏输入韧性
# ---------------------------------------------------------------------------

def test_entry_registry_is_fifteen():
    assert mod.ALL_ENTRIES == mod.ENTRY_NAMES
    assert len(mod.ALL_ENTRIES) == 15
    assert len(mod.CORE_ENTRIES) == 6
    assert len(mod.LIFECYCLE_ENTRIES) == 9
    assert [r["id"] for r in mod.REQUIREMENTS] == [
        "transaction-rollback", "selection-snapshot", "undo-window",
        "per-item-receipt", "click-guard", "real-count"]


@pytest.mark.parametrize("name", mod.ALL_ENTRIES)
def test_entry_one_returns_ok_json_dict(name):
    r = getattr(mod, name)(1)
    assert isinstance(r, dict)
    assert r.get("ok") is True
    json.dumps(r, ensure_ascii=False)  # 全部返回值必须 JSON 可序列化


@pytest.mark.parametrize("name", mod.CORE_ENTRIES)
def test_core_scenario_fix_verified(name):
    r = getattr(mod, name)(1)
    assert r["fix_verified"] is True
    assert r["requirement_id"]
    assert r["fixed"] and r["legacy"] and r["checks"]
    assert all(c["ok"] for c in r["checks"])


DIRTY_PAYLOADS = [
    None, "not json", '{"ids": [1]}', [1, 2, 3], object(),
    {"events": [None, 1, {"a": object()}]}, True, 3.5, 0, -1, [], (),
]


@pytest.mark.parametrize("name", mod.ALL_ENTRIES)
@pytest.mark.parametrize("payload", DIRTY_PAYLOADS)
def test_entries_never_raise_on_garbage(name, payload):
    fn = getattr(mod, name)
    r = fn(payload)
    assert isinstance(r, dict)
    assert fn() is not None


# ---------------------------------------------------------------------------
# 1. 删除按事务回滚
# ---------------------------------------------------------------------------

def test_transaction_scenario_evidence():
    r = mod.bdl_transaction_rollback(1)
    assert r["fix_verified"] is True
    happy = r["fixed"]["happy_path"]
    assert happy["requested"] == 20 and happy["deleted"] == 20
    assert happy["undo_restored"] == 20 and happy["restored_all_ids"] is True
    assert happy["fields_intact"] is True
    assert happy["second_undo_code"] == "UNDO_ALREADY_USED"
    fault = r["fixed"]["fault_rollback"]
    assert fault["failure_at_index"] == 10
    assert fault["failure_at_id"] == "rec-011"
    assert fault["removed_before_fault"] == 10
    assert fault["rolled_back_restored"] == 10
    assert fault["active_after_rollback"] == 20
    assert fault["undo_token_issued"] is False
    legacy = r["legacy"]
    assert legacy["deleted"] == 20 and legacy["undo_restored"] == 10
    assert legacy["still_missing_count"] == 10


def test_engine_atomic_delete_and_full_undo_restores_fields():
    store = mod.RecordStore(mod.canonical_records())
    app = mod.BatchDeleteApp(store)
    original = {r["id"]: dict(r) for r in store.list_records()}
    result = app.delete_batch(mod.CANONICAL_IDS, idempotency_key="t1")
    assert result["status"] == "committed"
    assert result["counts"]["deleted"] == 20
    assert store.count() == 0
    undo = app.undo_batch(result["undo_token"])
    assert undo["code"] == "OK" and undo["restored_count"] == 20
    assert store.count() == 20
    for rid, rec in original.items():
        assert store.get(rid) == rec
    again = app.undo_batch(result["undo_token"])
    assert again["code"] == "UNDO_ALREADY_USED"


def test_engine_system_fault_rolls_back_everything():
    store = mod.RecordStore(mod.canonical_records())
    app = mod.BatchDeleteApp(store)

    def fault(rid, index, _app):
        if index == 10:
            raise mod.StoreUnavailable("boom at rec-011")

    result = app.delete_batch(mod.CANONICAL_IDS, idempotency_key="t-fault", fault=fault)
    assert result["status"] == "rolled_back"
    assert result["committed"] is False
    assert result["undo_token"] is None
    assert result["rollback"]["restored_by_rollback"] == 10
    assert store.count() == 20
    assert all(store.has(rid) for rid in mod.CANONICAL_IDS)


# ---------------------------------------------------------------------------
# 2. 选择按快照冻结
# ---------------------------------------------------------------------------

def test_snapshot_scenario_evidence():
    r = mod.bdl_selection_snapshot(1)
    assert r["fix_verified"] is True
    f = r["fixed"]
    assert f["snapshot"]["size"] == 20
    assert f["growth_event"]["live_size_after"] == 25
    assert f["growth_event"]["snapshot_size"] == 20
    assert f["deleted_count"] == 20
    assert set(f["deleted_ids"]) == set(mod.CANONICAL_IDS)
    assert all(f["extra_ids_kept"].values())
    assert f["store_active_after"] == 5
    assert f["immutability_probe"]["size_unchanged"] is True
    assert f["dedupe_probe"]["ids"] == ["rec-001", "rec-002", "123"]
    assert r["legacy"]["final_deleted"] == 25
    assert len(r["legacy"]["extra_ids_deleted"]) == 5


def test_snapshot_is_frozen_and_deduped():
    store = mod.RecordStore(mod.canonical_records(count=25, start=1))
    selection = list(mod.CANONICAL_IDS) + ["rec-001", None, 7]
    snap = mod.freeze_selection(selection, store, snapshot_id="s")
    assert snap.size == 21  # 20 unique + "7"
    assert snap.ids[:3] == ("rec-001", "rec-002", "rec-003")
    assert "7" in snap.id_set
    selection.append("rec-999")
    selection.clear()
    assert snap.size == 21 and "rec-999" not in snap.id_set
    assert isinstance(snap.id_set, frozenset)


def test_midflight_selection_growth_does_not_enter_batch():
    store = mod.RecordStore(mod.canonical_records(count=25, start=1))
    app = mod.BatchDeleteApp(store)
    live = list(mod.CANONICAL_IDS)
    snap = mod.freeze_selection(live, store)

    def progress(rid, index, _app):
        if index == 5:
            live.extend(mod.EXTRA_IDS)

    result = app.delete_batch(snap, idempotency_key="growth", fault=progress)
    assert result["counts"]["deleted"] == 20
    assert result["snapshot_ids"] == mod.CANONICAL_IDS
    assert store.count() == 5
    assert all(store.has(rid) for rid in mod.EXTRA_IDS)


# ---------------------------------------------------------------------------
# 3. 撤销按限时保留
# ---------------------------------------------------------------------------

def test_undo_window_scenario_evidence():
    r = mod.bdl_undo_window(1)
    assert r["fix_verified"] is True
    f = r["fixed"]
    assert r["ttl_seconds"] == 300
    rp = f["refresh_probe"]
    assert rp["survives_refresh"] is True
    assert rp["undo_entry_persisted"] is True
    assert rp["undo_after_refresh_restored"] == 20
    b = f["ttl_boundary_probes"]
    assert b["within_1ms"]["ok"] is True and b["within_1ms"]["restored"] == 20
    assert b["at_expiry"]["code"] == "UNDO_EXPIRED"
    assert b["after_1ms"]["code"] == "UNDO_EXPIRED"
    assert b["after_1ms"]["store_active"] == 0
    assert f["custom_ttl_probe"]["at_9s_ok"] is True
    assert f["custom_ttl_probe"]["at_11s_code"] == "UNDO_EXPIRED"
    assert f["file_roundtrip_probe"]["survives_disk_roundtrip"] is True
    assert r["legacy"]["undo_entry_available_after_refresh"] is False


def test_refresh_reload_keeps_undo_ticket():
    app = mod.BatchDeleteApp(mod.RecordStore(mod.canonical_records()))
    result = app.delete_batch(mod.CANONICAL_IDS, idempotency_key="r")
    token = result["undo_token"]
    reloaded = app.simulate_refresh(advance_ms=120_000)
    assert reloaded.undo_log.status_of(token) == "active"
    u = reloaded.undo_batch(token)
    assert u["restored_count"] == 20
    assert reloaded.store.count() == 20


def test_undo_ttl_boundaries_and_disk_roundtrip():
    app = mod.BatchDeleteApp(mod.RecordStore(mod.canonical_records()))
    r = app.delete_batch(mod.CANONICAL_IDS, idempotency_key="ttl")
    app.advance(mod.UNDO_TTL_MS + 1)
    assert app.undo_batch(r["undo_token"])["code"] == "UNDO_EXPIRED"

    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "state.json"
        disk = mod.BatchDeleteApp(mod.RecordStore(mod.canonical_records()))
        dr = disk.delete_batch(mod.CANONICAL_IDS, idempotency_key="disk")
        disk.persist_to_path(path)
        loaded = mod.BatchDeleteApp.load_from_path(path, now=mod.DEFAULT_NOW + 10_000)
        assert loaded.undo_batch(dr["undo_token"])["restored_count"] == 20


def test_unknown_and_used_tokens_are_structured():
    app = mod.BatchDeleteApp()
    assert app.undo_batch("nope")["code"] == "UNDO_NOT_FOUND"
    r = app.delete_batch(mod.CANONICAL_IDS, idempotency_key="u")
    assert app.undo_batch(r["undo_token"])["ok"] is True
    assert app.undo_batch(r["undo_token"])["code"] == "UNDO_ALREADY_USED"


# ---------------------------------------------------------------------------
# 4. 失败按逐条回执
# ---------------------------------------------------------------------------

def test_per_item_scenario_evidence():
    r = mod.bdl_per_item_result(1)
    assert r["fix_verified"] is True
    f = r["fixed"]
    assert f["counts"]["requested"] == 10
    assert f["counts"]["deleted"] == 9
    assert f["counts"]["failed"] == 1
    assert f["counts"]["reconciled"] is True
    cr = f["conflict_receipt"]
    assert cr["id"] == "p-07"
    assert cr["code"] == "VERSION_CONFLICT"
    assert cr["expected_rev"] == 1 and cr["actual_rev"] == 2
    assert cr["modified_by"] == "user-other"
    assert f["ui_result"]["all_success"] is False
    assert "9 条成功" in f["ui_result"]["title"]
    assert f["undo_succeeded_subset"]["restored"] == 9
    assert f["retry_after_refresh"]["receipt"]["status"] == "deleted"
    assert f["big20_probe"] == {"requested": 20, "deleted": 19, "failed": 1,
                                 "conflict_id": "rec-007"}
    leg = r["legacy"]
    assert leg["ui_all_success"] is True
    assert leg["reported_success"] == 10 and leg["actual_deleted"] == 9
    assert leg["conflict_still_active"] is True


def test_optimistic_conflict_receipt_and_retry():
    ids = [f"p-{i:02d}" for i in range(1, 11)]
    store = mod.RecordStore([mod.make_record(i, rev=1) for i in ids])
    snap = mod.freeze_selection(ids, store)
    store.apply_concurrent_modification("p-07", rev=2, by="bob")
    app = mod.BatchDeleteApp(store, now=mod.DEFAULT_NOW + 1000)
    result = app.delete_batch(snap, idempotency_key="c")
    by_id = {rc["id"]: rc for rc in result["receipts"]}
    assert by_id["p-07"]["status"] == "failed"
    assert by_id["p-07"]["code"] == "VERSION_CONFLICT"
    assert sum(rc["status"] == "deleted" for rc in result["receipts"]) == 9
    assert store.has("p-07") and store.get("p-07")["rev"] == 2
    # 刷新后按新版本重试成功。
    retry = app.delete_batch(["p-07"], expected_revs={"p-07": 2},
                             idempotency_key="retry")
    assert retry["receipts"][0]["status"] == "deleted"
    assert store.count() == 0


# ---------------------------------------------------------------------------
# 5. 按钮按防重入
# ---------------------------------------------------------------------------

def test_click_guard_scenario_evidence():
    r = mod.bdl_click_guard(1)
    assert r["fix_verified"] is True
    f = r["fixed"]
    assert f["inflight_probe"]["first"]["accepted"] is True
    assert f["inflight_probe"]["in_flight_right_after_first"] is True
    assert f["inflight_probe"]["second_same_key"]["code"] == "CLICK_GUARD_IN_FLIGHT"
    assert f["inflight_probe"]["second_other_key"]["accepted"] is False
    assert f["inflight_probe"]["inflight_extra_blocked"] == 5
    assert f["burst_probe"]["accepted"] == 1 and f["burst_probe"]["blocked"] == 4
    ir = f["idempotent_resubmit"]
    assert ir["first_deleted"] == 20
    assert ir["second_code"] == "IDEMPOTENT_REPLAY"
    assert ir["counters"]["idempotent_replays"] == 1
    assert f["empty_selection_probe"]["counts"]["requested"] == 0
    ss = f["stale_selection_probe"]
    assert ss["first_real_deleted"] == 20
    assert ss["counts"]["missing"] == 20 and ss["counts"]["deleted"] == 0
    assert f["error_release_probe"]["guard_in_flight_after"] is False
    assert r["legacy"]["second_error_message"] == "没有可删除的项"


def test_guard_single_flight_and_idempotent_key():
    guard = mod.ClickGuard()
    assert guard.begin("k")["accepted"] is True
    assert guard.begin("k")["code"] == "CLICK_GUARD_IN_FLIGHT"
    assert guard.begin("other")["code"] == "CLICK_GUARD_IN_FLIGHT"
    guard.release()
    assert guard.begin("k")["accepted"] is True  # release 后可再次使用
    guard.complete("k", {"batch_id": "b1", "status": "committed", "deleted": 3})
    replay = guard.begin("k")
    assert replay["code"] == "IDEMPOTENT_REPLAY"
    assert replay["cached_batch_id"] == "b1"


def test_guarded_double_submit_deletes_once():
    guard = mod.ClickGuard()
    app = mod.BatchDeleteApp(mod.RecordStore(mod.canonical_records()))
    r1 = app.delete_batch(mod.CANONICAL_IDS, idempotency_key="same", guard=guard)
    r2 = app.delete_batch(mod.CANONICAL_IDS, idempotency_key="same", guard=guard)
    assert r1["counts"]["deleted"] == 20
    assert r2["status"] == "blocked"
    assert r2["guard"]["code"] == "IDEMPOTENT_REPLAY"
    assert app.counters["items_deleted"] == 20
    assert app.counters["clicks_blocked"] == 1


def test_guard_releases_when_runner_raises():
    guard = mod.ClickGuard()
    app = mod.BatchDeleteApp(mod.RecordStore(mod.canonical_records()))
    r = app.delete_batch(object(), idempotency_key="bad", guard=guard)
    assert r["status"] == "error"
    assert guard.in_flight is False


# ---------------------------------------------------------------------------
# 6. 结果按真实统计
# ---------------------------------------------------------------------------

def test_real_count_scenario_evidence():
    r = mod.bdl_real_count(1)
    assert r["fix_verified"] is True
    f = r["fixed"]
    assert f["stale_selection_probe"] == {
        "requested": 20, "deleted": 18, "missing": 2,
        "reconciled": True, "store_active_scan": 0}
    assert f["conflict_probe"]["deleted"] == 9
    assert f["conflict_probe"]["failed"] == 1
    assert f["double_click_probe"]["batches_executed_items"] == 20
    assert f["double_click_probe"]["replay_blocked"] is True
    assert f["snapshot_vs_live_probe"] == {
        "frozen": 20, "legacy_live_deleted": 25, "over_count": 5}
    assert f["undo_recount_probe"]["after_delete_scan"] == 0
    assert f["undo_recount_probe"]["after_undo_scan"] == 20
    assert f["ledger_probe"]["reconciled"] is True
    assert r["legacy"]["stale_report"]["actual_deleted"] == 18
    assert r["legacy"]["stale_report"]["legacy_reported_deleted"] == 20


def test_reconcile_counts_invariant_randomized():
    rng = random.Random(20261207)
    for _ in range(300):
        n = rng.randint(0, 40)
        receipts = []
        for _ in range(n):
            receipts.append({"status": rng.choices(
                ["deleted", "failed", "missing"], weights=[8, 1, 1])[0]})
        counts = mod.reconcile_counts(receipts, requested=n)
        assert counts["reconciled"] is True
        assert counts["accounted"] == n
        assert counts["deleted"] == sum(r["status"] == "deleted" for r in receipts)


def test_randomized_batch_delete_undo_roundtrip():
    """随机规模/随机冲突：删除后撤销必须等量、字段原样恢复。"""
    rng = random.Random(424242)
    for trial in range(60):
        n = rng.randint(1, 60)
        ids = [f"r-{trial}-{i:03d}" for i in range(n)]
        records = [mod.make_record(rid, rev=1) for rid in ids]
        store = mod.RecordStore(records)
        app = mod.BatchDeleteApp(store, now=mod.DEFAULT_NOW + trial)
        # 随机把若干记录改成新版本，制造乐观冲突。
        conflict_ids = rng.sample(ids, rng.randint(0, min(5, n)))
        for cid in conflict_ids:
            store.apply_concurrent_modification(cid, rev=2, by="other")
        snap = mod.freeze_selection(ids, store)  # 固化 rev=2 的最新版本
        result = app.delete_batch(snap, idempotency_key=f"trial-{trial}")
        deleted = result["counts"]["deleted"]
        failed = result["counts"]["failed"]
        assert deleted + failed == n
        assert store.count() == failed  # 冲突项保留
        if deleted:
            u = app.undo_batch(result["undo_token"])
            assert u["restored_count"] == deleted
            assert store.count() == n  # 全部回来（含从未删除的冲突项）
            for rid in ids:
                assert store.has(rid)


# ---------------------------------------------------------------------------
# 7. 流水线：load/build/render/validate/metrics/audit/fallback/det/replay
# ---------------------------------------------------------------------------

def test_pipeline_build_and_replay():
    b = mod.build_batchdel(1)
    assert b["ok"] is True
    assert b["pipeline_ok"] is True
    assert b["all_requirements_met"] is True
    assert b["summary"]["requirements_met"] == 6
    assert b["summary"]["canonical_events"] == 18

    rp = mod.replay_batchdel(1)
    assert rp["events"] == 18 and rp["transitions"] == 18
    assert all(t["ok"] for t in rp["transition_records"])
    assert rp["all_requirements_met"] is True
    # canonical 时间线的真实计数（见 web/batchdel.py CANONICAL_SCRIPT）。
    c = rp["counters"]
    assert c["items_deleted"] == 45      # 19 + 1 重试 + 20 双击首提 + 5 窗口探针
    assert c["items_failed"] == 1       # rec-007 版本冲突
    assert c["items_missing"] == 20     # 刷新后陈旧提交
    assert c["undos_performed"] == 3
    assert c["undos_restored"] == 40    # 19 + 1 + 20
    assert c["undo_expired"] == 1
    assert c["idempotent_replays"] == 1
    assert rp["final"]["active_count"] == 20
    assert rp["final"]["active_ids"] == mod.CANONICAL_IDS
    assert len(rp["hash"]) == 64


def test_pipeline_render_validate_audit_metrics_load():
    rv = mod.render_batchdel(1)
    assert rv["row_count"] == 20
    assert rv["has_delete_button"] and rv["has_undo_button"]
    assert rv["has_guard_marker"] and rv["has_ttl_marker"] and rv["has_live_region"]
    assert 'data-count="20"' in rv["html"]

    v = mod.validate_batchdel(1)
    assert v["validated"] is True
    assert v["bad_config_rejected"] is True
    assert v["bad_probe_count"] == 5
    assert all(p["rejected"] for p in v["probes"])

    a = mod.audit_batchdel(1)
    assert a["passed"] is True and a["stage_count"] == 9
    assert a["stages"] == [
        "load", "build", "transaction-rollback", "selection-snapshot",
        "undo-window", "per-item-receipt", "click-guard", "real-count",
        "canonical_replay"]
    assert a["violations"] == []

    m = mod.metrics_batchdel(1)
    assert m["requirements_met"] == 6
    assert m["counters"]["items_deleted"] == 45

    ld = mod.load_batchdel(1)
    assert ld["event_count"] == 18 and ld["file_count"] == 6
    assert len(ld["files"]) == 6
    assert all(ld["config"][k] for k in mod.PIPELINE_STAGES)


def test_pipeline_fallback_and_determinism():
    fb = mod.fallback_batchdel(1)
    assert fb["all_safe"] is True
    assert fb["probes_ok"] == fb["probes_total"] == 17
    assert fb["raised_probes"] == []
    fb_err = mod.fallback_batchdel({"error": "网络断了"})
    assert fb_err["fallback_state"]["user_can_retry"] is True
    assert fb_err["fallback_state"]["retry_button"] == "重试"
    assert fb_err["fallback_state"]["message"] == "网络断了"

    d1 = mod.determinism_batchdel(1)
    d2 = mod.determinism_batchdel(1)
    assert d1["deterministic"] is True and len(d1["hash"]) == 64
    assert d1["hashes"][0] == d1["hashes"][1] == d2["hash"]


def test_replay_custom_and_junk_scripts():
    custom = mod.replay_batchdel([{"op": "init"}, {"op": "count_scan"}])
    assert custom["events"] == 2 and custom["transitions"] == 2
    assert custom["transition_records"][1]["ok"] is True
    junk = mod.replay_batchdel([{"type": "weird"}, "junk", None, 123])
    assert junk["events"] == 4 and junk["transitions"] == 4
    assert any(not t["ok"] for t in junk["transition_records"])


def test_module_selftest_entrypoint_passes():
    assert mod.run_module_selftest() == 0
