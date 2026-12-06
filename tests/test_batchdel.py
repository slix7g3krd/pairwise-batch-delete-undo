import pytest
import web.batchdel as mod

CASES = [
    ("bdl_transaction_rollback", (1,)),
    ("bdl_selection_snapshot", (1,)),
    ("bdl_undo_window", (1,)),
    ("bdl_per_item_result", (1,)),
    ("bdl_click_guard", (1,)),
    ("bdl_real_count", (1,)),
    ("load_batchdel", (1,)),
    ("build_batchdel", (1,)),
    ("render_batchdel", (1,)),
    ("validate_batchdel", (1,)),
    ("metrics_batchdel", (1,)),
    ("audit_batchdel", (1,)),
    ("fallback_batchdel", (1,)),
    ("determinism_batchdel", (1,)),
    ("replay_batchdel", (1,)),
]

@pytest.mark.parametrize("fn_name,args", CASES)
def test_contract(fn_name, args):
    fn = getattr(mod, fn_name)
    assert fn(*args) is not None
