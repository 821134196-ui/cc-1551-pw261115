"""健全性检查：abort_all 策略 + 仅立即约束时两策略收敛。"""

from txbatch import (
    Item,
    ItemStatus,
    BatchRequest,
    Policy,
    run_precheck,
    run_subtransaction,
)
from txbatch.engine import StorageEngine, TableDef
from txbatch.scenarios import MAIN_REQUEST, build_engine

# 1) abort_all：任一失败，整批中止
for name, strategy in (("subtx", run_subtransaction), ("precheck", run_precheck)):
    req = BatchRequest(
        request_id="A1", idempotency_key="k-a1",
        policy=Policy.ABORT_ALL,
        items=(
            Item("a", "accounts", {"acct_id": 1, "name": "ok"}),
            Item("b", "accounts", {"acct_id": 2, "name": None}),
        ),
    )
    out = strategy(req, build_engine())
    assert not out.committed and out.committed_rows == []
    assert out.item_results["a"].status in (
        ItemStatus.ABORTED_BY_TXN, ItemStatus.REJECTED_PRECHECK
    )
    print(f"[PASS] abort_all / {name}: 整批未提交，a={out.item_results['a'].status.value}")

# 2) 仅立即约束（NOT NULL 唯一）：两策略都应隔离失败、保留独立分支
immediate_schema = (
    TableDef(name="t", columns=("id", "v"), not_null=frozenset({"id", "v"})),
)
req = BatchRequest(
    request_id="I1", idempotency_key="k-i1",
    policy=Policy.CONTINUE_INDEPENDENT,
    items=(
        Item("g1", "t", {"id": 1, "v": "good"}),
        Item("b1", "t", {"id": 2, "v": None}),
        Item("g2", "t", {"id": 3, "v": "also-good"}),
    ),
)
for name, strategy in (("subtx", run_subtransaction), ("precheck", run_precheck)):
    out = strategy(req, StorageEngine(immediate_schema))
    assert out.committed
    assert set(out.applied_ids()) == {"g1", "g2"}, out.item_results
    assert out.item_results["b1"].status in (
        ItemStatus.FAILED_IMMEDIATE, ItemStatus.REJECTED_PRECHECK
    )
    print(f"[PASS] 仅立即约束 / {name}: 生效 {out.applied_ids()}，"
          f"b1={out.item_results['b1'].status.value} —— 两策略收敛")

# 3) 全部合法时两策略结果一致且全部生效
clean = BatchRequest(
    request_id="C1", idempotency_key="k-c1",
    policy=Policy.CONTINUE_INDEPENDENT,
    items=tuple(
        it for it in MAIN_REQUEST.items if it.item_id in ("r1", "r4", "r7", "r8")
    ),
)
outs = [
    run_subtransaction(clean, build_engine()),
    run_precheck(clean, build_engine()),
]
for out in outs:
    assert out.committed and len(out.committed_rows) == 4
print("[PASS] 全合法输入：两策略均提交 4 行（含延迟外键环）")
