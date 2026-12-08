"""固定重放输入：同一组请求喂给两种策略。

场景 A（主场景）刻意在一张依赖图里同时放入：
  * 语句内立即失败（NOT NULL）—— savepoint 能隔离的那类；
  * 提交时才引爆的延迟外键 / 延迟唯一约束 —— savepoint 隔离不了的那类；
  * 合法的延迟外键环 —— 预检必须按“投影状态”判断，不能误杀；
  * 失败级联（r5 依赖立即失败的 r2）与独立分支。
"""

from __future__ import annotations

from .engine import StorageEngine, TableDef
from .model import BatchRequest, Item, Policy

SCHEMA = (
    TableDef(
        name="accounts",
        columns=("acct_id", "name"),
        not_null=frozenset({"acct_id", "name"}),
        unique_keys=(("acct_id",),),
    ),
    TableDef(
        name="orders",
        columns=("order_id", "acct_id"),
        not_null=frozenset({"order_id"}),
        unique_keys=(("order_id",),),
        foreign_keys=(("acct_id", "accounts", "acct_id"),),
    ),
    TableDef(
        name="nodes",
        columns=("node_id", "parent_id"),
        not_null=frozenset({"node_id"}),
        unique_keys=(("node_id",),),
        foreign_keys=(("parent_id", "nodes", "node_id"),),
    ),
    TableDef(
        name="ingest_logs",
        columns=("line", "source"),
        not_null=frozenset({"line"}),
    ),
)


def build_engine() -> StorageEngine:
    """每次重放都从相同的空基线开始。"""
    return StorageEngine(SCHEMA)


MAIN_REQUEST = BatchRequest(
    request_id="REQ-1001",
    idempotency_key="idem-REQ-1001",
    policy=Policy.CONTINUE_INDEPENDENT,
    note="主场景：立即失败 + 延迟外键/唯一 + 合法环 + 级联跳过",
    items=(
        Item("r1", "accounts", {"acct_id": 1, "name": "alice"},
             note="干净基线行，后续多条语句依赖它"),
        Item("r2", "accounts", {"acct_id": 2, "name": None},
             note="NOT NULL 立即冲突：语句内失败"),
        Item("r3", "orders", {"order_id": "o1", "acct_id": 999},
             note="延迟外键悬空：提交时才暴露，独立分支"),
        Item("r4", "orders", {"order_id": "o2", "acct_id": 1},
             depends_on=("r1",), note="合法外键，依赖 r1"),
        Item("r5", "orders", {"order_id": "o3", "acct_id": 1},
             depends_on=("r2",), note="依赖立即失败的 r2，应级联跳过"),
        Item("r6", "accounts", {"acct_id": 1, "name": "alice-dup"},
             note="延迟唯一冲突：与 r1 同主键，独立分支"),
        Item("r7", "nodes", {"node_id": "n1", "parent_id": "n2"},
             note="自引用外键环的前向引用一半"),
        Item("r8", "nodes", {"node_id": "n2", "parent_id": "n1"},
             depends_on=("r7",), note="环闭合：投影状态下合法"),
    ),
)


RETRY_REQUEST = BatchRequest(
    request_id="REQ-2002",
    idempotency_key="idem-REQ-2002",
    policy=Policy.CONTINUE_INDEPENDENT,
    note="无唯一约束表：用于对比幂等重放与裸重放的副作用",
    items=(
        Item("l1", "ingest_logs", {"line": "tick-1", "source": "agent-a"}),
        Item("l2", "ingest_logs", {"line": "tick-2", "source": "agent-a"}),
    ),
)
