"""请求模型、结果模型与依赖图工具。"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Mapping


class Policy(str, Enum):
    """调用方对“独立分支冲突”的策略。"""

    CONTINUE_INDEPENDENT = "continue_independent"  # 失败隔离，独立分支继续
    ABORT_ALL = "abort_all"                        # 任一失败，整批中止


class ItemStatus(str, Enum):
    APPLIED = "applied"            # 实际生效
    FAILED_IMMEDIATE = "failed"    # 语句内立即失败（行约束 / 同语句冲突）
    REJECTED_PRECHECK = "rejected"  # 预检阶段被拒绝，从未写入
    SKIPPED_DEPENDENCY = "skipped"  # 依赖的语句失败，级联跳过
    ABORTED_BY_TXN = "aborted"     # 延迟约束在提交时引爆，随整个事务回滚


@dataclass(frozen=True)
class Item:
    """批请求中的一条写语句（本实现只建模 INSERT，足够暴露约束语义）。"""

    item_id: str
    table: str
    row: Mapping[str, object]
    depends_on: tuple[str, ...] = ()
    note: str = ""

    def original(self) -> str:
        """原始请求的可读形式，报告中用于把失败映射回原请求。"""
        cols = ", ".join(f"{k}={v!r}" for k, v in self.row.items())
        deps = f"  -- depends_on={list(self.depends_on)}" if self.depends_on else ""
        return f"[{self.item_id}] INSERT INTO {self.table} ({cols}){deps}"


@dataclass(frozen=True)
class BatchRequest:
    request_id: str
    idempotency_key: str
    policy: Policy
    items: tuple[Item, ...]
    note: str = ""


@dataclass
class ItemResult:
    item_id: str
    status: ItemStatus
    detail: str = ""

    @staticmethod
    def applied(item_id: str) -> "ItemResult":
        return ItemResult(item_id, ItemStatus.APPLIED, "写入并在提交后保留")

    @staticmethod
    def failed(item_id: str, detail: str) -> "ItemResult":
        return ItemResult(item_id, ItemStatus.FAILED_IMMEDIATE, detail)

    @staticmethod
    def rejected(item_id: str, detail: str) -> "ItemResult":
        return ItemResult(item_id, ItemStatus.REJECTED_PRECHECK, detail)

    @staticmethod
    def skipped(item_id: str, failed_parent: str) -> "ItemResult":
        return ItemResult(
            item_id,
            ItemStatus.SKIPPED_DEPENDENCY,
            f"依赖的语句 {failed_parent} 未生效，级联跳过",
        )

    @staticmethod
    def aborted(item_id: str, detail: str) -> "ItemResult":
        return ItemResult(item_id, ItemStatus.ABORTED_BY_TXN, detail)


@dataclass
class BatchOutcome:
    request_id: str
    idempotency_key: str
    strategy: str
    committed: bool
    item_results: dict[str, ItemResult]
    committed_rows: list[dict[str, object]]  # 真正落库的行（含来源 item_id）
    replayed: bool = False                   # 是否由幂等日志直接返回
    note: str = ""

    def applied_ids(self) -> list[str]:
        return [
            iid
            for iid, r in self.item_results.items()
            if r.status is ItemStatus.APPLIED
        ]

    def failed_ids(self) -> list[str]:
        return [
            iid
            for iid, r in self.item_results.items()
            if r.status
            in (
                ItemStatus.FAILED_IMMEDIATE,
                ItemStatus.REJECTED_PRECHECK,
                ItemStatus.ABORTED_BY_TXN,
            )
        ]


def topo_order(items: tuple[Item, ...]) -> list[Item]:
    """按依赖图做稳定拓扑排序（Kahn）；实现的场景均为 DAG。"""
    by_id = {it.item_id: it for it in items}
    indeg = {it.item_id: 0 for it in items}
    children: dict[str, list[str]] = {it.item_id: [] for it in items}
    for it in items:
        for dep in it.depends_on:
            if dep in by_id:
                indeg[it.item_id] += 1
                children[dep].append(it.item_id)
    ready = [it.item_id for it in items if indeg[it.item_id] == 0]
    ordered: list[Item] = []
    while ready:
        iid = ready.pop(0)
        ordered.append(by_id[iid])
        for child in children[iid]:
            indeg[child] -= 1
            if indeg[child] == 0:
                ready.append(child)
    if len(ordered) != len(items):
        raise ValueError("依赖图存在环，无法拓扑排序")
    return ordered


def transitive_dependents(
    root: str, items: tuple[Item, ...]
) -> set[str]:
    """从 root 出发沿 depends_on 反向边可达的全部节点（失败级联范围）。"""
    children: dict[str, list[str]] = {}
    for it in items:
        for dep in it.depends_on:
            children.setdefault(dep, []).append(it.item_id)
    seen: set[str] = set()
    stack = [root]
    while stack:
        cur = stack.pop()
        for nxt in children.get(cur, []):
            if nxt not in seen:
                seen.add(nxt)
                stack.append(nxt)
    return seen
