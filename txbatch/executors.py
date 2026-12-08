"""两种批写策略：子事务（savepoint 隔离）与依赖预检（先验证后写入）。"""

from __future__ import annotations

from .engine import CommitViolation, ConstraintError, StorageEngine
from .model import (
    BatchOutcome,
    BatchRequest,
    Item,
    ItemResult,
    ItemStatus,
    Policy,
    topo_order,
    transitive_dependents,
)


def _cascade_skip(
    root: str,
    items: tuple[Item, ...],
    results: dict[str, ItemResult],
) -> None:
    """root 失败后，把其全部传递依赖标记为级联跳过。"""
    for dep in transitive_dependents(root, items):
        if dep not in results:
            results[dep] = ItemResult.skipped(dep, root)


# --------------------------------------------------------------------------
# 策略 A：每个分支开子事务（savepoint）
# --------------------------------------------------------------------------


def run_subtransaction(
    request: BatchRequest, engine: StorageEngine
) -> BatchOutcome:
    """按拓扑序逐条写，每条语句一个 savepoint；立即冲突回滚该子事务。

    延迟约束在整个事务提交时才检查——届时 savepoint 早已 release，
    引擎只能整体回滚，独立分支无法再被隔离。
    """
    txn = engine.begin()
    results: dict[str, ItemResult] = {}
    ordered = topo_order(request.items)
    aborted_early = False

    for item in ordered:
        if item.item_id in results:  # 已被级联跳过
            continue
        sp = f"sp_{item.item_id}"
        txn.savepoint(sp)
        try:
            txn.insert(item.table, item.row, item.item_id)
        except ConstraintError as exc:
            # 语句内失败：回滚子事务，本行及其排队的延迟检查一起消失
            txn.rollback_to(sp)
            results[item.item_id] = ItemResult.failed(item.item_id, exc.detail)
            if request.policy is Policy.ABORT_ALL:
                txn.abort()
                aborted_early = True
                break
            _cascade_skip(item.item_id, request.items, results)
        else:
            txn.release(sp)

    if aborted_early:
        for item in ordered:
            if item.item_id not in results:
                results[item.item_id] = ItemResult(
                    item.item_id,
                    ItemStatus.ABORTED_BY_TXN,
                    "abort_all：任一语句失败，整批中止，未执行",
                )
            elif results[item.item_id].status is ItemStatus.APPLIED:
                results[item.item_id] = ItemResult(
                    item.item_id,
                    ItemStatus.ABORTED_BY_TXN,
                    "abort_all：随事务整体回滚",
                )
        return BatchOutcome(
            request_id=request.request_id,
            idempotency_key=request.idempotency_key,
            strategy="subtransaction",
            committed=False,
            item_results=results,
            committed_rows=[],
        )

    # 提交点：延迟约束（DEFERRABLE INITIALLY DEFERRED）在此刻统一引爆
    violations = txn.commit()

    if violations:
        implicated: dict[str, list[str]] = {}
        for v in violations:
            for iid in v.item_ids:
                implicated.setdefault(iid, []).append(
                    f"[{v.constraint}] {v.detail}"
                )
        for item in ordered:
            iid = item.item_id
            if iid in implicated:
                results[iid] = ItemResult.aborted(
                    iid, "提交时延迟约束冲突 -> " + " ; ".join(implicated[iid])
                )
            elif results.get(iid) and results[iid].status in (
                ItemStatus.FAILED_IMMEDIATE,
                ItemStatus.SKIPPED_DEPENDENCY,
            ):
                continue  # 保留语句内失败 / 级联跳过的原始归因
            else:
                results[iid] = ItemResult.aborted(
                    iid, "延迟约束冲突导致整个事务回滚，本行被连带撤销"
                )
        return BatchOutcome(
            request_id=request.request_id,
            idempotency_key=request.idempotency_key,
            strategy="subtransaction",
            committed=False,
            item_results=results,
            committed_rows=[],
            note="延迟约束直到 COMMIT 才检查，savepoint 无法隔离，全有或全无",
        )

    for item in ordered:
        if item.item_id not in results:
            results[item.item_id] = ItemResult.applied(item.item_id)

    return BatchOutcome(
        request_id=request.request_id,
        idempotency_key=request.idempotency_key,
        strategy="subtransaction",
        committed=True,
        item_results=results,
        committed_rows=engine.committed_rows(),
    )


# --------------------------------------------------------------------------
# 策略 B：按依赖先预检，再一次性写入
# --------------------------------------------------------------------------


def _key(row: dict[str, object], cols: tuple[str, ...]) -> tuple:
    return tuple(row.get(c) for c in cols)


def run_precheck(request: BatchRequest, engine: StorageEngine) -> BatchOutcome:
    """先在“投影状态”上把全部约束（含延迟约束）预检一遍，再开事务写幸存者。

    预检等价于把延迟约束就地提升为立即检查：违规分支在写入前就被拒绝，
    独立分支得以保留。代价是预检必须模拟引擎的全部约束语义，且对
    写后才可见的状态（触发器、写时物化索引等）存在盲区。
    """
    tables = engine.tables
    snapshot = engine.snapshot()
    projected: dict[str, list[tuple[dict[str, object], str]]] = {
        name: [] for name in tables
    }
    results: dict[str, ItemResult] = {}
    ordered = topo_order(request.items)

    # ---- 阶段 1：拓扑序预检（NOT NULL + UNIQUE，依赖级联）----------------
    for item in ordered:
        if item.item_id in results:
            continue
        if any(
            dep in results
            and results[dep].status
            in (
                ItemStatus.REJECTED_PRECHECK,
                ItemStatus.SKIPPED_DEPENDENCY,
                ItemStatus.FAILED_IMMEDIATE,
            )
            for dep in item.depends_on
        ):
            results[item.item_id] = ItemResult(
                item.item_id,
                ItemStatus.SKIPPED_DEPENDENCY,
                "上游语句预检未通过，级联跳过",
            )
            _cascade_skip(item.item_id, request.items, results)
            continue

        table = tables[item.table]
        row = dict(item.row)

        null_col = next((c for c in table.not_null if row.get(c) is None), None)
        if null_col is not None:
            results[item.item_id] = ItemResult.rejected(
                item.item_id,
                f"预检：列 {null_col} 为 NOT NULL 但值为空，拒绝写入",
            )
            if request.policy is Policy.ABORT_ALL:
                return _precheck_abort_all(request, results, ordered)
            _cascade_skip(item.item_id, request.items, results)
            continue

        clash = next(
            (
                key_cols
                for key_cols in table.unique_keys
                if _key(row, key_cols)
                in {_key(r, key_cols) for r, _ in projected[item.table]}
                or _key(row, key_cols)
                in {_key(tuple(r), key_cols) for r in snapshot[item.table]}
            ),
            None,
        )
        if clash is not None:
            results[item.item_id] = ItemResult.rejected(
                item.item_id,
                f"预检：唯一键 {clash}={_key(row, clash)} 与已存在/本批行冲突，拒绝写入",
            )
            if request.policy is Policy.ABORT_ALL:
                return _precheck_abort_all(request, results, ordered)
            _cascade_skip(item.item_id, request.items, results)
            continue

        projected[item.table].append((row, item.item_id))

    # ---- 阶段 2：外键定点检查（允许前向引用 / 环，拒绝悬空引用）----------
    changed = True
    while changed:
        changed = False
        for item in ordered:
            iid = item.item_id
            if iid in results:
                continue
            table = tables[item.table]
            row = next(r for r, owner in projected[item.table] if owner == iid)
            for fk_col, ref_table, ref_col in table.foreign_keys:
                val = row.get(fk_col)
                if val is None:
                    continue
                available = {
                    r.get(ref_col) for r in snapshot.get(ref_table, [])
                } | {
                    r.get(ref_col)
                    for r, _ in projected.get(ref_table, [])
                }
                if val not in available:
                    results[iid] = ItemResult.rejected(
                        iid,
                        f"预检：外键 {fk_col}={val!r} 在 {ref_table}.{ref_col} "
                        f"中无对应行（含本批投影），拒绝写入",
                    )
                    if request.policy is Policy.ABORT_ALL:
                        return _precheck_abort_all(request, results, ordered)
                    projected[item.table] = [
                        (r, owner) for r, owner in projected[item.table] if owner != iid
                    ]
                    _cascade_skip(iid, request.items, results)
                    changed = True
                    break

    # ---- 阶段 3：幸存者在单个事务内写入，延迟约束在投影中已保证成立 ------
    survivors = [
        it for it in ordered if it.item_id not in results
    ]
    txn = engine.begin()
    for item in survivors:
        txn.insert(item.table, item.row, item.item_id)
    violations = txn.commit()
    # 预检正确时这里应为零；非零说明预检与引擎语义出现盲区，按内部错误上报
    if violations:
        for item in survivors:
            results[item.item_id] = ItemResult.aborted(
                item.item_id,
                "预检盲区：提交时仍出现延迟约束冲突 "
                + " ; ".join(v.detail for v in violations),
            )
        return BatchOutcome(
            request_id=request.request_id,
            idempotency_key=request.idempotency_key,
            strategy="precheck",
            committed=False,
            item_results=results,
            committed_rows=[],
            note="预检未覆盖的延迟约束在提交时引爆",
        )

    for item in survivors:
        results[item.item_id] = ItemResult.applied(item.item_id)

    return BatchOutcome(
        request_id=request.request_id,
        idempotency_key=request.idempotency_key,
        strategy="precheck",
        committed=True,
        item_results=results,
        committed_rows=engine.committed_rows(),
        note="延迟约束在写入前即按投影状态检查，违规分支被隔离，其余分支提交",
    )


def _precheck_abort_all(
    request: BatchRequest,
    results: dict[str, ItemResult],
    ordered: list[Item],
) -> BatchOutcome:
    for item in ordered:
        if item.item_id not in results:
            results[item.item_id] = ItemResult(
                item.item_id,
                ItemStatus.REJECTED_PRECHECK,
                "abort_all：预检发现冲突，整批拒绝，从未写入",
            )
    return BatchOutcome(
        request_id=request.request_id,
        idempotency_key=request.idempotency_key,
        strategy="precheck",
        committed=False,
        item_results=results,
        committed_rows=[],
    )
