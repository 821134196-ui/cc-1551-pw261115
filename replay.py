#!/usr/bin/env python3
"""同输入重放：子事务策略 vs 依赖预检策略，外加一次丢回执重试。

运行：python3 replay.py [--json out.json]
"""

from __future__ import annotations

import argparse
import json
from dataclasses import asdict

from txbatch import (
    BatchClient,
    ItemStatus,
    run_precheck,
    run_subtransaction,
)
from txbatch.scenarios import MAIN_REQUEST, RETRY_REQUEST, build_engine

LINE = "=" * 78


def show_outcome(outcome, items_by_id) -> None:
    print(f"  事务是否提交            : {outcome.committed}")
    print(f"  幂等回放                : {outcome.replayed}")
    print(f"  备注                    : {outcome.note}")
    print("  逐条语句结果（失败映射回原请求）:")
    for item_id, result in outcome.item_results.items():
        item = items_by_id[item_id]
        tag = {
            ItemStatus.APPLIED: "生效  ",
            ItemStatus.FAILED_IMMEDIATE: "立即失败",
            ItemStatus.REJECTED_PRECHECK: "预检拒绝",
            ItemStatus.SKIPPED_DEPENDENCY: "级联跳过",
            ItemStatus.ABORTED_BY_TXN: "提交回滚",
        }[result.status]
        print(f"    [{tag}] {item.original()}")
        if result.detail:
            print(f"             └─ {result.detail}")
    print("  实际生效的行:")
    if not outcome.committed_rows:
        print("    （无 —— 没有任何行落库）")
    for row in outcome.committed_rows:
        print(f"    {row}")
    print(
        "  汇总: 生效=%s 失败/拒绝=%s 跳过=%s"
        % (
            outcome.applied_ids(),
            outcome.failed_ids(),
            [
                iid
                for iid, r in outcome.item_results.items()
                if r.status is ItemStatus.SKIPPED_DEPENDENCY
            ],
        )
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--json", dest="json_path", default=None)
    args = parser.parse_args()

    items_by_id = {it.item_id: it for it in MAIN_REQUEST.items}
    machine: dict[str, object] = {}

    # ------------------------------------------------------------------ #
    # 1. 策略 A：子事务 / savepoint
    # ------------------------------------------------------------------ #
    print(LINE)
    print("策略 A：为每个分支开子事务（savepoint），延迟约束留到 COMMIT")
    print(LINE)
    engine_a = build_engine()
    client_a = BatchClient(engine_a, run_subtransaction)
    first_a = client_a.submit(MAIN_REQUEST)
    show_outcome(first_a, items_by_id)
    print(f"  引擎计数器: committed={engine_a.committed_txns} "
          f"aborted={engine_a.aborted_txns}")
    machine["subtransaction_first"] = serialize(first_a)
    counters_a_before = (
        len(engine_a.committed_txns), len(engine_a.aborted_txns)
    )

    # 丢回执：调用方没收到响应，拿同一个幂等键重试
    print()
    print("  --- 丢回执重试（同一 idempotency_key，调用方超时重发）---")
    retry_a = client_a.submit(MAIN_REQUEST)
    show_outcome(retry_a, items_by_id)
    print(f"  引擎计数器: committed={engine_a.committed_txns} "
          f"aborted={engine_a.aborted_txns}（数字未变 => 重试未再次执行）")
    print(f"  幂等日志命中: {client_a.journal.hits}")
    machine["subtransaction_retry"] = serialize(retry_a)
    counters_a_after = (
        len(engine_a.committed_txns), len(engine_a.aborted_txns)
    )

    # ------------------------------------------------------------------ #
    # 2. 策略 B：依赖预检后再写
    # ------------------------------------------------------------------ #
    print()
    print(LINE)
    print("策略 B：按依赖图先在投影状态预检全部约束，再一次性写入幸存者")
    print(LINE)
    engine_b = build_engine()
    client_b = BatchClient(engine_b, run_precheck)
    first_b = client_b.submit(MAIN_REQUEST)
    show_outcome(first_b, items_by_id)
    print(f"  引擎计数器: committed={engine_b.committed_txns} "
          f"aborted={engine_b.aborted_txns}")
    machine["precheck_first"] = serialize(first_b)
    counters_b_before = (
        len(engine_b.committed_txns), len(engine_b.aborted_txns)
    )

    print()
    print("  --- 丢回执重试（同一 idempotency_key）---")
    retry_b = client_b.submit(MAIN_REQUEST)
    show_outcome(retry_b, items_by_id)
    print(f"  引擎计数器: committed={engine_b.committed_txns} "
          f"aborted={engine_b.aborted_txns}（数字未变）")
    print(f"  幂等日志命中: {client_b.journal.hits}")
    machine["precheck_retry"] = serialize(retry_b)
    counters_b_after = (
        len(engine_b.committed_txns), len(engine_b.aborted_txns)
    )

    # ------------------------------------------------------------------ #
    # 3. 没有幂等日志时的裸重放（对照：为什么必须有日志）
    # ------------------------------------------------------------------ #
    print()
    print(LINE)
    print("对照：丢回执后无幂等日志的裸重放（REQ-2002，无唯一约束表）")
    print(LINE)
    for name, strategy in (
        ("子事务策略", run_subtransaction),
        ("预检策略", run_precheck),
    ):
        engine = build_engine()
        client = BatchClient(engine, strategy)
        first = client.submit(RETRY_REQUEST)
        before = len(engine.committed_rows())
        naive = client.naive_retry(RETRY_REQUEST)  # 绕过日志，重新执行
        after = len(engine.committed_rows())
        print(
            f"  {name}: 首次落库 {before} 行 -> 裸重放后 {after} 行，"
            f"引擎多提交 {len(engine.committed_txns) - 1} 个事务，"
            f"重复行={after - before}"
        )
        machine[f"naive_{name}"] = serialize(naive)

        # 同一请求走幂等日志则不会重复
        engine2 = build_engine()
        client2 = BatchClient(engine2, strategy)
        client2.submit(RETRY_REQUEST)
        cached = client2.submit(RETRY_REQUEST)
        assert cached.replayed
        assert len(engine2.committed_rows()) == 2
    print("  幂等日志路径：同 key 重试只回放结果，行数保持 2，不产生重复副作用")

    # ------------------------------------------------------------------ #
    # 4. 断言：把两种策略在延迟约束下的差异钉死
    # ------------------------------------------------------------------ #
    print()
    print(LINE)
    print("断言校验（延迟约束下的策略差异 + 重放语义）")
    print(LINE)
    checks = [
        ("子事务：立即失败 r2 被 savepoint 隔离，r1 一度写入",
         first_a.item_results["r2"].status is ItemStatus.FAILED_IMMEDIATE),
        ("子事务：r3/r6 的延迟约束提交时引爆，整事务回滚、零行生效",
         not first_a.committed and first_a.committed_rows == []),
        ("子事务：失败归因到原请求 r3（悬空外键）与 r1/r6（唯一冲突）",
         first_a.item_results["r3"].status is ItemStatus.ABORTED_BY_TXN
         and first_a.item_results["r6"].status is ItemStatus.ABORTED_BY_TXN),
        ("子事务：r5 因依赖 r2 被级联跳过",
         first_a.item_results["r5"].status is ItemStatus.SKIPPED_DEPENDENCY),
        ("预检：r3/r6 在写入前被拒绝，独立分支 r1/r4/r7/r8 保留并提交",
         first_b.committed
         and set(first_b.applied_ids()) == {"r1", "r4", "r7", "r8"}),
        ("预检：合法的自引用环 r7/r8 不被误判为悬空外键",
         first_b.item_results["r7"].status is ItemStatus.APPLIED
         and first_b.item_results["r8"].status is ItemStatus.APPLIED),
        ("预检：r2 被拒绝且 r5 级联跳过，均映射回原请求",
         first_b.item_results["r2"].status is ItemStatus.REJECTED_PRECHECK
         and first_b.item_results["r5"].status is ItemStatus.SKIPPED_DEPENDENCY),
        ("预检实际生效 4 行；子事务实际生效 0 行",
         len(first_b.committed_rows) == 4
         and len(first_a.committed_rows) == 0),
        ("丢回执重试：两策略均命中日志，结果与首次逐字段一致",
         same_payload(first_a, retry_a) and same_payload(first_b, retry_b)),
        ("丢回执重试：引擎侧无新增提交/中止事务",
         counters_a_before == counters_a_after
         and counters_b_before == counters_b_after),
    ]
    for label, ok in checks:
        print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
        assert ok, label

    if args.json_path:
        with open(args.json_path, "w", encoding="utf-8") as fh:
            json.dump(machine, fh, ensure_ascii=False, indent=2)
        print(f"\n机器可读结果已写入 {args.json_path}")


def serialize(outcome) -> dict:
    payload = asdict(outcome)
    payload["item_results"] = {
        iid: {"status": r.status.value, "detail": r.detail}
        for iid, r in outcome.item_results.items()
    }
    return payload


def same_payload(a, b) -> bool:
    suffix = "（幂等命中：回放首次结果，未再次执行）"

    def norm(results):
        return {
            k: (v.status, v.detail.removesuffix(suffix))
            for k, v in results.items()
        }

    return (
        a.committed == b.committed
        and a.committed_rows == b.committed_rows
        and norm(a.item_results) == norm(b.item_results)
    )


if __name__ == "__main__":
    main()
