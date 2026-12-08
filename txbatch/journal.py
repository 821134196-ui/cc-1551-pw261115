"""幂等日志与批写客户端：处理“丢回执重试”。

日志按 idempotency_key 持久化首次执行的结果（含实际生效行）。
调用方超时后拿着同一个 key 重试时，直接回放首次结果，不再触碰引擎——
这是 exactly-once 效应的关键：服务器是否“其实已经提交”变得无关紧要。
"""

from __future__ import annotations

from dataclasses import asdict
from typing import Callable

from .engine import StorageEngine
from .model import BatchOutcome, BatchRequest, ItemResult, ItemStatus

Strategy = Callable[[BatchRequest, StorageEngine], BatchOutcome]


class IdempotencyJournal:
    def __init__(self) -> None:
        self._store: dict[str, BatchOutcome] = {}
        self.hits: list[str] = []

    def lookup(self, key: str) -> BatchOutcome | None:
        outcome = self._store.get(key)
        if outcome is not None:
            self.hits.append(key)
        return outcome

    def record(self, outcome: BatchOutcome) -> None:
        self._store[outcome.idempotency_key] = outcome


class BatchClient:
    """带幂等日志的批写入口；另提供 naive_retry 模拟无日志的裸重放。"""

    def __init__(
        self,
        engine: StorageEngine,
        strategy: Strategy,
        journal: IdempotencyJournal | None = None,
    ) -> None:
        self.engine = engine
        self.strategy = strategy
        self.journal = journal or IdempotencyJournal()

    def submit(self, request: BatchRequest) -> BatchOutcome:
        cached = self.journal.lookup(request.idempotency_key)
        if cached is not None:
            replayed = BatchOutcome(
                request_id=cached.request_id,
                idempotency_key=cached.idempotency_key,
                strategy=cached.strategy,
                committed=cached.committed,
                item_results={
                    iid: ItemResult(
                        r.item_id,
                        r.status,
                        r.detail + "（幂等命中：回放首次结果，未再次执行）"
                        if r.status is ItemStatus.APPLIED
                        else r.detail,
                    )
                    for iid, r in cached.item_results.items()
                },
                committed_rows=[dict(row) for row in cached.committed_rows],
                replayed=True,
                note="丢回执重试：幂等日志命中，返回首次执行结果",
            )
            return replayed

        outcome = self.strategy(request, self.engine)
        self.journal.record(outcome)
        return outcome

    def naive_retry(self, request: BatchRequest) -> BatchOutcome:
        """无幂等保护的裸重放：同一请求再次完整执行一遍（可能产生重复副作用）。"""
        return self.strategy(request, self.engine)
