"""内存存储引擎：表约束、savepoint 子事务、延迟到提交的约束检查。

约束建模（对齐 PostgreSQL 的可推迟约束语义）：

* NOT NULL            —— 立即约束，语句执行当下检查，触发“语句内失败”；
* UNIQUE / PRIMARY KEY —— 建模为 DEFERRABLE INITIALLY DEFERRED，提交时统一检查；
* FOREIGN KEY         —— 同上，提交时检查（因此允许前向引用 / 环）。

savepoint 回滚会连同其中排队的延迟检查项一起丢弃；只要延迟约束仍未检查，
子事务就无法在语句粒度上隔离它——这正是两种策略差异的根因。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Mapping


class ConstraintError(Exception):
    """语句执行当下抛出的立即约束冲突。"""

    def __init__(self, constraint: str, detail: str, item_id: str | None = None):
        super().__init__(detail)
        self.constraint = constraint
        self.detail = detail
        self.item_id = item_id


@dataclass(frozen=True)
class CommitViolation:
    """提交时延迟约束检查发现的一条冲突，带来源语句 provenance。"""

    constraint: str
    detail: str
    item_ids: tuple[str, ...]          # 参与冲突的行分别来自哪些原请求
    kind: str                          # unique | fk


@dataclass
class TableDef:
    name: str
    columns: tuple[str, ...]
    not_null: frozenset[str] = frozenset()
    unique_keys: tuple[tuple[str, ...], ...] = ()
    # (本表外键列, 被引用表, 被引用列)
    foreign_keys: tuple[tuple[str, str, str], ...] = ()


@dataclass
class _PendingRow:
    table: str
    row: dict[str, object]
    item_id: str


@dataclass
class _Savepoint:
    name: str
    pending_size: int


class Transaction:
    def __init__(self, engine: "StorageEngine", txn_id: str):
        self.engine = engine
        self.txn_id = txn_id
        self._pending: list[_PendingRow] = []
        self._savepoints: list[_Savepoint] = []
        self.finished: bool = False

    # ---- savepoint 子事务 -------------------------------------------------

    def savepoint(self, name: str) -> None:
        self._savepoints.append(_Savepoint(name, len(self._pending)))

    def rollback_to(self, name: str) -> None:
        """回滚到 savepoint：该子事务内写入的行（及其延迟检查项）全部丢弃。"""
        for idx in reversed(range(len(self._savepoints))):
            if self._savepoints[idx].name == name:
                marker = self._savepoints[idx]
                del self._pending[marker.pending_size:]
                del self._savepoints[idx:]
                return
        raise KeyError(f"未知 savepoint: {name}")

    def release(self, name: str) -> None:
        for idx, sp in enumerate(self._savepoints):
            if sp.name == name:
                del self._savepoints[idx]
                return
        raise KeyError(f"未知 savepoint: {name}")

    # ---- 写入 -------------------------------------------------------------

    def insert(self, table_name: str, row: Mapping[str, object], item_id: str) -> None:
        table = self.engine.require_table(table_name)
        payload = dict(row)

        # 立即约束：NOT NULL 在语句内检查 —— 失败发生在语句当下，
        # 不需要等到提交，savepoint 可以干净隔离。
        for col in table.not_null:
            if payload.get(col) is None:
                raise ConstraintError(
                    "not_null",
                    f"表 {table_name} 列 {col} 不允许为 NULL（来源 {item_id}）",
                    item_id,
                )

        unknown = set(payload) - set(table.columns)
        if unknown:
            raise ConstraintError(
                "schema", f"表 {table_name} 不存在列 {sorted(unknown)}", item_id
            )

        # UNIQUE / FK 都是延迟约束：只排队，不检查。
        self._pending.append(_PendingRow(table_name, payload, item_id))

    # ---- 提交：所有延迟约束在此刻一次性检查 -------------------------------

    def commit(self) -> list[CommitViolation]:
        violations: list[CommitViolation] = []
        snapshot = self.engine.snapshot()

        for table in self.engine.tables.values():
            rows = [
                (p.row, p.item_id)
                for p in self._pending
                if p.table == table.name
            ]
            if not rows:
                continue
            stored = snapshot.get(table.name, [])

            # 延迟 UNIQUE：本事务行之间 + 本事务行与已落库行
            for key_cols in table.unique_keys:
                seen: dict[tuple, tuple[str, str]] = {}
                for row in stored:
                    key = tuple(row.get(c) for c in key_cols)
                    seen.setdefault(key, (row.get("_item_id", "stored"), "stored"))
                for row, item_id in rows:
                    key = tuple(row.get(c) for c in key_cols)
                    if key in seen:
                        prev_id, where = seen[key]
                        violations.append(
                            CommitViolation(
                                constraint=f"{table.name}.{'+'.join(key_cols)} unique",
                                detail=(
                                    f"键 {dict(zip(key_cols, key))} 冲突："
                                    f"{item_id} 与 {prev_id}（{where}）重复"
                                ),
                                item_ids=tuple(sorted({item_id, prev_id})),
                                kind="unique",
                            )
                        )
                    else:
                        seen[key] = (item_id, "pending")

            # 延迟外键：每个本事务行的引用必须在“已落库 ∪ 本事务投影”中存在
            for fk_col, ref_table, ref_col in table.foreign_keys:
                available = {
                    r.get(ref_col)
                    for r in snapshot.get(ref_table, [])
                } | {
                    r.get(ref_col)
                    for r, _ in rows
                } | {
                    p.row.get(ref_col)
                    for p in self._pending
                    if p.table == ref_table
                }
                for row, item_id in rows:
                    val = row.get(fk_col)
                    if val is not None and val not in available:
                        violations.append(
                            CommitViolation(
                                constraint=(
                                    f"{table.name}.{fk_col} -> "
                                    f"{ref_table}.{ref_col} fk"
                                ),
                                detail=(
                                    f"外键 {fk_col}={val!r} 在 {ref_table}."
                                    f"{ref_col} 中无对应行（来源 {item_id}）"
                                ),
                                item_ids=(item_id,),
                                kind="fk",
                            )
                        )

        if violations:
            self.finished = True
            self.engine.on_abort(self.txn_id)
            return violations

        # 全部通过：原子落库
        for p in self._pending:
            stored_row = dict(p.row)
            stored_row["_item_id"] = p.item_id
            self.engine.store[p.table].append(stored_row)
        self._pending.clear()
        self.finished = True
        self.engine.on_commit(self.txn_id)
        return []

    def abort(self) -> None:
        self._pending.clear()
        self._savepoints.clear()
        self.finished = True
        self.engine.on_abort(self.txn_id)


class StorageEngine:
    """最小存储引擎：多表、行存、事务注册表。"""

    def __init__(self, tables: tuple[TableDef, ...]):
        self.tables: dict[str, TableDef] = {t.name: t for t in tables}
        self.store: dict[str, list[dict[str, object]]] = {
            t.name: [] for t in tables
        }
        self.committed_txns: list[str] = []
        self.aborted_txns: list[str] = []
        self._txn_seq = 0

    def require_table(self, name: str) -> TableDef:
        if name not in self.tables:
            raise KeyError(f"未知表: {name}")
        return self.tables[name]

    def begin(self) -> Transaction:
        self._txn_seq += 1
        return Transaction(self, f"txn#{self._txn_seq}")

    def snapshot(self) -> dict[str, list[dict[str, object]]]:
        return {name: list(rows) for name, rows in self.store.items()}

    def committed_rows(self) -> list[dict[str, object]]:
        out: list[dict[str, object]] = []
        for table_name, rows in self.store.items():
            for row in rows:
                out.append({"table": table_name, **row})
        out.sort(key=lambda r: (r["table"], str(r.get("_item_id"))))
        return out

    def on_commit(self, txn_id: str) -> None:
        self.committed_txns.append(txn_id)

    def on_abort(self, txn_id: str) -> None:
        self.aborted_txns.append(txn_id)
