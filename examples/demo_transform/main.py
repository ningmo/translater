"""示例转换任务：读取上游批次的商品记录，清洗并计算含税价。

平台负责把上游批次（按 ``_batch_id``）的记录流式传进来，任务只需逐条产出。
"""

from __future__ import annotations

from typing import Any, Iterable, Iterator

from collector_sdk import Context, FatalError, Transform


class CleanProducts(Transform):
    def process(
        self,
        ctx: Context,
        records: Iterable[dict[str, Any]],
        checkpoint: dict[str, Any] | None = None,
    ) -> Iterator[dict[str, Any]]:
        force_fail = bool((ctx.params or {}).get("force_fail"))
        produced = 0

        for index, record in enumerate(records, start=1):
            ctx.raise_if_cancelled()
            if force_fail and index > 5:
                raise FatalError("演示失败：force_fail=true，已处理 5 条后中止")

            item_id = record.get("item_id")
            if item_id is None:
                continue

            try:
                price = float(record.get("price") or 0)
            except (TypeError, ValueError):
                price = 0.0

            yield {
                "item_id": item_id,
                "name": str(record.get("name") or "").upper(),
                "category": record.get("category"),
                "price": price,
                "price_with_tax": round(price * 1.13, 2),
                "source_batch_id": record.get("_batch_id"),
                "source_crawled_at": record.get("_crawled_at"),
            }
            produced += 1

            if index % 200 == 0:
                ctx.progress(done=produced)

        ctx.progress(done=produced, force=True)
