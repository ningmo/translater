"""示例采集任务：对接 examples/mock_site 的商品搜索接口。

重点演示：
- count() 供平台判断是否需要拆分；
- 每页 yield 记录，并通过 save_checkpoint 记录页码；
- 429 抛 RetryableError，由平台按退避策略重试；
- 目标站 offest 超过 10000 时抛 TruncatedError，阶段 4 会据此自动再拆分。
"""

from __future__ import annotations

from typing import Any, Iterator

from collector_sdk import Crawler, Context, RetryableError, TruncatedError

PAGE_SIZE = 50


class DemoProductSearch(Crawler):
    def _session(self, ctx: Context):
        session = getattr(self, "_http", None)
        if session is None:
            session = ctx.http_session(retries=1, timeout=15)
            self._http = session
        return session

    def _query(self, params: dict[str, Any]) -> dict[str, Any]:
        query: dict[str, Any] = {"keyword": params.get("keyword") or "", "page_size": PAGE_SIZE}
        category = params.get("category")
        if isinstance(category, list):
            if len(category) == 1:
                query["category"] = category[0]
        elif category:
            query["category"] = category

        price = params.get("price")
        if isinstance(price, dict):
            if price.get("min") is not None:
                query["min_price"] = price["min"]
            if price.get("max") is not None:
                query["max_price"] = price["max"]
        return query

    def _get(self, ctx: Context, url: str, query: dict[str, Any]) -> dict[str, Any]:
        response = self._session(ctx).get(url, params=query)
        if response.status_code == 429:
            retry_after = response.headers.get("Retry-After")
            raise RetryableError(
                "目标站点限流（429）",
                retry_after=float(retry_after) if retry_after else None,
            )
        if response.status_code == 400 and "offset_too_large" in response.text:
            raise TruncatedError("单查询结果超过 10000，需要拆分条件", limit=10000)
        response.raise_for_status()
        return response.json()

    def count(self, ctx: Context, params: dict[str, Any]) -> int | None:
        base = params["api_base"].rstrip("/")
        data = self._get(ctx, f"{base}/search", {**self._query(params), "count_only": 1})
        return data.get("total")

    def run(
        self,
        ctx: Context,
        params: dict[str, Any],
        checkpoint: dict[str, Any] | None,
    ) -> Iterator[dict[str, Any]]:
        base = params["api_base"].rstrip("/")
        page = (checkpoint or {}).get("page", 1)
        total = (checkpoint or {}).get("total")

        while True:
            ctx.raise_if_cancelled()
            data = self._get(ctx, f"{base}/search", {**self._query(params), "page": page})
            if total is None:
                total = data.get("total")
                ctx.estimated_total = total

            items = data.get("items") or []
            if not items:
                return

            for item in items:
                ctx.raise_if_cancelled()
                yield item

            page += 1
            ctx.save_checkpoint({"page": page, "total": total})
            ctx.progress(done=ctx.records_yielded, total=total)
            delay = float(params.get("page_delay") or 0.02)
            if delay > 0:
                ctx.sleep(delay)