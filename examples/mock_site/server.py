"""本地 mock 目标站点：模拟带翻页上限的商品搜索接口。

    python examples/mock_site/server.py --port 8899 --items 15000

特性：
- /search 支持 keyword / category / min_price / max_price / page / page_size / count_only
- offset 超过 10000 返回 400 {"error": "offset_too_large"}，用于验证自动拆分
- 设置环境变量 MOCK_429_TIMES=N 时，前 N 个请求返回 429，用于验证自动重试
"""

from __future__ import annotations

import argparse
import json
import math
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

CATEGORIES = ["electronics", "books", "apparel", "food", "toys"]
MAX_OFFSET = 10000
DEFAULT_PAGE_SIZE = 50

ITEMS: list[dict] = []
FAIL_REMAINING = int(os.environ.get("MOCK_429_TIMES", "0"))
FAIL_LOCK = threading.Lock()
REQUEST_COUNT = 0


def build_items(count: int) -> list[dict]:
    items = []
    for index in range(1, count + 1):
        category = CATEGORIES[index % len(CATEGORIES)]
        items.append(
            {
                "item_id": index,
                "name": f"{category}-product-{index}",
                "category": category,
                "price": round(((index * 37) % 20000) / 100 + 1, 2),
                "stock": (index * 13) % 500,
            }
        )
    return items


def _parse_float(value: str | None) -> float | None:
    if value is None or value == "":
        return None
    try:
        return float(value)
    except ValueError:
        return None


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt: str, *args) -> None:  # noqa: A003 - 精简访问日志
        if os.environ.get("MOCK_VERBOSE"):
            super().log_message(fmt, *args)

    def _json(self, code: int, payload: dict, headers: dict | None = None) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        for key, value in (headers or {}).items():
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self) -> None:  # noqa: N802 - http.server 约定
        global FAIL_REMAINING
        parsed = urlparse(self.path)
        query = {key: values[-1] for key, values in parse_qs(parsed.query).items()}
        if parsed.path == "/chaos":
            with FAIL_LOCK:
                FAIL_REMAINING = int(query.get("times") or 0)
            self._json(200, {"fail_remaining": FAIL_REMAINING})
            return
        self._json(404, {"error": "not_found"})

    def do_GET(self) -> None:  # noqa: N802 - http.server 约定
        global REQUEST_COUNT, FAIL_REMAINING
        parsed = urlparse(self.path)
        query = {key: values[-1] for key, values in parse_qs(parsed.query).items()}

        with FAIL_LOCK:
            REQUEST_COUNT += 1

        if parsed.path == "/stats":
            with FAIL_LOCK:
                remaining = FAIL_REMAINING
            self._json(
                200,
                {
                    "requests": REQUEST_COUNT,
                    "items": len(ITEMS),
                    "max_offset": MAX_OFFSET,
                    "fail_remaining": remaining,
                },
            )
            return

        if parsed.path != "/search":
            self._json(404, {"error": "not_found"})
            return

        # 只有真实搜索请求消耗限流配额
        with FAIL_LOCK:
            if FAIL_REMAINING > 0:
                FAIL_REMAINING -= 1
                self._json(429, {"error": "rate_limited"}, {"Retry-After": "1"})
                return

        keyword = (query.get("keyword") or "").lower()
        category = query.get("category") or ""
        min_price = _parse_float(query.get("min_price"))
        max_price = _parse_float(query.get("max_price"))

        matched = [
            item
            for item in ITEMS
            if (not category or item["category"] == category)
            and (not keyword or keyword in item["name"].lower())
            and (min_price is None or item["price"] >= min_price)
            and (max_price is None or item["price"] <= max_price)
        ]
        total = len(matched)

        if query.get("count_only") in ("1", "true"):
            self._json(200, {"total": total})
            return

        try:
            page = max(1, int(query.get("page") or 1))
            page_size = max(1, min(200, int(query.get("page_size") or DEFAULT_PAGE_SIZE)))
        except ValueError:
            self._json(400, {"error": "bad_params"})
            return

        offset = (page - 1) * page_size
        if offset >= MAX_OFFSET:
            self._json(
                400,
                {
                    "error": "offset_too_large",
                    "message": f"offset 不能超过 {MAX_OFFSET}，请拆分查询条件",
                },
            )
            return

        items = matched[offset : offset + page_size]
        self._json(
            200,
            {
                "items": items,
                "total": total,
                "page": page,
                "page_size": page_size,
                "offset": offset,
                "pages": math.ceil(total / page_size) if page_size else 0,
            },
            {"X-Total-Count": str(total)},
        )


def main() -> None:
    global ITEMS
    parser = argparse.ArgumentParser(description="mock 商品搜索站点")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8899)
    parser.add_argument("--items", type=int, default=15000)
    args = parser.parse_args()

    ITEMS = build_items(args.items)
    server = ThreadingHTTPServer((args.host, args.port), Handler)
    print(
        f"mock site: http://{args.host}:{args.port}  items={len(ITEMS)} "
        f"max_offset={MAX_OFFSET} fail_first={FAIL_REMAINING}",
        flush=True,
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        server.shutdown()


if __name__ == "__main__":
    main()