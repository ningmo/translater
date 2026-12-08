"""Worker 主循环：注册、领取分片、并发执行、心跳。"""

from __future__ import annotations

import argparse
import logging
import os
import socket
import sys
import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor
from pathlib import Path

from .api_client import ApiClient
from .config import WorkerConfig
from .shard_runner import run_shard

logger = logging.getLogger("worker")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="collector-worker", description="采集平台执行节点")
    parser.add_argument("--api", default="http://127.0.0.1:8000", help="平台 API 地址")
    parser.add_argument("--id", dest="worker_id", default=None, help="Worker 标识，默认自动生成")
    parser.add_argument("--tags", default="", help="标签，逗号分隔，例如 proxy,linux")
    parser.add_argument("--slots", type=int, default=1, help="并发执行的分片数")
    parser.add_argument(
        "--cache",
        default=str(Path.home() / ".collector-platform"),
        help="任务包/虚拟环境缓存目录",
    )
    parser.add_argument(
        "--no-isolate",
        action="store_true",
        help="不创建独立虚拟环境，直接使用 Worker 自身解释器（仅用于本地调试）",
    )
    parser.add_argument("--token", default=os.environ.get("COLLECTOR_WORKER_TOKEN", ""), help="平台访问令牌")
    parser.add_argument("--poll-interval", type=float, default=2.0, help="领取分片的轮询间隔（秒）")
    parser.add_argument("--once", action="store_true", help="领取一轮并执行完后退出")
    parser.add_argument("--log-level", default="INFO")
    return parser


def _register(client: ApiClient, config: WorkerConfig) -> dict:
    hostname = socket.gethostname()
    while True:
        try:
            return client.register(
                worker_id=config.worker_id,
                hostname=hostname,
                platform=sys.platform,
                tags=config.tags,
                slots=config.slots,
            )
        except Exception as exc:  # noqa: BLE001 - 等待平台启动
            logger.warning("注册失败，3 秒后重试：%s", exc)
            time.sleep(3)


def _collect(futures: dict[Future, dict]) -> None:
    for future, job in list(futures.items()):
        if not future.done():
            continue
        exc = future.exception()
        if exc is not None:
            logger.error("分片 %s 执行异常：%s", job.get("shard_id"), exc)
        del futures[future]


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    config = WorkerConfig(
        api_base=args.api,
        worker_id=args.worker_id,
        tags=[tag.strip() for tag in (args.tags or "").split(",") if tag.strip()],
        slots=max(1, args.slots),
        cache_dir=Path(args.cache).expanduser().resolve(),
        isolate=not args.no_isolate,
        poll_interval=max(0.5, args.poll_interval),
        token=args.token,
    )
    config.ensure_dirs()

    client = ApiClient(config.api_base, token=config.token)
    worker = _register(client, config)
    worker_id = worker["id"]
    print(
        f"[worker] {worker_id} 已连接 {config.api_base} "
        f"slots={config.slots} tags={config.tags or '-'} isolate={config.isolate}",
        flush=True,
    )

    stop = threading.Event()
    executor = ThreadPoolExecutor(max_workers=config.slots)
    futures: dict[Future, dict] = {}
    jobs: list[dict] = []

    try:
        while True:
            _collect(futures)
            capacity = config.slots - len(futures)
            jobs = []
            if capacity > 0:
                try:
                    jobs = client.claim(worker_id, config.tags, capacity)
                except Exception as exc:  # noqa: BLE001 - 轮询容错
                    logger.warning("领取分片失败：%s", exc)
                for job in jobs:
                    logger.info("领取分片 %s（批次 %s）", job["shard_id"], job["batch_id"])
                    future = executor.submit(run_shard, job, client, config, worker_id, stop)
                    futures[future] = job

            try:
                client.heartbeat(worker_id, len(futures))
            except Exception as exc:  # noqa: BLE001
                logger.debug("心跳失败：%s", exc)

            if args.once and not jobs and not futures:
                break
            stop.wait(config.poll_interval if not args.once else 0.5)
    except KeyboardInterrupt:
        print("[worker] 收到中断，等待进行中的分片退出...", flush=True)
    finally:
        stop.set()
        executor.shutdown(wait=True)

    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())