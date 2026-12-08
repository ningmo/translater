# collector-worker

执行节点：向平台注册、轮询领取分片、以子进程运行任务代码、上报进度与断点。

## 启动

```powershell
collector-worker --api http://127.0.0.1:8000 --id w1 --slots 2 --no-isolate
```

或：

```powershell
python -m collector_worker --api http://127.0.0.1:8000 --id w1 --slots 2 --no-isolate
```

### 参数

| 参数 | 说明 |
|---|---|
| `--api` | 平台地址，默认 `http://127.0.0.1:8000` |
| `--id` | Worker 标识；不填自动生成 |
| `--tags` | 标签，逗号分隔。任务包 manifest 的 `worker_tags` 是子集时才会派给该 Worker |
| `--slots` | 并发执行分片数 |
| `--cache` | 任务包与虚拟环境缓存目录，默认 `~/.collector-platform` |
| `--no-isolate` | 不创建独立 venv，直接用 Worker 解释器（本地调试） |
| `--once` | 领取一轮、执行完后退出（便于验证） |
| `--poll-interval` | 领取分片轮询间隔秒数 |

### 依赖隔离

默认情况下，Worker 读取任务包内的 `requirements.txt`，按包 checksum 创建并缓存独立 venv，并把本仓库的 `sdk/` 与 `core/` 安装进去，然后在其中运行任务代码。`requirements.txt` 为空时直接使用 Worker 解释器。

Windows / Linux / macOS 均可运行；manifest 的 `platforms` 字段用于声明任务兼容平台（调度侧按标签筛选）。

## 协议

1. `POST /api/workers/register` 注册并上报主机、平台、标签、并发数。
2. `POST /api/workers/claim` 领取分片，返回任务包下载地址、参数、断点、目标库 Sink 配置、超时与重试策略。
3. 子进程逐页抓取：每 500 条或 5 秒 flush 一次并上报进度；任务代码保存断点时先写数据再上报游标。
4. `POST /api/workers/shards/{id}/progress` 返回 `cancel=true` 时（批次暂停/取消），Worker 通过取消文件让子进程在安全点退出。
5. `POST /api/workers/shards/{id}/finish` 上报成功 / 失败 / 取消，以及记录数、断点、推断 schema 和日志尾部。

Worker 崩溃时心跳停止，平台在 `COLLECTOR_WORKER_STALE_SECONDS` 后回收分片并重新排队，下一次执行从已保存的断点继续。
