# 多任务数据采集平台

跨平台任务代码上传 · 任务分组 · 批次执行 · 断点续跑 · 自动重试 · 多数据源存储 · 数据预览。
方案文档见 [docs/数据采集平台实施方案.md](docs/数据采集平台实施方案.md)。

## 已实现（阶段 1–7）

- **任务包契约**：`manifest.yaml` 定义参数、拆分维度、单查询上限与写入主键；`collector` CLI 本地校验/试跑/打包。
- **任务包管理**：zip 上传、manifest 校验、zip-slip / 压缩炸弹防护、同名同版本去重、本地目录或 MinIO/S3 存储。
- **任务与分组**：树形分组、任务创建（根据 manifest 自动生成参数表单）、试运行预览（隔离子进程）。
- **数据源**：SQLite / PostgreSQL / MySQL / ClickHouse / MongoDB / JSONL 文件；密码 Fernet 加密；连接测试与目标表预览。
- **执行引擎**：批次 → 分片 → Worker 领取；子进程执行任务代码；进度、断点、日志回传。
- **存储**：按样本推断表结构、自动建表、新字段自动加列、按主键 upsert、写入系统字段 `_batch_id/_shard_id/_crawled_at`。
- **可靠性**：可重试/致命错误区分、指数退避重试、心跳看门狗回收、从断点续跑、暂停/恢复/取消、重跑失败分片。
- **条件自动拆分**：调用任务 `count()` 估算结果数，超过单查询上限时按多选枚举 / 数值区间 / 日期区间递归切分；无 `count` 时可选用静态切片；分片抓取触达上限时运行时自动再拆分。拆分树、最大分片数保护与截断告警均可见。
- **定时调度**：Cron / 固定间隔 / 一次性三种触发，持久化到数据库，API 内后台线程扫描；防重入（上一批未结束跳过）、停机补跑上限、立即触发入口。
- **实时进度**：Worker 进度经 SSE（`GET /api/batches/{id}/events`）推送到批次详情页，运行中实时刷新记录数与分片状态。
- **数据导出**：按批次导出 CSV / Excel / JSONL / Parquet，异步写入对象存储后下载。
- **工作流**：DAG（节点=任务、边=依赖），表传递上游批次数据给转换任务；失败节点重跑；工作流级调度。
- **编排增强（P0）**：批次/工作流执行时间线（Gantt）、按原参数回放批次（转换复用上游批次）、节点错误分支（`on_error`，未触发的错误节点标记为 skipped）。
- **编排增强（P1）**：按日期区间回填（每天一个批次并注入日期参数）、事件触发器（Webhook 调用 / 文件到达）、工作流节点输出变量（下游参数可引用 `${节点.rows}` / `${节点.table}`）。
- **可靠性加固（P0/P1）**：独立分片心跳（长请求不被误回收）、异步流式导出、工作流运行级暂停/恢复/取消/超时、调度租约（多实例安全）、完整任务日志、POSIX 资源限制。
- **RBAC 与审计**：用户登录（admin/operator/viewer）、写操作审计日志、任务包审批与签名；DAG 节点支持条件分支（`when: "a.rows > 0"`），条件不满足时节点及其下游标记 skipped。
- **Redis 就绪队列**：分片进入 pending 时入队，Worker claim 优先消费；Redis 不可用时自动回退数据库轮询。
- **ForEach 扇出**：节点声明 `foreach: [x, y]` 与 `foreach_param`，运行时展开成多个节点并行，下游依赖自动汇聚。
- **更多存储**：ClickHouse（HTTP + ReplacingMergeTree）、MongoDB（主键 upsert）。
- **告警**：批次失败/部分成功、拆分截断、长时间无进度 → Webhook + 告警记录页。
- **访问控制**：可选的 API 令牌（前端「令牌」按钮、Worker `--token`）。
- **监控与部署**：`/metrics` Prometheus 指标、部署手册、Windows Worker 服务安装脚本。
- **生产化联调**：PostgreSQL 元数据 + S3（SeaweedFS）+ ClickHouse + MongoDB + 容器化后端/Worker 全部跑通。
- **界面**：任务、批次、任务包、数据源、分组、Worker 管理页；批次详情与数据预览。
- **迁移**：Alembic 初始迁移。

## 目录结构

```
backend/     FastAPI 服务：API、模型、批次编排、Alembic 迁移
core/        collector_core：schema 推断、数据源连接、SQL/文件 Sink、试运行子进程
sdk/         collector_sdk：任务代码契约（Crawler / Transform / Context）与 collector CLI
worker/      collector_worker：领取分片、子进程执行、进度/断点上报
frontend/    Vue 3 + Element Plus 管理界面
examples/    示例任务包 demo_crawler 与 mock 目标站点
scripts/     端到端验证脚本
deploy/      docker-compose（默认 PostgreSQL + 后端 + Worker，MongoDB / ClickHouse / S3 为可选 profile）
docs/        方案文档、部署手册、Kestra 对比、验收报告
```

## 快速启动

### 0. 容器化启动（推荐）

默认只启动 PostgreSQL + 后端 + Worker，任务包和导出文件存在后端容器的数据卷里：

```powershell
docker compose -f deploy/docker-compose.yml up -d --build
```

需要 MongoDB / ClickHouse 目标库或 S3 存储时，按需加 profile（`mongo` / `clickhouse` / `s3`），例如：

```powershell
docker compose -f deploy/docker-compose.yml --profile mongo up -d
```

前端开发服务器（需要 Node 18+，脚本会自动选用 nvm 里的 Node 22）：

```powershell
powershell -ExecutionPolicy Bypass -File scripts\start_frontend.ps1
```

打开 http://127.0.0.1:5173 ，右上角「令牌」填 `deploy/.env` 里的 `COLLECTOR_AUTH_TOKEN`（示例配置默认 `dev-token-change-me`）。
开启 RBAC（`COLLECTOR_RBAC_ENABLED=true`）后前端跳转登录页，用 `COLLECTOR_ADMIN_USERNAME` / `COLLECTOR_ADMIN_PASSWORD` 登录。

不用 Docker 时，本地开发默认 SQLite + 本地目录存储，按下面的步骤直接运行即可。

### 1. Python 环境

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r backend\requirements-dev.txt
pip install -e .\sdk -e .\core -e .\worker
```

### 2. 启动后端

```powershell
cd backend
uvicorn app.main:app --reload --port 8000
```

首次启动会在 `backend/data/` 下创建 SQLite 元数据库、示例数据源（本地示例库 / 本地文件输出）。
API 文档：http://127.0.0.1:8000/docs 。

生产环境用迁移建表：

```powershell
cd backend
$env:COLLECTOR_DATABASE_URL="postgresql+psycopg://collector:collector@127.0.0.1:5432/collector"
..\.venv\Scripts\alembic.exe upgrade head
```

### 3. 启动 Worker

```powershell
.\.venv\Scripts\Activate.ps1
collector-worker --api http://127.0.0.1:8000 --id w1 --slots 2 --no-isolate --cache .\.cache
```

- 去掉 `--no-isolate` 会按任务包 `requirements.txt` 创建并缓存独立 venv（跨平台隔离依赖）。
- `--tags proxy,linux` 用于匹配 manifest 中声明的 worker 标签。
- 详见 [worker/README.md](worker/README.md)。

### 4. 示例任务与 mock 站点

```powershell
# 终端 A：mock 商品站点（单查询 offset 上限 10000）
python examples\mock_site\server.py --port 8899 --items 15000

# 终端 B：打包示例任务包
collector pack examples\demo_crawler -o dist\demo_crawler.zip
```

在界面「任务包」上传 zip，「任务」中新建任务（参数 `api_base=http://127.0.0.1:8899`，类目选 electronics），点击「运行」。
批次页可看进度、暂停/恢复、查看分片断点与数据预览。

### 5. 前端

```powershell
cd frontend
npm install
npm run dev
```

打开 http://127.0.0.1:5173 （需要 Node 18+）。

## 验证

```powershell
# 单元测试
.\.venv\Scripts\python.exe -m pytest sdk\tests core\tests -q
cd backend; ..\.venv\Scripts\python.exe -m pytest -q

# 端到端（需先启动 mock、后端、Worker）
python scripts\e2e_smoke.py --api http://127.0.0.1:8000 --package dist\demo_crawler.zip
```

`e2e_smoke.py` 覆盖：基础抓取入库、429 限流自动重试、暂停/恢复保留断点。
`e2e_resume.py` 用于断点续跑场景（prepare 建批次，中断后 check 校验）。
`e2e_split.py` 覆盖：15000 条数据突破单查询 10000 条上限（按总数拆分与运行时再拆分两种路径）。
`e2e_phase5.py` 覆盖：interval 调度自动触发批次、SSE 实时进度事件、CSV/JSONL 导出内容校验。
`e2e_workflow.py` 覆盖：抓取 → 转换工作流、工作流调度、失败节点重跑。
`e2e_acceptance.py` 是一站式验收脚本，按阶段 2–7 逐项检查。
`e2e_production.py` 针对 PostgreSQL + S3 + ClickHouse + MongoDB 的生产化联调（17 项）。

## 主要配置

| 环境变量 | 默认值 | 说明 |
|---|---|---|
| `COLLECTOR_DATABASE_URL` | `sqlite:///backend/data/collector.db` | 元数据库 |
| `COLLECTOR_AUTO_CREATE_TABLES` | `true` | 启动自动建表；生产用 `false` + Alembic 迁移 |
| `COLLECTOR_STORAGE_BACKEND` | `local` | `local` / `s3` |
| `COLLECTOR_STORAGE_LOCAL_ROOT` | `backend/data/storage` | 本地存储目录 |
| `COLLECTOR_S3_ENDPOINT` / `_BUCKET` / `_ACCESS_KEY` / `_SECRET_KEY` | MinIO 默认值 | S3 兼容存储 |
| `COLLECTOR_SECRET_KEY` | 空 | Fernet key；未配置时密码以 base64 存储（仅开发） |
| `COLLECTOR_WORKER_STALE_SECONDS` | `90` | Worker 心跳超时，超时后分片回收 |
| `COLLECTOR_SPLIT_STALE_SECONDS` | `600` | 批次拆分超时，超时后批次标记失败 |
| `COLLECTOR_MAX_UPLOAD_MB` | `50` | 任务包大小上限 |
| `COLLECTOR_REDIS_URL` | 空 | Redis 就绪队列；空时 Worker 轮询数据库领取 |
| `COLLECTOR_SCHEDULER_ENABLED` | `true` | 进程内调度线程；测试环境可关 |
| `COLLECTOR_AUTH_TOKEN` | 空 | 兼容模式访问令牌（`X-API-Token`） |
| `COLLECTOR_RBAC_ENABLED` | `false` | 开启用户登录与角色控制 |
| `COLLECTOR_ADMIN_USERNAME` / `_PASSWORD` | `admin` / `admin123` | 首次启动自动创建的管理员 |
| `COLLECTOR_ALERT_WEBHOOK_URL` | 空 | 告警 Webhook；空则只记录不发送 |

完整列表见 [.env.example](.env.example)。

## 运行机制要点

- **数据先写，游标后写**：任务代码 `ctx.save_checkpoint` 触发时，子进程会先 flush 当前缓冲并写入目标库，再上报断点；配合主键 upsert，重试/续跑不会产生重复数据。
- **试运行隔离**：试运行通过独立子进程执行任务代码，不影响 API 进程。
- **Worker 容错**：分片带心跳；Worker 崩溃后由看门狗回收并重新排队，下一次执行从断点继续。
- **执行隔离**：Worker 以子进程运行任务代码，stdout 仅用于协议，任务 print 被重定向到 stderr。
- **拆分**：批次先进入 `splitting` 状态，后台通过独立子进程调用任务 `count()` 逐节点探测并生成分片；同一批次内探测结果缓存。分片抓取触发 `TruncatedError` 时，平台按当前条件再切一刀生成子分片，父分片标记为「已拆分」。
- **调度**：调度存在 `schedule` 表，API 启动时拉起后台扫描线程（每秒）；触发即创建批次并同步拆分。`skip_if_running` 打开时，任务有进行中批次则跳过并记录原因。API 重启后错过的调度最多补跑一次（1 小时内的）。
- **导出**：导出为先写临时文件再上传对象存储；CSV/JSONL 流式写出，Excel/Parquet 需要数据全部载入（openpyxl / pyarrow）。

## 当前阶段边界

阶段 1–7 全部完成，方案中的功能均已落地。已知边界：

- 调度、SSE 事件流是 API 进程内状态，**后端需单实例**运行；多实例部署需先把调度与事件流外置（见部署手册「扩容」）。
- 权限已支持用户/角色（admin/operator/viewer）与审计，但**没有分组级 ACL**；多租户场景仍需补充。
- 任务包审批为管理员通过/拒绝，签名是服务端 HMAC 校验值，尚未实现外部 GPG 签名与发布流程。
- 工作流支持条件分支（`when`）、错误分支（`on_error`）与 ForEach 静态列表扇出，但没有循环/子流程与任务间流式传递；ForEach 暂不支持从上游输出动态取列表。
- Redis 就绪队列已落地，且保留数据库轮询兜底。
- 生产化联调已用真实 ClickHouse 24.8 / MongoDB 7 / PostgreSQL 16 / SeaweedFS 验证，见
  `scripts/e2e_production.py` 与验收报告；容器化后端/Worker 见 `deploy/docker-compose.yml`。
- 前端任务包上传暂只支持 zip，没有在线编辑器。

更多对比见 [docs/kestra对比.md](docs/kestra对比.md)，验收清单见 [docs/验收报告.md](docs/验收报告.md)，部署见 [docs/部署手册.md](docs/部署手册.md)。
