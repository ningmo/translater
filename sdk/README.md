# collector_sdk

任务代码与平台之间的契约。任务包是一个 zip，平台执行其中的 `entry` 类。

## 任务包结构

```
my_task/
├── manifest.yaml
├── requirements.txt
└── main.py
```

## manifest.yaml

```yaml
name: demo_search          # 小写蛇形，平台内唯一
version: 1.0.0             # 语义化版本
type: crawler              # crawler | transform
entry: main:DemoSearch     # module:Class
description: 示例采集任务
platforms: [linux, windows]
worker_tags: [proxy]

params:                    # 同时用于生成任务表单与拆分维度
  - name: keyword
    type: string
    required: true
  - name: category
    type: enum
    multiple: true
    options: [{value: electronics, label: 数码}, {value: books, label: 图书}]
    splittable: true       # 多选参数按每个选项拆成独立分片
    split: {mode: enum_union}
  - name: price
    type: range_number
    splittable: true
    split: {mode: bisect, min: 0, max: 100000}

limits:
  max_results_per_query: 10000   # 目标平台单查询上限，超过则拆分
  rate_limit_per_sec: 5

output:
  primary_key: [item_id]         # 平台按此去重/upsert
  schema: auto                   # auto 或显式字段定义
```

### 参数类型

| type | 说明 | 可拆分 |
|---|---|---|
| string / int / float / bool / date | 普通值 | 否 |
| enum | 枚举；`multiple: true` 为多选 | 是 |
| range_number | 数值区间 | 是 |
| range_date | 日期区间 | 是 |

### 拆分方式

- `enum_union`：多选参数按每个选项拆成独立条件（笛卡尔积）。
- `bisect`：区间二分，直到该条件下结果数不超过 `max_results_per_query`。
- `step`：按 `step` / `min_unit` 固定切片。

## 任务代码

```python
from collector_sdk import Crawler, Context, RetryableError

class DemoSearch(Crawler):
    def count(self, ctx: Context, params: dict) -> int | None:
        """可选：返回总数，供拆分器决定是否继续切分。"""

    def run(self, ctx: Context, params: dict, checkpoint: dict | None):
        page = (checkpoint or {}).get("page", 1)
        session = ctx.http_session()
        while True:
            resp = session.get("https://example.com/api/search", params={**params, "page": page})
            if resp.status_code == 429:
                raise RetryableError("被限流", retry_after=30)
            items = resp.json()["items"]
            if not items:
                return
            for item in items:
                yield item
            page += 1
            ctx.save_checkpoint({"page": page})   # 数据先入库，游标后写
            ctx.progress(done=ctx.records_yielded, total=ctx.estimated_total)
```

## 本地工具

```powershell
collector validate .\my_task --check-import
collector run .\my_task --params '{"keyword":"phone"}' --limit 100 --out out.jsonl
collector pack .\my_task -o my_task.zip
```

`--checkpoint-file` 写入断点文件，重复执行同一条命令会从断点继续。