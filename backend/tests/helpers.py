"""测试用的任务包构造工具。"""

import textwrap
import zipfile
from pathlib import Path

DEFAULT_MANIFEST = textwrap.dedent(
    """
    name: demo_task
    version: 1.0.0
    type: crawler
    entry: main:DemoTask
    description: 测试任务
    params:
      - name: keyword
        type: string
        required: true
      - name: category
        type: enum
        multiple: true
        options: [a, b]
        splittable: true
    limits:
      max_results_per_query: 10000
    output:
      primary_key: [item_id]
    """
)

DEFAULT_MAIN = textwrap.dedent(
    """
    from collector_sdk import Crawler


    class DemoTask(Crawler):
        def run(self, ctx, params, checkpoint):
            for i in range(3):
                yield {"item_id": i, "keyword": params.get("keyword", "")}
    """
)


def build_zip(
    tmp_path: Path,
    *,
    manifest: str = DEFAULT_MANIFEST,
    main_py: str = DEFAULT_MAIN,
    extra_files: dict[str, str] | None = None,
    prefix: str = "",
) -> Path:
    zip_path = tmp_path / "package.zip"
    with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(f"{prefix}manifest.yaml", manifest)
        zf.writestr(f"{prefix}main.py", main_py)
        zf.writestr(f"{prefix}requirements.txt", "")
        for name, content in (extra_files or {}).items():
            zf.writestr(f"{prefix}{name}", content)
    return zip_path


def upload(client, zip_path: Path, filename: str = "package.zip", headers: dict | None = None):
    with zip_path.open("rb") as fh:
        return client.post(
            "/api/packages",
            files={"file": (filename, fh, "application/zip")},
            headers=headers,
        )

TRANSFORM_MANIFEST = textwrap.dedent(
    """
    name: demo_transform
    version: 1.0.0
    type: transform
    entry: main:DemoTransform
    output:
      primary_key: [item_id]
    """
)

TRANSFORM_MAIN = textwrap.dedent(
    """
    from collector_sdk import Transform


    class DemoTransform(Transform):
        def process(self, ctx, records, checkpoint=None):
            for record in records:
                yield {
                    "item_id": record.get("item_id"),
                    "cleaned": True,
                    "source_batch_id": record.get("_batch_id"),
                }
    """
)


def build_transform_zip(tmp_path: Path, *, manifest: str = TRANSFORM_MANIFEST, main_py: str = TRANSFORM_MAIN) -> Path:
    zip_path = tmp_path / "transform.zip"
    with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("manifest.yaml", manifest)
        zf.writestr("main.py", main_py)
        zf.writestr("requirements.txt", "")
    return zip_path


def upload_transform(client, zip_path: Path):
    with zip_path.open("rb") as fh:
        return client.post(
            "/api/packages",
            files={"file": ("transform.zip", fh, "application/zip")},
        )
