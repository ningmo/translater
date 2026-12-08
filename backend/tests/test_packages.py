import io
import zipfile

import pytest

from .helpers import build_zip, upload


def test_upload_package(client, tmp_path):
    zip_path = build_zip(tmp_path)
    resp = upload(client, zip_path)
    assert resp.status_code == 201, resp.text
    data = resp.json()
    assert data["name"] == "demo_task"
    assert data["version"] == "1.0.0"
    assert data["type"] == "crawler"
    assert data["output"]["primary_key"] == ["item_id"]
    assert [p["name"] for p in data["params"]] == ["keyword", "category"]
    assert data["checksum"]


def test_upload_duplicate_conflicts(client, tmp_path):
    assert upload(client, build_zip(tmp_path)).status_code == 201
    assert upload(client, build_zip(tmp_path)).status_code == 409


def test_upload_invalid_manifest_returns_errors(client, tmp_path):
    bad = """
    name: Bad-Name
    version: 1
    type: crawler
    entry: main
    """
    resp = upload(client, build_zip(tmp_path, manifest=bad))
    assert resp.status_code == 400
    detail = resp.json()["detail"]
    assert detail["errors"]


def test_upload_non_zip(client, tmp_path):
    path = tmp_path / "not.zip"
    path.write_text("hello", encoding="utf-8")
    resp = upload(client, path)
    assert resp.status_code == 400


def test_upload_rejects_zip_slip(client, tmp_path):
    zip_path = tmp_path / "evil.zip"
    with zipfile.ZipFile(zip_path, "w") as zf:
        zf.writestr("../../evil.py", "print(1)")
        zf.writestr("manifest.yaml", "name: x\nversion: 1.0.0\ntype: crawler\nentry: main:X\n")
    resp = upload(client, zip_path)
    assert resp.status_code == 400
    assert "非法路径" in resp.text


def test_upload_nested_package(client, tmp_path):
    zip_path = build_zip(tmp_path, prefix="my_task/")
    resp = upload(client, zip_path)
    assert resp.status_code == 201, resp.text


def test_list_and_delete_package(client, tmp_path):
    pkg = upload(client, build_zip(tmp_path)).json()
    listing = client.get("/api/packages").json()
    assert listing["total"] == 1
    assert listing["items"][0]["id"] == pkg["id"]

    assert client.delete(f"/api/packages/{pkg['id']}").status_code == 204
    assert client.get("/api/packages").json()["total"] == 0


def test_download_package(client, tmp_path):
    pkg = upload(client, build_zip(tmp_path)).json()
    resp = client.get(f"/api/packages/{pkg['id']}/download")
    assert resp.status_code == 200
    with zipfile.ZipFile(io.BytesIO(resp.content)) as zf:
        assert "manifest.yaml" in zf.namelist()


def test_inspect_package_does_not_persist(client, tmp_path):
    zip_path = build_zip(tmp_path)
    with zip_path.open("rb") as fh:
        resp = client.post(
            "/api/packages/inspect",
            files={"file": ("p.zip", fh, "application/zip")},
        )
    assert resp.status_code == 200, resp.text
    assert resp.json()["name"] == "demo_task"
    assert client.get("/api/packages").json()["total"] == 0