def test_group_crud_and_tree(client):
    root = client.post("/api/groups", json={"name": "电商项目", "description": "主线"}).json()
    assert root["id"] > 0

    child = client.post("/api/groups", json={"name": "数码类目", "parent_id": root["id"]}).json()
    assert child["parent_id"] == root["id"]

    tree = client.get("/api/groups").json()
    assert len(tree) == 1
    assert tree[0]["name"] == "电商项目"
    assert tree[0]["children"][0]["name"] == "数码类目"

    renamed = client.patch(f"/api/groups/{child['id']}", json={"name": "图书类目"}).json()
    assert renamed["name"] == "图书类目"


def test_group_rejects_duplicate_sibling_name(client):
    client.post("/api/groups", json={"name": "A"})
    resp = client.post("/api/groups", json={"name": "A"})
    assert resp.status_code == 409


def test_group_rejects_cycle(client):
    root = client.post("/api/groups", json={"name": "root"}).json()
    child = client.post("/api/groups", json={"name": "child", "parent_id": root["id"]}).json()
    resp = client.patch(f"/api/groups/{root['id']}", json={"parent_id": child["id"]})
    assert resp.status_code == 400


def test_delete_group_with_children_conflicts(client):
    root = client.post("/api/groups", json={"name": "root"}).json()
    client.post("/api/groups", json={"name": "child", "parent_id": root["id"]})
    assert client.delete(f"/api/groups/{root['id']}").status_code == 409


def test_delete_empty_group(client):
    group = client.post("/api/groups", json={"name": "tmp"}).json()
    assert client.delete(f"/api/groups/{group['id']}").status_code == 204
    assert client.get("/api/groups").json() == []