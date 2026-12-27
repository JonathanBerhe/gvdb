"""Tests for the ``gvdb`` command against a real server."""

import io
import json

import pytest

from gvdb.cli import UPSERT_BATCH_SIZE, main

COLLECTION = "cli_test"

VECTORS = [
    {"id": 1, "vector": [1.0, 0.0], "metadata": {"color": "red", "price": 5}},
    {"id": 2, "vector": [0.0, 1.0], "metadata": {"color": "blue", "price": 7}},
    {"id": 3, "vector": [0.5, 0.5]},
]


def _json_lines(records: list[dict]) -> str:
    return "".join(json.dumps(record) + "\n" for record in records)


@pytest.fixture
def gvdb(server_address, capsys):
    """Run the command. Returns the objects that it printed."""

    def run(*args: str) -> list[dict]:
        main(["--address", server_address, *args])
        return [json.loads(line) for line in capsys.readouterr().out.splitlines()]

    return run


@pytest.fixture
def collection(gvdb, tmp_path):
    """A collection that holds VECTORS."""
    path = tmp_path / "vectors.jsonl"
    path.write_text(_json_lines(VECTORS))
    gvdb("create", COLLECTION, "--dimension", "2", "--index", "flat")
    try:
        assert gvdb("upsert", COLLECTION, str(path)) == [{"upserted": 3}]
        yield COLLECTION
    finally:
        gvdb("drop", COLLECTION)


def test_health_and_stats(gvdb):
    assert gvdb("health")[0]["message"]
    assert "total_vectors" in gvdb("stats")[0]


def test_collections(gvdb, collection):
    listed = {c["name"]: c for c in gvdb("collections")}
    assert listed[collection]["dimension"] == 2
    assert listed[collection]["vector_count"] == 3


def test_search(gvdb, collection):
    results = gvdb("search", collection, "[1.0, 0.0]", "--top-k", "2")
    assert [r["id"] for r in results] == [1, 3]
    assert results[0]["metadata"] == {"color": "red", "price": 5}
    assert "metadata" not in results[1]


def test_search_with_filter(gvdb, collection):
    results = gvdb("search", collection, "[1.0, 0.0]", "--filter", "color = 'blue'")
    assert [r["id"] for r in results] == [2]


def test_search_reads_the_vector_from_stdin(gvdb, collection, monkeypatch):
    monkeypatch.setattr("sys.stdin", io.StringIO("[0.0, 1.0]\n"))
    assert gvdb("search", collection, "-", "--top-k", "1")[0]["id"] == 2


def test_get(gvdb, collection):
    assert gvdb("get", collection, "1", "3") == [VECTORS[0], VECTORS[2]]


def test_get_reports_a_missing_id(gvdb, collection, capsys):
    with pytest.raises(SystemExit, match="not found: 98, 99"):
        gvdb("get", collection, "1", "99", "98")
    assert json.loads(capsys.readouterr().out)["id"] == 1


def test_list_pages(gvdb, collection, capsys, server_address):
    main(["--address", server_address, "list", collection, "--limit", "2"])
    page = capsys.readouterr()
    first = [json.loads(line) for line in page.out.splitlines()]
    assert "--offset 2" in page.err

    second = gvdb("list", collection, "--limit", "2", "--offset", "2")
    assert sorted(v["id"] for v in first + second) == [1, 2, 3]
    assert all("vector" not in v for v in first + second)


def test_list_with_vectors(gvdb, collection):
    listed = gvdb("list", collection, "--vectors")
    assert sorted(listed, key=lambda v: v["id"]) == VECTORS


def test_delete(gvdb, collection):
    assert gvdb("delete", collection, "1", "2", "99") == [{"deleted": 2}]
    assert [v["id"] for v in gvdb("list", collection)] == [3]


def test_upsert_replaces_a_vector_from_stdin(gvdb, collection, monkeypatch):
    record = {"id": 1, "vector": [0.25, 0.75], "metadata": {"color": "grün"}}
    monkeypatch.setattr("sys.stdin", io.StringIO(_json_lines([record])))
    assert gvdb("upsert", collection, "-") == [{"upserted": 1}]
    assert gvdb("get", collection, "1") == [record]
    assert len(gvdb("list", collection)) == 3


def test_upsert_reports_the_batches_before_an_error(gvdb, collection, tmp_path, capsys):
    records = [{"id": i, "vector": [1.0, 0.0]} for i in range(1, UPSERT_BATCH_SIZE + 1)]
    path = tmp_path / "broken.jsonl"
    path.write_text(_json_lines(records) + "\n{not json}\n")
    with pytest.raises(SystemExit, match=f"line {UPSERT_BATCH_SIZE + 2}: "):
        gvdb("upsert", collection, str(path))
    assert json.loads(capsys.readouterr().out) == {"upserted": UPSERT_BATCH_SIZE}


def test_server_error_exits_with_its_status(gvdb):
    with pytest.raises(SystemExit, match="gvdb: NOT_FOUND: "):
        gvdb("search", "cli_no_such_collection", "[1.0]")


@pytest.mark.parametrize(
    ("line", "message"),
    [
        ("[1, 2]", "expected an object"),
        ('{"id": 1}', "expected an object"),
        ('{"id": 1, "vector": [1.0], "ttl": 5}', "expected an object"),
        ('{"id": "1", "vector": [1.0]}', "id must be an integer"),
        ('{"id": 1, "vector": ["a"]}', "array of numbers"),
        ('{"id": 1, "vector": [1.0], "metadata": {"tags": ["a"]}}', "metadata must be"),
        ('{"id": 1, "vector": [1.0], "metadata": {"tag": null}}', "metadata must be"),
    ],
)
def test_upsert_refuses_a_bad_line(line, message, monkeypatch):
    monkeypatch.setattr("sys.stdin", io.StringIO(line))
    with pytest.raises(SystemExit, match=f"gvdb: line 1: .*{message}"):
        main(["upsert", COLLECTION, "-"])


@pytest.mark.parametrize("vector", ["0.1, 0.2", "0.1", '["a"]'])
def test_search_refuses_a_bad_vector(vector):
    with pytest.raises(SystemExit, match="gvdb: a vector must be a JSON array"):
        main(["search", COLLECTION, vector])


def test_missing_file():
    with pytest.raises(SystemExit, match="gvdb: .*no_such_file.jsonl"):
        main(["upsert", COLLECTION, "no_such_file.jsonl"])


def test_connection_settings_from_the_environment(monkeypatch, capsys):
    calls = []

    class FakeClient:
        def __init__(self, address, **options):
            calls.append((address, options))

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def health_check(self):
            return "ok"

    monkeypatch.setattr("gvdb.cli.GVDBClient", FakeClient)
    monkeypatch.setenv("GVDB_ADDRESS", "from-env:1")
    monkeypatch.setenv("GVDB_API_KEY", "env-key")
    main(["health"])
    main(["--address", "from-flag:2", "--api-key", "flag-key", "--tls", "health"])
    assert calls == [
        ("from-env:1", {"api_key": "env-key", "tls": False}),
        ("from-flag:2", {"api_key": "flag-key", "tls": True}),
    ]
