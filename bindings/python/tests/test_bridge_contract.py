import base64
import json
from pathlib import Path
import tempfile

import omnikv
import pytest


def test_upgrade_legacy_namespaces_from_wal(tmp_path, monkeypatch) -> None:
    # Written by the Python bridge at 54dd710 with relative manifest paths.
    fixture = Path(__file__).with_name("legacy_store.json")
    files = json.loads(fixture.read_text(encoding="utf-8"))
    monkeypatch.chdir(tmp_path)
    for name in (
        "manifest.json",
        "manifest.json_base.bin",
        "manifest.json_base.bloom",
        "manifest.json_heap.bin",
        "wal.bin",
    ):
        Path(name).write_bytes(base64.b64decode(files[name], validate=True))

    with pytest.raises(RuntimeError, match="require migration"):
        omnikv.EmbeddedOmniKv.open(".", "a")
    db = omnikv.EmbeddedOmniKv.open_upgrading(".", "a")
    assert db.get("k") == "old"
    assert db.get("event/1:2") is None
    db.close()

    reopened = omnikv.open_embedded(".", namespace="b")
    assert reopened.get("event/1:2") == "second"
    assert reopened.get("k") is None
    reopened.close()


def test_upgrading_open_on_fresh_and_current_stores(tmp_path) -> None:
    path = str(tmp_path)
    db = omnikv.EmbeddedOmniKv.open_upgrading(path, "a:b")
    db.put("k", "original")
    db.close()
    again = omnikv.EmbeddedOmniKv.open_upgrading(path, "a:b")
    assert again.get("k") == "original"
    again.close()


def test_colon_namespaces_and_root_have_separate_keys(tmp_path) -> None:
    root = omnikv.EmbeddedOmniKv.open_dir(str(tmp_path))
    a = root.scoped("a")
    ab = root.scoped("a:b")
    a.put("b:k", "one")
    ab.put("k", "two")
    assert a.scan_prefix("b:") == [{"key": "b:k", "value": "one"}]
    assert ab.get("k") == "two"
    assert root.scan_prefix("__omnikv_ns") == []
    with pytest.raises(ValueError):
        root.put("__omnikv_ns;a:b!k", "bad")
    a.close()
    ab.close()
    root.close()
    reopened = omnikv.open_embedded(str(tmp_path), namespace="a:b")
    assert reopened.get("k") == "two"
    reopened.close()


def test_prefix_limit_counts_visible_unicode_keys() -> None:
    with tempfile.TemporaryDirectory() as data_dir:
        db = omnikv.open_embedded(data_dir, namespace="tenant")
        db.put("k1", "first")
        db.put("k\U0010fffftail", "last")
        assert db.scan_prefix("k", 0) == []
        assert db.scan_prefix("k", 1) == [{"key": "k1", "value": "first"}]
        assert db.scan_prefix("k")[-1] == {"key": "k\U0010fffftail", "value": "last"}
        db.close()


def test_python_bridge_contract_survives_reopen() -> None:
    with tempfile.TemporaryDirectory() as data_dir:
        db = omnikv.open_embedded(data_dir, namespace="sketchlog")
        sequence = db.put("stream/a", "payload-1")

        assert isinstance(sequence, int)
        assert sequence > 0
        assert db.get("stream/a") == "payload-1"
        assert db.scan_prefix("stream/") == [{"key": "stream/a", "value": "payload-1"}]
        assert db.stats()["sequence"] >= sequence

        db.sync()
        db.close()

        reopened = omnikv.EmbeddedOmniKv.open(data_dir, namespace="sketchlog")
        assert reopened.get("stream/a") == "payload-1"

        other_namespace = reopened.scoped("other")
        assert other_namespace.get("stream/a") is None
        other_namespace.close()

        reopened.delete("stream/a")
        reopened.sync()
        assert reopened.get("stream/a") is None
        reopened.close()

        root = omnikv.EmbeddedOmniKv.open_dir(data_dir)
        scoped = root.scoped("sketchlog")
        assert scoped.get("stream/a") is None
        scoped.close()
        root.close()


def test_closed_python_bridge_handle_rejects_operations() -> None:
    with tempfile.TemporaryDirectory() as data_dir:
        db = omnikv.open_embedded(data_dir, namespace="sketchlog")
        db.close()

        try:
            db.get("stream/a")
        except RuntimeError as exc:
            assert "closed" in str(exc)
        else:
            raise AssertionError("closed handle should reject reads")
