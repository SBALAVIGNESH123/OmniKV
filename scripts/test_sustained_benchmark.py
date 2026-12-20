"""Exercise the checker with a frozen v1 report and both live smoke reports."""

import json
import sys
from pathlib import Path

if __package__:
    from .check_sustained_benchmark import check
else:
    from check_sustained_benchmark import check


def expect_rejection(report, reason):
    try:
        check(report)
    except AssertionError:
        return
    raise AssertionError(f"checker accepted {reason}")


def main(normal_path, deferred_path):
    legacy_path = Path(__file__).parent / "fixtures" / "sustained-v1.json"
    legacy = json.loads(legacy_path.read_text(encoding="utf-8"))
    assert legacy["schema_version"] == 1
    check(legacy)

    normal = json.loads(normal_path.read_text(encoding="utf-8"))
    deferred = json.loads(deferred_path.read_text(encoding="utf-8"))
    for report, mode in ((normal, False), (deferred, True)):
        assert report["schema_version"] == 2
        assert report["metadata"]["profile"] == "smoke"
        assert report["defer_maintenance"] is mode
        check(report)

    for version in (3, True, 1.0):
        expect_rejection(dict(legacy, schema_version=version), f"schema version {version!r}")

    backlog = deferred["backlog_at_stop"]
    for field in ("memtable_entries", "l0_tables", "l1_tables"):
        invalid = {**backlog, field: backlog[field] + 1}
        expect_rejection(dict(deferred, backlog_at_stop=invalid), f"invalid deferred {field}")


if __name__ == "__main__":
    if not __debug__:
        sys.exit("Run without Python optimization to enable checks")
    _, normal_file, deferred_file = sys.argv
    main(Path(normal_file), Path(deferred_file))
