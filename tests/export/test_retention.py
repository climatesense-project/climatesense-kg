"""Tests for RDF snapshot retention pruning."""

from datetime import datetime
from pathlib import Path
from unittest.mock import Mock

import pytest

from climatesense_kg.export import RdfExporter, retain_latest_snapshots
from climatesense_kg.rdf_generation.generator import RDFGenerator

BASE = "http://data.climatesense-project.eu"


def _exporter(template: str, keep_latest: int) -> RdfExporter:
    reader = Mock()
    reader.count.return_value = 0
    reader.iter_batches.return_value = iter(())
    return RdfExporter(
        reader,
        Mock(),
        RDFGenerator(BASE),
        output_path_template=template,
        enrichment_graphs={},
        keep_latest=keep_latest,
    )


def _make_snapshot_dirs(root: Path, names: list[str]) -> list[Path]:
    dirs = []
    for name in names:
        snapshot = root / name
        snapshot.mkdir(parents=True)
        (snapshot / "desmog.nt.gz").write_bytes(b"<s> <p> <o> .\n")
        dirs.append(snapshot)
    return dirs


def test_retention_disabled_when_keep_latest_zero(tmp_path: Path) -> None:
    dirs = _make_snapshot_dirs(
        tmp_path, ["2026-08-13_000000", "2026-08-14_000000", "2026-08-15_000000"]
    )

    removed = retain_latest_snapshots(tmp_path, 0)

    assert removed == ()
    assert all(path.is_dir() for path in dirs)


def test_retention_keeps_newest_and_deletes_oldest(tmp_path: Path) -> None:
    dirs = _make_snapshot_dirs(
        tmp_path,
        [
            "2026-08-11_000000",
            "2026-08-12_000000",
            "2026-08-13_000000",
            "2026-08-14_000000",
            "2026-08-15_000000",
        ],
    )

    removed = retain_latest_snapshots(tmp_path, 3)

    assert set(removed) == set(dirs[:2])
    assert not dirs[0].exists()
    assert not dirs[1].exists()
    assert all(path.is_dir() for path in dirs[2:])


def test_retention_protects_dir_with_scratch_files(tmp_path: Path) -> None:
    dirs = _make_snapshot_dirs(tmp_path, ["2026-08-14_000000", "2026-08-15_000000"])
    (dirs[0] / ".desmog.nt.gz.lock").touch()

    removed = retain_latest_snapshots(tmp_path, 1)

    assert removed == ()
    assert all(path.is_dir() for path in dirs)


def test_retention_ignores_non_directory_entries(tmp_path: Path) -> None:
    dirs = _make_snapshot_dirs(tmp_path, ["2026-08-14_000000", "2026-08-15_000000"])
    catalog = tmp_path / "graphs.ttl"
    catalog.write_text("<s> <p> <o> .\n", encoding="utf-8")

    removed = retain_latest_snapshots(tmp_path, 1)

    assert removed == (dirs[0],)
    assert not dirs[0].exists()
    assert catalog.is_file()


def test_retention_raises_for_missing_root(tmp_path: Path) -> None:
    with pytest.raises(RuntimeError, match="not a directory"):
        retain_latest_snapshots(tmp_path / "missing", 3)


def test_template_without_directory_is_rejected() -> None:
    with pytest.raises(ValueError, match="must place artifacts under a directory"):
        _exporter("{SOURCE}.nt.gz", keep_latest=0)


def test_retention_targets_flat_snapshot_root(tmp_path: Path) -> None:
    data = tmp_path / "data"
    root = data / "rdf"
    root.mkdir(parents=True)
    (data / "postgres").mkdir()
    older = root / "2026-08-14_000000"
    kept = root / "2026-08-15_000000"
    for snapshot in (older, kept):
        snapshot.mkdir()
        (snapshot / "claimreviewdata.nt.gz").write_bytes(b"<s> <p> <o> .\n")
    exporter = _exporter(str(root / "{SOURCE}.nt.gz"), keep_latest=1)

    report = exporter.run(("claimreviewdata",), datetime(2026, 8, 16))

    assert not older.exists()
    assert kept.is_dir()
    assert (data / "postgres").is_dir()
    assert report.artifacts[0].complete


def test_retention_prunes_shipped_template_snapshot_root(tmp_path: Path) -> None:
    root = tmp_path / "data" / "rdf"
    root.mkdir(parents=True)
    oldest = root / "2026-08-13_000000"
    kept = root / "2026-08-14_000000"
    for snapshot in (oldest, kept):
        snapshot.mkdir()
        (snapshot / "claimreviewdata.nt.gz").write_bytes(b"<s> <p> <o> .\n")
    exporter = _exporter(
        str(root / "{DATETIME}" / "{SOURCE}.nt.gz"),
        keep_latest=2,
    )

    report = exporter.run(("claimreviewdata",), datetime(2026, 8, 15))

    assert not oldest.exists()
    assert kept.is_dir()
    assert (root / "2026-08-15_000000" / "claimreviewdata.nt.gz").is_file()
    assert report.artifacts[0].complete


def test_retention_targets_deep_snapshot_root(tmp_path: Path) -> None:
    root = tmp_path / "data" / "rdf" / "snapshots"
    root.mkdir(parents=True)
    (root.parent / "catalog").mkdir()
    oldest = root / "2026-08-13_000000"
    kept = root / "2026-08-14_000000"
    for snapshot in (oldest, kept):
        snapshot.mkdir()
        (snapshot / "claimreviewdata.nt.gz").write_bytes(b"<s> <p> <o> .\n")
    exporter = _exporter(
        str(root / "{DATETIME}" / "{SOURCE}.nt.gz"),
        keep_latest=2,
    )

    report = exporter.run(("claimreviewdata",), datetime(2026, 8, 15))

    assert not oldest.exists()
    assert kept.is_dir()
    assert (root.parent / "catalog").is_dir()
    assert report.artifacts[0].complete
