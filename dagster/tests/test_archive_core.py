import io
import sys
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "kpdw"))
from archive_core import (  # noqa: E402
    Partition,
    archive_partition,
    find_expired_partitions,
    landing_roots,
)


class FakeFiles:
    """Minimaler Ersatz für WorkspaceClient.files mit einem In-Memory-Dateibaum."""

    def __init__(self, files: dict[str, bytes]):
        self.files = dict(files)
        self.dirs = set()
        for path in files:
            parts = path.split("/")
            for i in range(2, len(parts)):
                self.dirs.add("/".join(parts[:i]))
        self.deleted_dirs = []

    def list_directory_contents(self, directory):
        directory = directory.rstrip("/")
        seen = set()
        for d in sorted(self.dirs):
            if d.rsplit("/", 1)[0] == directory and d not in seen:
                seen.add(d)
                yield SimpleNamespace(path=d, name=d.rsplit("/", 1)[1], is_directory=True, file_size=None)
        for f, data in sorted(self.files.items()):
            if f.rsplit("/", 1)[0] == directory:
                yield SimpleNamespace(path=f, name=f.rsplit("/", 1)[1], is_directory=False, file_size=len(data))

    def download(self, path):
        return SimpleNamespace(contents=io.BytesIO(self.files[path]))

    def delete(self, path):
        del self.files[path]

    def delete_directory(self, path):
        assert not any(f.startswith(path + "/") for f in self.files), f"{path} nicht leer"
        assert not any(d.startswith(path + "/") for d in self.dirs), f"{path} hat Unterordner"
        self.dirs.discard(path)
        self.deleted_dirs.append(path)


ROOT = "/Volumes/kpdwp/raw_acled/landing"
FILES = {
    f"{ROOT}/events/load_date=2026-10-01/part-0.json": b"a" * 10,
    f"{ROOT}/events/load_date=2026-10-01/sub/part-1.json": b"b" * 5,
    f"{ROOT}/events/load_date=2026-11-20/part-0.json": b"c",
    f"{ROOT}/deletions/load_date=2026-09-15/x.csv": b"d",
    f"{ROOT}/events/load_date=kaputt/x.csv": b"e",
}


def make_client(files=FILES):
    return SimpleNamespace(files=FakeFiles(files))


def test_find_expired_partitions_respects_cutoff():
    client = make_client()
    found = find_expired_partitions(client, ROOT, cutoff=date(2026, 11, 4))
    assert [p.path for p in found] == [
        f"{ROOT}/deletions/load_date=2026-09-15",
        f"{ROOT}/events/load_date=2026-10-01",
    ]
    assert found[1].relative == "kpdwp/raw_acled/landing/events/load_date=2026-10-01"


def test_cutoff_day_itself_is_kept():
    client = make_client()
    found = find_expired_partitions(client, ROOT, cutoff=date(2026, 10, 1))
    assert [p.load_date for p in found] == [date(2026, 9, 15)]


def test_archive_partition_copies_checks_then_deletes(tmp_path):
    client = make_client()
    part = Partition(f"{ROOT}/events/load_date=2026-10-01", date(2026, 10, 1))
    calls, seen_local = [], {}

    def run_cmd(cmd):
        calls.append(cmd[:2])
        if cmd[1] == "copy":
            local = Path(cmd[2])
            seen_local.update({p.relative_to(local).as_posix(): p.read_bytes() for p in local.rglob("*") if p.is_file()})
            assert cmd[3] == "gdrive:kpdw-archive/kpdwp/raw_acled/landing/events/load_date=2026-10-01"

    result = archive_partition(client, part, "gdrive:kpdw-archive/", tmp_path, run_cmd=run_cmd)

    assert calls == [["rclone", "copy"], ["rclone", "check"]]
    assert seen_local == {"part-0.json": b"a" * 10, "sub/part-1.json": b"b" * 5}
    assert (result.files, result.bytes, result.deleted) == (2, 15, True)
    assert not any(f.startswith(part.path) for f in client.files.files)
    assert client.files.deleted_dirs[-1] == part.path
    # andere Partitionen bleiben unberührt
    assert f"{ROOT}/events/load_date=2026-11-20/part-0.json" in client.files.files
    assert not list(tmp_path.rglob("*.json"))  # temporäre Kopie aufgeräumt


def test_failed_check_deletes_nothing(tmp_path):
    client = make_client()
    part = Partition(f"{ROOT}/events/load_date=2026-10-01", date(2026, 10, 1))

    def run_cmd(cmd):
        if cmd[1] == "check":
            raise RuntimeError("Abweichung im Archiv")

    with pytest.raises(RuntimeError):
        archive_partition(client, part, "gdrive:kpdw-archive", tmp_path, run_cmd=run_cmd)
    assert f"{ROOT}/events/load_date=2026-10-01/part-0.json" in client.files.files
    assert client.files.deleted_dirs == []


def test_landing_roots_only_raw_schemas_with_landing_volume():
    client = SimpleNamespace(
        schemas=SimpleNamespace(
            list=lambda catalog_name: [SimpleNamespace(name=n) for n in ["raw_acled", "raw_slf", "staging_acled", "marts"]]
        ),
        volumes=SimpleNamespace(
            list=lambda catalog_name, schema_name: [SimpleNamespace(name="landing")] if schema_name == "raw_acled" else []
        ),
    )
    assert landing_roots(client, "kpdwp") == ["/Volumes/kpdwp/raw_acled/landing"]
