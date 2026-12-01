"""`stdf fetch` runs download -> ingest -> cleanup in batches, so the
decompressed .stdf files of a large fetch are never all on disk at once."""

import json
from pathlib import Path

import pytest
from click.testing import CliRunner

from stdf_platform import cli, worker
from stdf_platform.cli import _plan_fetch_batches
from stdf_platform.config import Config, FTPConfig, StorageConfig
from stdf_platform.ftp_client import FTPClient
from stdf_platform.storage import LockBusyError, ParquetStorage
from stdf_platform.sync_manager import SyncManager


def _new(name, product="P"):
    return (f"/r/{product}/{name}", product, "CP1", name)


def _pend(tmp_path, name, product="P"):
    local = tmp_path / name
    local.write_bytes(b"x")
    return (f"/r/{product}/{name}", local, product, "CP1")


def _names(batches):
    return [([n[3] for n in new], [p[1].name for p in pend]) for new, pend in batches]


def test_lot_is_never_split_and_oversized_lot_is_alone():
    new = [_new("A_1.std"), _new("B_1.std"), _new("C_1.std"), _new("A_2.std"),
           _new("B_2.std"), _new("B_3.std"), _new("B_4.std")]
    assert _names(_plan_fetch_batches(new, [], 3)) == [
        (["A_1.std", "A_2.std"], []),
        (["B_1.std", "B_2.std", "B_3.std", "B_4.std"], []),
        (["C_1.std"], []),
    ]


def test_same_lot_name_in_two_products_is_two_groups():
    new = [_new("A_1.std", "P1"), _new("A_2.std", "P2")]
    assert len(_plan_fetch_batches(new, [], 1)) == 2


def test_groups_with_pending_go_first_and_count_toward_size(tmp_path):
    new = [_new("A_1.std"), _new("Z_2.std")]
    pend = [_pend(tmp_path, "Z_1.std")]
    assert _names(_plan_fetch_batches(new, pend, 2)) == [
        (["Z_2.std"], ["Z_1.std"]),
        (["A_1.std"], []),
    ]


def test_missing_pending_file_is_ignored(tmp_path):
    gone = ("/r/P/G_1.std", tmp_path / "G_1.std", "P", "CP1")
    assert _names(_plan_fetch_batches([_new("A_1.std")], [gone], 1)) == [(["A_1.std"], [])]


def test_redownloaded_pending_file_counts_once(tmp_path):
    pend = [_pend(tmp_path, "A_1.std")]
    new = [_new("A_1.std"), _new("B_1.std")]
    assert _names(_plan_fetch_batches(new, pend, 2)) == [
        (["A_1.std", "B_1.std"], ["A_1.std"]),
    ]


@pytest.fixture
def rig(tmp_path, monkeypatch):
    config = Config(ftp=FTPConfig(), storage=StorageConfig(
        data_dir=tmp_path / "data", database=tmp_path / "data" / "db.duckdb",
        download_dir=tmp_path / "downloads"))
    config.storage.data_dir.mkdir(parents=True)
    state = {"config": config, "listing": [], "connects": 0, "fail_connect": set(), "sleeps": [],
             "on_disk": [], "pools": []}

    class FakeFTP:
        def retrbinary(self, cmd, callback):
            # 今ある .std の数(ダウンロード中の1件を含む)
            state["on_disk"].append(len(list(config.storage.download_dir.rglob("*.std"))))
            callback(b"x")

    class FakeClient(FTPClient):
        def connect(self):
            state["connects"] += 1
            if state["connects"] in state["fail_connect"]:
                raise ConnectionRefusedError("refused")
            self._ftp = FakeFTP()

        def disconnect(self):
            self._ftp = None

        def list_stdf_files(self, **kwargs):
            return iter(state["listing"])

    def fake_pool(files, on_success=None, **kwargs):
        state["pools"].append([f[1].name for f in files])
        ok, ng = [], []
        for remote, local, _product, _ttype in files:
            good = not local.name.startswith("BAD")
            r = worker.IngestResult(local_path=local, remote_path=remote, success=good,
                                    error="" if good else "boom")
            (ok if good else ng).append(r)
            if good:
                on_success(r)
        return ok, ng

    monkeypatch.setattr("time.sleep", state["sleeps"].append)
    monkeypatch.setattr("stdf_platform.ftp_client.FTPClient", FakeClient)
    monkeypatch.setattr(worker, "run_ingest_pool", fake_pool)
    monkeypatch.setattr(cli.Config, "load", classmethod(lambda cls, path=None: config))
    return state


def _fetch(*args):
    return CliRunner().invoke(cli.main, ["fetch", *args])


def test_each_batch_is_cleaned_before_next_download(rig):
    rig["listing"] = [_new(f"{lot}_1.std") for lot in "ABCDE"]
    r = _fetch("--batch-size", "2")
    assert r.exit_code == 0, r.output
    assert rig["pools"] == [["A_1.std", "B_1.std"], ["C_1.std", "D_1.std"], ["E_1.std"]]
    assert rig["on_disk"] == [1, 2, 1, 2, 1]
    assert rig["connects"] == 4                 # 一覧 1 回 + 区切りごと 3 回
    assert "[3/3]" in r.output


def test_failures_accumulate_and_are_not_retried_in_same_run(rig):
    rig["listing"] = [_new("BAD1_1.std"), _new("BAD2_1.std"), _new("C_1.std")]
    r = _fetch("--batch-size", "1")
    assert rig["pools"] == [["BAD1_1.std"], ["BAD2_1.std"], ["C_1.std"]]
    f = rig["config"].storage.data_dir / "ingest_failures.json"
    assert [Path(x["path"]).name for x in json.loads(f.read_text())["failures"]] == [
        "BAD1_1.std", "BAD2_1.std"]
    assert r.exit_code == 0, r.output           # 取り込み失敗の終了コードは今のまま


def test_reconnect_failure_keeps_finished_batches(rig):
    rig["listing"] = [_new("A_1.std"), _new("B_1.std")]
    rig["fail_connect"] = set(range(3, 99))     # 一覧, 区切り1, 区切り2 以降は失敗
    r = _fetch("--batch-size", "1")
    assert r.exit_code == 1, r.output
    sync = SyncManager(rig["config"].storage.data_dir / "sync_history.json")
    assert sync.is_downloaded("/r/P/A_1.std") and not sync.is_downloaded("/r/P/B_1.std")
    assert sync.get_pending_ingest() == []
    assert not list(rig["config"].storage.download_dir.rglob("*.std"))


def test_download_failure_is_reported_at_end_and_exits_1(rig, monkeypatch):
    real = FTPClient.download_file

    def flaky(self, remote, local_dir, decompress=True):
        if "A_1" in remote:
            raise OSError("dropped")
        return real(self, remote, local_dir, decompress)

    monkeypatch.setattr(FTPClient, "download_file", flaky)
    rig["listing"] = [_new("A_1.std"), _new("B_1.std")]
    r = _fetch("--batch-size", "1")
    assert r.exit_code == 1, r.output
    assert rig["pools"] == [["B_1.std"]]
    assert r.output.index("failed to download") > r.output.index("[2/2]")


def test_summary_survives_a_later_reconnect_failure(rig, monkeypatch):
    """夜間ログに、止まる前の区切りの結果が残ること。"""
    real = FTPClient.download_file

    def flaky(self, remote, local_dir, decompress=True):
        if "A_1" in remote:
            raise OSError("dropped")
        return real(self, remote, local_dir, decompress)

    monkeypatch.setattr(FTPClient, "download_file", flaky)
    rig["listing"] = [_new("A_1.std"), _new("B_1.std")]
    rig["fail_connect"] = set(range(3, 99))
    r = _fetch("--batch-size", "1")
    assert r.exit_code == 1, r.output
    assert "Downloaded 0 files" in r.output
    assert "1 file(s) failed to download" in r.output
    assert "refused" in r.output


def test_batch_size_zero_is_rejected(rig):
    r = _fetch("--batch-size", "0")
    assert r.exit_code == 2
    assert "not in the range" in r.output
    assert rig["connects"] == 0


def test_transient_reconnect_failure_is_retried(rig):
    rig["listing"] = [_new("A_1.std"), _new("B_1.std")]
    rig["fail_connect"] = {3}
    r = _fetch("--batch-size", "1")
    assert r.exit_code == 0, r.output
    assert rig["pools"] == [["A_1.std"], ["B_1.std"]]
    assert rig["sleeps"] == [5]


def test_reconnect_gives_up_after_three_retries(rig):
    rig["listing"] = [_new("A_1.std"), _new("B_1.std")]
    rig["fail_connect"] = set(range(3, 99))
    r = _fetch("--batch-size", "1")
    assert r.exit_code == 1, r.output
    assert rig["sleeps"] == [5, 15, 30]
    assert rig["connects"] == 6                 # 一覧, 区切り1, 区切り2 の 1 回 + 再試行 3 回


@pytest.mark.parametrize("args", [(), ("--reingest",), ("--no-ingest",)])
def test_second_fetch_on_same_data_dir_is_refused(rig, args):
    rig["listing"] = [_new("A_1.std")]
    with ParquetStorage(rig["config"].storage).fetch_lock():
        r = _fetch(*args)
    assert r.exit_code == 1, r.output
    assert "Another `stdf fetch` is running" in r.output
    assert rig["connects"] == 0 and rig["pools"] == []
    assert not (rig["config"].storage.data_dir / "sync_history.json").exists()


@pytest.mark.parametrize("fail", [set(), set(range(1, 99))], ids=["success", "error"])
def test_fetch_releases_its_lock(rig, fail):
    rig["listing"] = [_new("A_1.std")]
    rig["fail_connect"] = fail
    _fetch()
    with ParquetStorage(rig["config"].storage).fetch_lock():
        pass


def test_history_is_read_only_after_the_lock_is_held(rig, monkeypatch):
    """ロック前に読むと、直前の fetch の記録を知らないまま上書きしうる。"""
    real = SyncManager.__init__

    def spy(self, path):
        with pytest.raises(LockBusyError):
            with ParquetStorage(rig["config"].storage).fetch_lock():
                pass
        real(self, path)

    monkeypatch.setattr(cli.SyncManager, "__init__", spy)
    r = _fetch()
    assert r.exit_code == 0, r.output
