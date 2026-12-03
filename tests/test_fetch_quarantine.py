"""壊れたファイルは消して fetch のたびに取り直し、5 回失敗したら記録して黙る。

実機の事例(2026-12): サーバー上のファイル自体が途中で切れている / 0 バイト。
「ダウンロード済み・未 ingest」のまま残り、手元の同じファイルを毎回読み直していた。
"""

import gzip
import json

import duckdb
import pytest
from click.testing import CliRunner

from make_test_stdf import make_ft_stdf
from stdf_platform import cli
from stdf_platform.config import Config, FTPConfig, StorageConfig
from stdf_platform.ftp_client import FTPClient
from stdf_platform.mounts import setup_views
from stdf_platform.sync_manager import SyncManager

NAME = "LOTQ_1@FT1_1#202601010000.std.gz"
REMOTE = f"/r/{NAME}"


@pytest.fixture
def server(tmp_path, monkeypatch):
    """FTP だけ偽物。ダウンロード・ingest worker・履歴は本物。"""
    config = Config(ftp=FTPConfig(), storage=StorageConfig(
        data_dir=tmp_path / "data", database=tmp_path / "data" / "db.duckdb",
        download_dir=tmp_path / "downloads"))
    config.storage.data_dir.mkdir(parents=True)
    files: dict[str, bytes] = {}
    fetched: list[str] = []

    class FakeFTP:
        def retrbinary(self, cmd, callback):
            remote = cmd.split(" ", 1)[1]
            fetched.append(remote)
            callback(files[remote])

    class FakeClient(FTPClient):
        def connect(self):
            self._ftp = FakeFTP()

        def disconnect(self):
            self._ftp = None

        def list_stdf_files(self, **kwargs):
            return iter([(r, "P", "FT", r.rsplit("/", 1)[1]) for r in files])

    monkeypatch.setattr("stdf_platform.ftp_client.FTPClient", FakeClient)
    monkeypatch.setattr(cli.Config, "load", classmethod(lambda cls, path=None: config))

    class Server:
        pass

    s = Server()
    s.config, s.files, s.fetched, s.tmp = config, files, fetched, tmp_path
    return s


def _stdf(tmp_path) -> bytes:
    path = tmp_path / "src.stdf"
    make_ft_stdf(path, lot_id="LOTQ", parts=2)
    return path.read_bytes()


def _fetch(*args):
    return CliRunner().invoke(cli.main, ["fetch", *args])


def _history(server) -> SyncManager:
    return SyncManager(server.config.storage.data_dir / "sync_history.json")


def _downloads(server) -> list[str]:
    root = server.config.storage.download_dir
    return [p.name for p in root.rglob("*") if p.is_file()]


def _abandoned(server) -> list[dict]:
    return json.loads((server.config.storage.data_dir / "fetch_abandoned.json")
                      .read_text(encoding="utf-8"))["files"]


def test_truncated_file_is_retried_five_times_then_silent(server):
    server.files[REMOTE] = gzip.compress(_stdf(server.tmp)[:-20])

    for attempt in range(1, 6):
        r = _fetch()
        assert r.exit_code == 1, r.output
        assert f"attempt {attempt}/5" in r.output
        assert _history(server).get_pending_ingest() == []      # 手元のコピーは再利用しない
        assert _downloads(server) == []                         # 壊れたファイルは残さない
        assert len(_abandoned(server)) == (1 if attempt == 5 else 0)
    assert len(server.fetched) == 5                             # 毎回サーバーから取り直した
    entry, = _abandoned(server)
    assert entry["remote_path"] == REMOTE and entry["attempts"] == 5
    assert "truncated" in entry["error"]

    r = _fetch()
    assert r.exit_code == 0, r.output
    assert len(server.fetched) == 5
    assert "LOTQ" not in r.output                               # もう表示しない


def test_reexported_file_is_ingested_and_forgotten(server):
    good = _stdf(server.tmp)
    server.files[REMOTE] = gzip.compress(good[:-20])
    assert _fetch().exit_code == 1

    server.files[REMOTE] = gzip.compress(good)
    r = _fetch()
    assert r.exit_code == 0, r.output
    assert not _history(server).is_corrupt(REMOTE)
    assert _history(server).get_pending_ingest() == []
    conn = duckdb.connect()
    setup_views(conn, server.config.storage.data_dir)
    assert conn.execute("SELECT count(*) FROM runs").fetchone()[0] == 1


def test_retry_corrupt_revives_an_abandoned_file(server):
    good = _stdf(server.tmp)
    server.files[REMOTE] = b""
    for _ in range(5):
        _fetch()
    server.files[REMOTE] = gzip.compress(good)
    _fetch()
    assert len(server.fetched) == 5                             # 打ち切り後は取りに行かない

    r = _fetch("--retry-corrupt")
    assert r.exit_code == 0, r.output
    assert len(server.fetched) == 6
    assert not _history(server).is_corrupt(REMOTE)
    assert _abandoned(server) == []


def test_reingest_drops_an_already_downloaded_empty_file(server):
    """修正前に「ダウンロード済み」と記録された 0 バイトのファイル。"""
    local = server.tmp / "E_1@CP1#202601010000.stdf"
    local.write_bytes(b"")
    sync = _history(server)
    sync.mark_downloaded("/r/E.stdf.gz", local, "P", "CP")

    r = _fetch("--reingest")
    assert r.exit_code == 0, r.output
    assert _history(server).get_pending_ingest() == []
    assert _history(server).is_corrupt("/r/E.stdf.gz")
    assert not local.exists() and _downloads(server) == []


def test_retries_do_not_use_up_the_limit_before_new_files(server):
    server.files["/r/A_bad.std.gz"] = b""
    _fetch("--no-ingest")
    server.files["/r/B_new.std.gz"] = gzip.compress(_stdf(server.tmp))
    server.fetched.clear()
    _fetch("--no-ingest", "--limit", "1")
    assert server.fetched == ["/r/B_new.std.gz"]


def test_record_written_before_attempts_existed_counts_as_one(tmp_path):
    path = tmp_path / "sync_history.json"
    path.write_text(json.dumps({"files": {}, "corrupt": {"/r/x": {
        "product": "P", "test_type": "FT", "error": "e", "quarantine_path": "d/_corrupt/x.gz",
        "detected_at": "2026-08-07T00:00:00"}}}), encoding="utf-8")
    sync = SyncManager(path)
    sync.mark_corrupt("/r/x", "P", "FT", "e2")
    entry, = sync.get_corrupt()
    assert entry["attempts"] == 2
    assert entry["first_detected_at"] == "2026-08-07T00:00:00"
