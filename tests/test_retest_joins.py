import pytest

from stdf_platform.analysis import AnalysisSession
from stdf_platform.config import StorageConfig
from stdf_platform.parser import STDFData
from stdf_platform.storage import ParquetStorage


def _cp_data(lot="LOT", wafer="W1", parts=None, results=None) -> STDFData:
    data = STDFData()
    data.lot_id = lot
    data.part_type = "T"
    data.job_name = "JOB"
    data.job_rev = "A"
    data.tester_type = "T"
    data.operator = "OP"
    data.wafers = [{"wafer_id": wafer, "head_num": 1, "start_time": 0,
                    "finish_time": 0, "part_count": len(parts or []),
                    "good_count": 0, "rtst_count": 0, "abrt_count": 0}]
    data.parts = parts or []
    data.tests = {100: {"test_name": "T100", "rec_type": "PTR",
                        "lo_limit": 0.0, "hi_limit": 1.0, "units": "V"}}
    data.test_results = results or []
    return data


def _part(pid, x, y, passed, bin_):
    return {"part_id": pid, "part_txt": "", "part_serial": "",
            "lot_id": "LOT", "wafer_id": "W1", "head_num": 1, "site_num": 1,
            "x_coord": x, "y_coord": y, "hard_bin": bin_, "soft_bin": bin_,
            "passed": passed, "test_count": 1, "test_time": 0}


def _result(pid, x, y, passed):
    return {"lot_id": "LOT", "wafer_id": "W1", "part_id": pid, "test_num": 100,
            "head_num": 1, "site_num": 1, "result": 0.5,
            "passed": passed, "alarm_id": ""}


@pytest.fixture()
def partial_retest_store(tmp_path):
    storage = ParquetStorage(StorageConfig(data_dir=tmp_path))
    # retest=0: (0,0) fail / (1,0) pass。part_id はファイル内連番
    storage.save_stdf_data(
        _cp_data(parts=[_part("LOT_W1_0", 0, 0, False, 3),
                        _part("LOT_W1_1", 1, 0, True, 1)],
                 results=[_result("LOT_W1_0", 0, 0, False),
                          _result("LOT_W1_1", 1, 0, True)]),
        product="PROD", test_category="CP", sub_process="CP1",
        source_file="r0.stdf")
    # retest=1: (1,0) のみ再測定 → 連番が 0 に戻り part_id が衝突
    storage.save_stdf_data(
        _cp_data(parts=[_part("LOT_W1_0", 1, 0, True, 1)],
                 results=[_result("LOT_W1_0", 1, 0, True)]),
        product="PROD", test_category="CP", sub_process="CP1",
        source_file="r1.stdf")
    return tmp_path


def test_die_test_export_not_duplicated_by_partial_retest(partial_retest_store):
    s = AnalysisSession(partial_retest_store)
    df = s.q(
        """
        SELECT p.x_coord, p.y_coord, p.soft_bin, td.test_num, td.result
        FROM parts_final p
        JOIN test_data_final td
          ON  p.product = td.product
          AND p.test_category = td.test_category
          AND p.sub_process IS NOT DISTINCT FROM td.sub_process
          AND p.lot_id = td.lot_id
          AND p.wafer_id = td.wafer_id
          AND p.die_key = td.die_key
        WHERE p.lot_id = ?
        """,
        ["LOT"],
    )
    assert len(df) == 2
    assert set(zip(df.x_coord, df.y_coord)) == {(0, 0), (1, 0)}
    assert df.loc[df.x_coord == 0, "soft_bin"].tolist() == [3]


def test_bin_fail_tests_maps_fail_to_correct_die(partial_retest_store):
    s = AnalysisSession(partial_retest_store)
    df = s.q(
        """
        SELECT p.hard_bin, p.soft_bin, td.test_num, COUNT(*) AS fail_count
        FROM parts_final p
        JOIN test_data_final td
          ON  p.product = td.product
          AND p.test_category = td.test_category
          AND p.sub_process IS NOT DISTINCT FROM td.sub_process
          AND p.lot_id = td.lot_id
          AND p.wafer_id = td.wafer_id
          AND p.die_key = td.die_key
        WHERE p.lot_id = ? AND p.passed = FALSE AND td.passed = 'F'
        GROUP BY p.hard_bin, p.soft_bin, td.test_num
        """,
        ["LOT"],
    )
    assert len(df) == 1
    assert (df.iloc[0]["hard_bin"], df.iloc[0]["soft_bin"]) == (3, 3)
    assert df.iloc[0]["fail_count"] == 1


@pytest.fixture()
def partial_retest_subset_store(tmp_path):
    """部分リテストで「一部のテストだけ」再測定したストア。

    再測定されなかったテストの行は古い run に残る（retest_flag=0 のまま）ので、
    1ダイの行が run をまたいで別々の part_id を持つ。
    """
    storage = ParquetStorage(StorageConfig(data_dir=tmp_path))

    def data(parts, results):
        d = _cp_data(parts=parts, results=results)
        d.tests[101] = {"test_name": "T101", "rec_type": "PTR",
                        "lo_limit": 0.0, "hi_limit": 1.0, "units": "V"}
        return d

    def res(pid, t, v):
        return {"lot_id": "LOT", "wafer_id": "W1", "part_id": pid, "test_num": t,
                "head_num": 1, "site_num": 1, "result": v,
                "passed": True, "alarm_id": ""}

    storage.save_stdf_data(
        data([_part("LOT_W1_0", 0, 0, True, 1), _part("LOT_W1_1", 1, 0, True, 1)],
             [res("LOT_W1_0", 100, 0.1), res("LOT_W1_0", 101, 0.2),
              res("LOT_W1_1", 100, 0.9), res("LOT_W1_1", 101, 0.8)]),
        product="PROD", test_category="CP", sub_process="CP1", source_file="r0.stdf")
    # (1,0) の T100 のみ再測定。最終は新しい run の行だけ（T101 は古い run から補わない）
    storage.save_stdf_data(
        data([_part("LOT_W1_0", 1, 0, True, 1)], [res("LOT_W1_0", 100, 0.95)]),
        product="PROD", test_category="CP", sub_process="CP1", source_file="r1.stdf")
    return tmp_path


@pytest.mark.parametrize("pivot", [True, False], ids=["pivot", "no_pivot"])
def test_export_lot_keeps_one_row_per_die(partial_retest_subset_store, pivot):
    """`stdf export lot` reads the final views keyed by die_key.

    pivot: die_key で結合しても part_id を pivot index に残すとダイが2行に割れる。
    no-pivot: long format, one row per (die, test) of the latest measurement.
    """
    from click.testing import CliRunner

    from stdf_platform.cli import main

    store = partial_retest_subset_store
    cfg = store / "config.yaml"
    cfg.write_text(f"storage:\n  data_dir: {store.as_posix()}\n")
    out = store / "export.csv"
    result = CliRunner().invoke(
        main, ["export", "lot", "LOT", str(out), "--pivot" if pivot else "--no-pivot"],
        env={"STDF_CONFIG": str(cfg)})
    assert result.exit_code == 0, result.output

    import pandas as pd
    df = pd.read_csv(out)

    if pivot:
        assert len(df) == 2, df           # ダイは2つ。3行なら part_id で割れている
        assert "part_id" not in df.columns
        row = df[(df.x_coord == 1) & (df.y_coord == 0)].iloc[0]
        assert row["T100"] == pytest.approx(0.95)   # 再測定された値
        assert pd.isna(row["T101"])                 # 新しい run で測っていない → 空
    else:
        assert len(df) == 3, df           # die (0,0): 2 tests, die (1,0): only the new T100
        die = df[(df.x_coord == 1) & (df.y_coord == 0)].set_index("test_name")
        assert list(die.index) == ["T100"]
        assert die.loc["T100", "result"] == pytest.approx(0.95)
