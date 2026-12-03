"""EN-S0-CHIPID_R parsing of whole generated FT files (the CHIP ID columns of
parts are covered in test_chipid_assoc.py)."""

import sys
from pathlib import Path

import pytest

# make_ft_stdf lives alongside this test in tests/
sys.path.insert(0, str(Path(__file__).resolve().parent))
import make_test_stdf as gen  # noqa: E402
from make_test_stdf import make_ft_stdf  # noqa: E402

from stdf_platform.parser import parse_stdf  # noqa: E402
from stdf_platform.chipid import decode_chipid  # noqa: E402


# ── parser ────────────────────────────────────────────────────────────────────

def test_parser_emits_two_chipids_per_part(tmp_path):
    ft_file = tmp_path / "FT.stdf"
    expected = make_ft_stdf(ft_file, "FTLOT01", parts=8)
    data = parse_stdf(ft_file)

    assert len(data.chip_ids) == len(expected) == 16
    # occurrence indices alternate 0,1 per package; die comes from the suite GDR
    occ = [c["chip_occurrence_index"] for c in data.chip_ids]
    assert occ == [0, 1] * 8
    assert [c["die_id"] for c in data.chip_ids] == ["C0", "C1"] * 8
    assert all(c["association"] == "following suite exact" for c in data.chip_ids)
    # part_txt (barcode) bound from PRR, on both chip_ids and parts
    assert data.chip_ids[0]["part_txt"] == "2D-FTLOT01-0000"
    assert data.chip_ids[1]["part_txt"] == "2D-FTLOT01-0000"
    assert [p["part_txt"] for p in data.parts][:3] == [
        "2D-FTLOT01-0000", "2D-FTLOT01-0001", "2D-FTLOT01-0002"
    ]
    # the two dies of one package decode to different fabs
    assert decode_chipid(data.chip_ids[0]["efuse_raw"])["origin_fab"] == "TSMC1"
    assert decode_chipid(data.chip_ids[1]["efuse_raw"])["origin_fab"] == "TSMC2"


@pytest.mark.parametrize("key", ["EN-S0-CHIPID_R", "EN-SO-CHIPID_R"],
                         ids=["digit_zero_real", "letter_o_spec"])
def test_both_key_spellings_are_parsed(tmp_path, monkeypatch, key):
    """Regression for the O-vs-0 bug: real files use 'EN-S0-CHIPID_R' (digit
    zero); the letter-O spelling from the spec must still parse."""
    orig = gen.gdr_chipid
    monkeypatch.setattr(gen, "gdr_chipid", lambda efuse, **kw: orig(efuse, key, **kw))
    ft_file = tmp_path / "FT.stdf"
    make_ft_stdf(ft_file, "FTKEY", parts=3)
    assert key.encode() in ft_file.read_bytes()
    data = parse_stdf(ft_file)
    assert len(data.chip_ids) == 6  # 3 packages x 2 dies, key matched
