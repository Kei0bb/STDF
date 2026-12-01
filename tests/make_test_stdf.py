"""Generate a minimal but realistic STDF V4 test file."""

import struct
import random
from pathlib import Path

from stdf_platform.chipid import CHIPID_KEY  # canonical digit-zero key


def cn(s: str) -> bytes:
    """Encode STDF Cn string (1-byte length prefix + ASCII)."""
    b = s.encode("ascii")
    return struct.pack("B", len(b)) + b


def record(rec_typ: int, rec_sub: int, data: bytes) -> bytes:
    """Wrap data in a STDF record header (little endian)."""
    return struct.pack("<HBB", len(data), rec_typ, rec_sub) + data


def sdr(
    head_num: int = 1,
    site_grp: int = 0,
    site_nums: tuple[int, ...] = (1,),
    hand_typ: str = "HND-MODEL",
    hand_id: str = "HND-01",
    card_typ: str = "CARD-MODEL",
    card_id: str = "CARD-01",
    load_typ: str = "LB-MODEL",
    load_id: str = "LB-01",
    cont_typ: str = "SKT-MODEL",
    cont_id: str = "SKT-01",
    truncate_after_hand_id: bool = False,
) -> bytes:
    """Build a Site Description Record (1/80) — equipment identity.

    Field order per STDF V4: HEAD_NUM, SITE_GRP, SITE_CNT, SITE_NUM[SITE_CNT],
    HAND_TYP, HAND_ID, CARD_TYP, CARD_ID, LOAD_TYP, LOAD_ID, DIB_TYP, DIB_ID,
    CABL_TYP, CABL_ID, CONT_TYP, CONT_ID, LASR_TYP, LASR_ID, EXTR_TYP, EXTR_ID.

    `truncate_after_hand_id` ends the record early, the way real testers stop
    writing partway through the optional tail.
    """
    body = struct.pack("BBB", head_num, site_grp, len(site_nums))
    body += bytes(site_nums)
    body += cn(hand_typ) + cn(hand_id)
    if truncate_after_hand_id:
        return record(1, 80, body)
    body += cn(card_typ) + cn(card_id)
    body += cn(load_typ) + cn(load_id)
    body += cn("DIB-MODEL") + cn("DIB-01")     # DIB_TYP / DIB_ID (skipped)
    body += cn("CABL-MODEL") + cn("CABL-01")   # CABL_TYP / CABL_ID (skipped)
    body += cn(cont_typ) + cn(cont_id)
    body += cn("LASR-MODEL") + cn("LASR-01")   # LASR_TYP / LASR_ID (skipped)
    body += cn("EXTR-MODEL") + cn("EXTR-01")   # EXTR_TYP / EXTR_ID (skipped)
    return record(1, 80, body)


# Share the SAME (offset) tables as the decoder so encode/decode round-trips.
from stdf_platform.chipid import LOTNO_CHAR1, LOTNO_CHAR2


def encode_chipid(fab_code: int, lot6: str, wafer: int, x: int, y: int) -> str:
    """Encode an EN-SO-CHIPID_R value string (inverse of chipid.decode_chipid)."""
    assert len(lot6) == 6
    bits = (
        f"{fab_code:04b}"
        + f"{y:09b}"
        + f"{x:09b}"
        + f"{wafer + 3:05b}"
        + f"{LOTNO_CHAR1.index(lot6[0]):05b}"
        + "".join(f"{LOTNO_CHAR2.index(c):06b}" for c in lot6[1:])
        + "00"  # reserved
    )
    assert len(bits) == 64, len(bits)
    return "0b" + bits


SUITE_TAIL = ":IP_FN_0_OTP_CID_NR_FRC_FT_12_05::"


def gdr_chipid(efuse: str, key: str = CHIPID_KEY, site: int = 1, pad: bool = True) -> bytes:
    """Build a CHIP ID GDR: [pad], I4 site, Cn key, Cn eFuse value.

    Defaults to the canonical digit-zero key ("EN-S0-CHIPID_R") that real STDF
    files use. The site is the last integer field before the first Cn.
    """
    body = struct.pack("<H", 4 if pad else 3)    # FLD_CNT
    if pad:
        body += bytes([0])                       # B*0 pad field
    body += bytes([6]) + struct.pack("<i", site)  # I*4 site
    body += bytes([10]) + cn(key)                # C*n key
    body += bytes([10]) + cn(efuse)              # C*n value
    return record(50, 10, body)


def gdr_suite(die: str, site: int = 1, text: str | None = None) -> bytes:
    """Test-time GDR naming the die suite: I4 site, "EN-ZZ-TESTTIME", suite name."""
    text = text if text is not None else f"CHIPID_NRD0_{die}{SUITE_TAIL}"
    body = struct.pack("<H", 3) + bytes([6]) + struct.pack("<i", site)
    body += bytes([10]) + cn("EN-ZZ-TESTTIME") + bytes([10]) + cn(text)
    return record(50, 10, body)


def package_efuses(pkg: int) -> tuple[str, str]:
    """Deterministic C0/C1 eFuse values of package `pkg` (same in every retest file)."""
    return (
        encode_chipid(1, "HKPFJK", wafer=11, x=10 + pkg, y=20 + pkg),   # TSMC1
        encode_chipid(6, "ABCDEF", wafer=7, x=100 + pkg, y=200 + pkg),  # TSMC2
    )


def ft_mir(lot_id: str, start_t: int = 1700000000) -> bytes:
    """MIR of the FT generator (TEST_COD FT1 -> sub_process FT1)."""
    return record(1, 10, (
        struct.pack("<IIB", start_t, start_t, 1)
        + struct.pack("<BBBHB", ord(" "), ord(" "), ord(" "), 0, ord(" "))
        + cn(lot_id) + cn("CHIPLET2D") + cn("TESTER01") + cn("J750")
        + cn("FT_TEST") + cn("Rev01") + cn("") + cn("OPE01") + cn("") + cn("")
        + cn("FT1")
    ))


def make_ft_stdf(path: Path, lot_id: str, parts: int = 8, fail_part_ids=None,
                 pkgs=None, with_chipid: bool = True, no_efuse=None,
                 with_barcode: bool = True):
    """Generate an FT (Final Test) STDF with 2-die chiplet CHIP ID GDRs.

    No WIR (FT has no wafer). Each package gets a PIR, one PTR, per die a
    CHIP ID GDR followed by a test-time suite GDR (C0, then C1), and a PRR with
    a PART_TXT barcode. Package `n` always carries the same eFuses, so a retest
    file overlays the first run by chip_key whatever its position is. `pkgs`
    picks/reorders the packages (default range(parts)); `fail_part_ids` are
    package numbers; `with_chipid=False` omits the GDRs, `no_efuse` omits them
    for those package numbers only (failed before the eFuse read);
    `with_barcode=False` leaves PART_TXT empty. PART_ID is `UNIT<position>`, a
    per-file counter (not an identity). Returns the expected
    CHIP ID dicts so tests can assert against the parsed/stored output.
    """
    fail_part_ids = set(fail_part_ids or [])
    pkgs = list(range(parts)) if pkgs is None else list(pkgs)
    buf = bytearray()
    start_t = 1700000000

    buf += record(0, 10, struct.pack("BB", 2, 4))  # FAR

    buf += ft_mir(lot_id, start_t)

    # Two site groups sharing one handler/loadboard but wired to different
    # sockets — exercises the multi-SDR collapse (see parser.SDR_FIELDS).
    buf += sdr(site_grp=0, site_nums=(1, 2), hand_typ="HND-FT-MODEL",
               hand_id="HND-FT-01", card_typ="", card_id="",
               load_typ="LB-FT-MODEL", load_id="LB-FT-01",
               cont_typ="SKT-FT-MODEL", cont_id="SKT-B")
    buf += sdr(site_grp=1, site_nums=(3, 4), hand_typ="HND-FT-MODEL",
               hand_id="HND-FT-01", card_typ="", card_id="",
               load_typ="LB-FT-MODEL", load_id="LB-FT-01",
               cont_typ="SKT-FT-MODEL", cont_id="SKT-A")

    expected = []
    for pos, i in enumerate(pkgs):
        buf += record(5, 10, struct.pack("BB", 1, 1))  # PIR

        # One PTR so test_data is populated for the package
        passed = i not in fail_part_ids
        test_flg = 0x00 if passed else 0x80
        ptr = (
            struct.pack("<IBBBB", 5001, 1, 1, test_flg, 0x00)
            + struct.pack("<f", 1.0)
            + cn("FT_FUNC") + cn("") + struct.pack("B", 0x00)
            + struct.pack("<bbb", 0, 0, 0)
            + struct.pack("<f", 0.0) + struct.pack("<f", 2.0) + cn("V")
        )
        buf += record(15, 10, ptr)

        barcode = f"2D-{lot_id}-{i:04d}" if with_barcode else ""
        if with_chipid and i not in set(no_efuse or ()):
            for occ, (die, efuse) in enumerate(zip(("C0", "C1"), package_efuses(i))):
                buf += gdr_chipid(efuse)
                buf += gdr_suite(die)
                expected.append({"part_txt": barcode, "occ": occ, "die": die, "efuse": efuse})

        # PRR with PART_ID + PART_TXT (2D barcode), no wafer coords
        part_flg = 0x00 if passed else 0x08
        hard_bin = 1 if passed else 2
        soft_bin = 1 if passed else 3
        prr = struct.pack("<BBBHHHhhI", 1, 1, part_flg, 1, hard_bin, soft_bin, -32768, -32768, 0)
        prr += cn(f"UNIT{pos:04d}") + cn(barcode)
        buf += record(5, 20, prr)

    buf += record(1, 20, struct.pack("<I", start_t + 3600))  # MRR

    path.write_bytes(bytes(buf))
    print(f"Created {path} ({len(buf):,} bytes, FT {len(pkgs)} packages × 2 dies)")
    return expected


def make_stdf(path: Path, lot_id: str, num_wafers: int = 3, parts_per_wafer: int = 50):
    buf = bytearray()

    # FAR - File Attributes Record (cpu_type=2 = little endian, stdf_ver=4)
    buf += record(0, 10, struct.pack("BB", 2, 4))

    # MIR - Master Information Record
    start_t = 1700000000
    mir_data = (
        struct.pack("<IIB", start_t, start_t, 1)  # setup_t, start_t, stat_num
        + struct.pack("<BBBHB", ord(" "), ord(" "), ord(" "), 0, ord(" "))  # mode_cod, rtst_cod, prot_cod, burn_tim, cmod_cod
        + cn(lot_id)          # LOT_ID
        + cn("SCT101A")       # PART_TYP
        + cn("TESTER01")      # NODE_NAM
        + cn("J750")          # TSTR_TYP
        + cn("CP_TEST")       # JOB_NAM
        + cn("Rev01")         # JOB_REV
        + cn("")              # SBLOT_ID
        + cn("OPE01")         # OPER_NAM
        + cn("")              # EXEC_TYP
        + cn("")              # EXEC_VER
        + cn("CP11")          # TEST_COD  ← sub_process
    )
    buf += record(1, 10, mir_data)

    # CP: the "handler" is the prober and the card is the probe card; there is
    # no loadboard/socket, so those Cn fields are written empty.
    buf += sdr(site_grp=0, site_nums=(1,), hand_typ="PROBER-MODEL",
               hand_id="PRB-01", card_typ="PC-MODEL", card_id="PC-01",
               load_typ="", load_id="", cont_typ="", cont_id="")

    test_defs = [
        (1001, "Vth_N",  0.3,  0.8,  "V"),
        (1002, "Idsat_N", 200.0, 400.0, "uA"),
        (1003, "Vth_P",  -0.8, -0.3,  "V"),
        (1004, "Leakage", 0.0,  10.0,  "nA"),
        (1005, "Res",     90.0, 110.0, "Ohm"),
    ]

    for wafer_idx in range(num_wafers):
        wafer_id = f"W{wafer_idx + 1:02d}"

        # WIR — HEAD_NUM U1, SITE_GRP U1, START_T U4, WAFER_ID Cn (no pad)
        wir_data = struct.pack("<BBI", 1, 0, start_t + wafer_idx * 3600) + cn(wafer_id)
        buf += record(2, 10, wir_data)

        good = 0
        for part_idx in range(parts_per_wafer):
            x = (part_idx % 10) - 5
            y = (part_idx // 10) - 2

            # PIR
            buf += record(5, 10, struct.pack("BB", 1, 1))

            # PTR records
            all_pass = True
            for test_num, test_name, lo, hi, units in test_defs:
                val = random.uniform(lo * 0.95, hi * 1.05)
                passed = lo <= val <= hi
                if not passed:
                    all_pass = False

                test_flg = 0x00 if passed else 0x80
                ptr_data = (
                    struct.pack("<IBBBB", test_num, 1, 1, test_flg, 0x00)
                    + struct.pack("<f", val)
                    + cn(test_name)
                    + cn("")               # alarm_id
                    + struct.pack("B", 0x00)  # opt_flag
                    + struct.pack("<b", 0)    # res_scal
                    + struct.pack("<b", 0)    # llm_scal
                    + struct.pack("<b", 0)    # hlm_scal
                    + struct.pack("<f", lo)
                    + struct.pack("<f", hi)
                    + cn(units)
                )
                buf += record(15, 10, ptr_data)

            hard_bin = 1 if all_pass else 2
            soft_bin = 1 if all_pass else (2 if random.random() > 0.5 else 3)
            if all_pass:
                good += 1

            # PRR
            part_flg = 0x00 if all_pass else 0x08
            prr_data = struct.pack(
                "<BBBHHHhh",
                1, 1, part_flg, len(test_defs), hard_bin, soft_bin, x, y,
            )
            buf += record(5, 20, prr_data)

        # HBR
        for bin_num, name, pf, cnt in [(1, "PASS", "P", good), (2, "FAIL", "F", parts_per_wafer - good)]:
            hbr = struct.pack("<BBHIBx", 1, 0, bin_num, cnt, ord(pf)) + cn(name)
            buf += record(1, 40, hbr)

        # SBR
        for bin_num, name, pf in [(1, "BIN1_PASS", "P"), (2, "BIN2_FAIL_A", "F"), (3, "BIN3_FAIL_B", "F")]:
            cnt = good if bin_num == 1 else (parts_per_wafer - good) // 2
            sbr = struct.pack("<BBHIBx", 1, 0, bin_num, cnt, ord(pf)) + cn(name)
            buf += record(1, 50, sbr)

        # WRR
        wrr_data = struct.pack(
            "<BBIIIII",
            1, 0,
            start_t + wafer_idx * 3600 + 1800,
            parts_per_wafer, 0, 0, good,
        )
        buf += record(2, 20, wrr_data)

    # MRR
    buf += record(1, 20, struct.pack("<I", start_t + num_wafers * 3600))

    path.write_bytes(bytes(buf))
    print(f"Created {path} ({len(buf):,} bytes, {num_wafers} wafers × {parts_per_wafer} parts)")


if __name__ == "__main__":
    out = Path("var/test_data")
    out.mkdir(parents=True, exist_ok=True)

    # Small file
    make_stdf(out / "LOT001.stdf", "LOT001", num_wafers=3, parts_per_wafer=50)

    # Larger file
    make_stdf(out / "LOT002.stdf", "LOT002", num_wafers=5, parts_per_wafer=200)
    make_stdf(out / "LOT003.stdf", "LOT003", num_wafers=5, parts_per_wafer=200)
    make_stdf(out / "LOT004.stdf", "LOT004", num_wafers=5, parts_per_wafer=200)
    make_stdf(out / "LOT005.stdf", "LOT005", num_wafers=5, parts_per_wafer=200)

    # FT chiplet file with EN-S0-CHIPID_R GDRs + C0/C1 suite GDRs
    make_ft_stdf(out / "FTLOT01.stdf", "FTLOT01", parts=8)
