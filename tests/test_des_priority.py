import pandas as pd
import pytest

from dms_datastore import des_priority as dp
from dms_datastore.des_priority import Instrument

T = pd.Timestamp


def inst(rid, first, last, equipment=None, freq="15min", program_id=100, rank="Main"):
    return Instrument(program_id, equipment or f"eq{rid}", rid, freq, T(first), T(last), rank)


def windows(segments):
    """(result_id, start, effective end) per segment."""
    return [
        (s.instrument.result_id, s.start, s.end if s.stop is None else s.stop) for s in segments
    ]


def clipped(full, start, end):
    """Full-plan windows intersected with [start, end]."""
    out = []
    for rid, a, b in full:
        lo, hi = max(a, T(start)), min(b, T(end))
        if lo <= hi:
            out.append((rid, lo, hi))
    return out


# Instruments of the issue example: A subsumes B; C outlasts A.
A = inst(1, "1998-03-01", "2025-06-30")
B = inst(2, "2024-02-01", "2025-03-31")
C = inst(3, "2023-05-01", "2026-11-30")
# C2 ends in A's last year, so A engulfs it.
C2 = inst(4, "2023-05-01", "2025-02-28")


def test_example_full_plan_uses_a_then_c_and_drops_engulfed_b():
    plan = dp.default_plan([A, C, B])
    assert [(i.result_id, s) for i, s in plan] == [(1, None), (3, C.first)]


@pytest.mark.parametrize("instruments", [[A, B, C], [A, B, C2]])
@pytest.mark.parametrize(
    "window", [("2024-01-01", "2026-12-31"), ("2024-06-01", "2025-01-01"), ("2020-01-01", "2023-12-31")]
)
def test_partial_window_matches_full_plan_restricted_to_window(instruments, window):
    plan = dp.default_plan(sorted(instruments, key=lambda i: i.first))
    full = windows(dp.clip_plan(plan, "1900-01-01", "2030-01-01"))
    assert windows(dp.clip_plan(plan, *window)) == clipped(full, *window)


def test_same_end_year_keeps_longer_instrument_throughout():
    plan = dp.default_plan([A, C2, B])
    assert [i.result_id for i, _ in plan] == [1]


def test_identical_year_spans_keep_later_instrument():
    early = inst(10, "2007-10-01", "2008-08-20")
    late = inst(11, "2007-10-02", "2008-12-31")
    plan = dp.default_plan([early, late])
    assert [i.result_id for i, _ in plan] == [11]


# MRZ upper EC as in the DES inventory.
SCHNEIDER = inst(912, "1983-05-19 12:00", "2007-10-30", "Schneider", freq="h")
YSI = inst(1323, "2004-09-21 11:45", "2026-12-10 23:45", "YSI Sonde")
IN_SITU = inst(1577, "2007-10-01", "2008-08-20 09:00", "YSI Sonde (In Situ)", rank="Evaluation")
IN_SITU_V2 = inst(1818, "2007-10-01", "2008-12-31", "YSI Sonde V2 (In Situ)", rank="Evaluation")
MRZ_UPPER = [SCHNEIDER, YSI, IN_SITU, IN_SITU_V2]
MRZ_OVERRIDE = [
    {"program_id": 100, "equipment": "Schneider", "result_id": 912, "start": "${START}"},
    {"program_id": 100, "equipment": "YSI Sonde", "result_id": 1323, "start": "2004-09-21"},
    {"program_id": 100, "equipment": "YSI Sonde (In Situ)", "result_id": 1577, "start": "2007-10-01"},
    {"program_id": 100, "equipment": "YSI Sonde", "result_id": 1323, "start": "2008-08-20"},
]


def test_override_hands_back_and_may_name_an_evaluation_instrument():
    plan = dp.override_plan(MRZ_UPPER, MRZ_OVERRIDE, "mrz@upper ec")
    full = windows(dp.clip_plan(plan, "1900-01-01", "2026-12-31"))
    assert full == [
        (912, SCHNEIDER.first, T("2004-09-21")),
        (1323, YSI.first, T("2007-10-01")),
        (1577, T("2007-10-01"), T("2008-08-20")),
        (1323, T("2008-08-20"), T("2026-12-10 23:45")),
    ]


def test_mrz_default_plan_uses_main_instruments_only():
    plan = dp.default_plan(sorted(MRZ_UPPER, key=lambda i: i.first))
    assert [i.result_id for i, _ in plan] == [912, 1323]


def test_default_plan_without_main_instruments_needs_an_override():
    with pytest.raises(ValueError, match="No Main-rank instruments"):
        dp.default_plan([IN_SITU, IN_SITU_V2])


@pytest.mark.parametrize(
    "entry, message",
    [
        ({"program_id": 100, "equipment": "Foxboro", "start": "${START}"}, "no instrument 100 / Foxboro"),
        ({"program_id": 200, "equipment": "Schneider", "start": "${START}"}, "no instrument 200 / Schneider"),
        (
            {"program_id": 100, "equipment": "Schneider", "result_id": 40123, "start": "${START}"},
            r"result_id \[912\] in the inventory, override says 40123",
        ),
    ],
)
def test_override_entry_must_match_inventory(entry, message):
    with pytest.raises(ValueError, match=message):
        dp.override_plan(MRZ_UPPER, [entry], "mrz@upper ec")


def test_override_needs_result_id_when_program_and_equipment_are_shared():
    twin = inst(1999, "2007-10-01", "2008-12-31", "YSI Sonde (In Situ)")
    entry = {"program_id": 100, "equipment": "YSI Sonde (In Situ)", "start": "${START}"}
    with pytest.raises(ValueError, match=r"matches result_ids \[1577, 1999\]"):
        dp.override_plan(MRZ_UPPER + [twin], [entry], "s")
    plan = dp.override_plan(MRZ_UPPER + [twin], [{**entry, "result_id": 1999}], "s")
    assert plan[0][0] is twin


@pytest.mark.parametrize(
    "starts, message",
    [
        (["2000-01-01", "${START}"], "only allowed first"),
        (["2005-01-01", "2004-01-01"], "does not follow"),
    ],
)
def test_override_starts_must_increase(starts, message):
    entries = [
        {"program_id": 100, "equipment": e, "start": s}
        for e, s in zip(["Schneider", "YSI Sonde (In Situ)"], starts)
    ]
    with pytest.raises(ValueError, match=message):
        dp.override_plan(MRZ_UPPER, entries, "s")


NOW = T("2026-12-11")


def test_span_ignores_stray_readings_outside_the_inventory_window(caplog):
    # 1323 at MRZ: ReadingDates reports a first reading in year 18
    with caplog.at_level("WARNING"):
        span = dp.reading_span(
            "100 / YSI Sonde / 1323", T("0018-03-06 19:30"), T("2026-12-11 15:45"),
            T("2004-09-21"), pd.NaT, now=NOW,
        )
    assert span == (T("2004-09-21"), T("2026-12-11 15:45"))
    assert "differs from inventory 2004-09-21" in caplog.text


def test_span_is_trimmed_to_readings_inside_the_inventory_window():
    # 1577 at MRZ: readings 2005-08-22..2008-08-20, inventory 2007-10-01..2009-01-01
    span = dp.reading_span(
        "1577", T("2005-08-22 11:15"), T("2008-08-20 09:00"), T("2007-10-01"), T("2009-01-01"), now=NOW
    )
    assert span == (T("2007-10-01"), T("2008-08-20 09:00"))


@pytest.mark.parametrize(
    "first, last, inv_start, inv_end, message",
    [
        (pd.NaT, T("2008-01-01"), None, None, "missing"),
        (T("2009-01-01"), T("2008-01-01"), None, None, "reversed"),
        (T("1900-01-01"), T("2008-01-01"), None, None, "before 1960"),
        (T("2008-01-01"), T("2027-03-01"), None, None, "in the future"),
    ],
)
def test_implausible_spans_are_rejected(first, last, inv_start, inv_end, message):
    with pytest.raises(ValueError, match=message):
        dp.reading_span("100 / x / 1", first, last, inv_start, inv_end, now=NOW)


def test_no_readings_inside_the_inventory_window_gives_no_span():
    # 1818/1826 at MRZ: readings in 2006, inventory 2007-10..2009-01
    assert dp.reading_span(
        "1826", T("2006-08-28"), T("2006-10-03"), T("2007-10-01"), T("2009-01-01"), now=NOW
    ) is None


def test_unknown_interval_name_is_rejected():
    with pytest.raises(ValueError, match="Unrecognized DES interval_name"):
        dp.interval_freq("5 min")


def test_common_frequency_is_fixed_by_the_whole_plan():
    plan = dp.override_plan(MRZ_UPPER, MRZ_OVERRIDE, "s")
    target, transform, mixed = dp.plan_frequency(plan)
    assert (target, mixed) == ("15min", True)
    assert transform is not None
    target, transform, mixed = dp.plan_frequency([(YSI, None)])
    assert (target, transform, mixed) == ("15min", None, False)


def test_shipped_overrides_load():
    overrides = dp.load_overrides()
    assert overrides[("mrz", "upper", "ec")][3] == {
        "program_id": 100, "equipment": "YSI Sonde", "result_id": 1323, "start": "2008-08-20"
    }


def test_override_file_rejects_unknown_entry_keys(tmp_path):
    spec = tmp_path / "p.yaml"
    spec.write_text(
        "overrides:\n  - station: mrz\n    param: ec\n    plan:\n"
        "      - {program_id: 100, equipment: Schneider, fname: x.csv, start: '${START}'}\n"
    )
    with pytest.raises(ValueError, match="needs program_id, equipment, start"):
        dp.load_overrides(str(spec))
