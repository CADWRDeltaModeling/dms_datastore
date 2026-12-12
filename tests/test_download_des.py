import matplotlib

matplotlib.use("Agg")

import numpy as np
import pandas as pd
import pytest
from click.testing import CliRunner

from dms_datastore import download_des as dd
from dms_datastore.read_ts import read_ts, read_yaml_header

T = pd.Timestamp


def _row(rid, depth, interval, equipment, start, end, unit="µS/cm", rank="Main", analyte="SpC"):
    return dict(
        result_id=rid, station_id=40, station_name="Martinez", station_active="Y",
        analyte_name=analyte, program_id=100, rank_name=rank, probe_depth=depth, unit_name=unit,
        equipment_name=equipment, aggregate_name="Inst", interval_name=interval,
        cdec_code="MRZ", start_date=T(start), end_date=T(end) if end else pd.NaT,
    )


# MRZ EC as in the DES inventory, with its reading dates.
INVENTORY = pd.DataFrame(
    [
        _row(912, "depth=1", "1 hour", "Schneider", "1983-05-19", "2007-10-30"),
        _row(1323, "depth=1", "15 min", "YSI Sonde", "2004-09-21", None),
        _row(1577, "depth=1", "15 min", "YSI Sonde (In Situ)", "2007-10-01", "2009-01-01", rank="Evaluation"),
        _row(1818, "depth=1", "15 min", "YSI Sonde V2 (In Situ)", "2007-10-01", "2009-01-01", rank="Evaluation"),
        _row(5001, "depth=1", "15 min", "YSI Sonde", "2004-09-21", "2021-12-31", unit="NTU", analyte="Turbidity"),
        _row(5002, "depth=1", "15 min", "YSI Sonde", "2021-12-01", None, unit="FNU", analyte="Turbidity"),
        # an inventory entry without readings, like the Marsh "Sensor Reading" datastreams
        _row(6000, "depth=1", "15 min", "Sensor Reading", "2018-07-01", None),
        _row(1321, "depth=1", "15 min", "YSI Sonde", "2004-09-21", None, unit="% saturation"),
        _row(919, "depth=8", "15 min", "Foxboro", "1990-12-05", "2012-07-12"),
        _row(2718, "depth=6", "15 min", "YSI Sonde 6m", "2012-07-10", None),
    ]
)
READING_DATES = {
    912: (T("1983-05-19 12:00"), T("2007-10-30")),
    1323: (T("2004-09-21 11:45"), T("2026-12-10 23:45")),
    1577: (T("2007-10-01"), T("2008-08-20 09:00")),
    # readings outside its inventory window, as DES reports for 1818
    1818: (T("2006-08-28"), T("2006-10-03")),
    919: (T("1990-12-05 16:30"), T("2012-07-10 09:45")),
    # stray first reading, as DES reports for 2718
    2718: (T("0018-03-06 19:30"), T("2026-12-10 23:45")),
    5001: (T("2004-09-21"), T("2021-12-31 23:45")),
    5002: (T("2021-12-01"), T("2026-12-10 23:45")),
    6000: (pd.NaT, pd.NaT),
}
NO_RECORDS = {6000}


def fake_reading_dates(dates):
    return lambda prog, rid: (*dates[int(rid)], 0 if int(rid) in NO_RECORDS else 1000)
FREQ = {912: "h", 1323: "15min", 1577: "15min", 1818: "15min", 919: "15min", 2718: "15min", 5001: "15min", 5002: "15min"}
OVERRIDES = {
    ("mrz", "upper", "ec"): [
        {"program_id": 100, "equipment": "Schneider", "result_id": 912, "start": "${START}"},
        {"program_id": 100, "equipment": "YSI Sonde", "result_id": 1323, "start": "2004-09-21"},
        {"program_id": 100, "equipment": "YSI Sonde (In Situ)", "result_id": 1577, "start": "2007-10-01"},
        {"program_id": 100, "equipment": "YSI Sonde", "result_id": 1323, "start": "2008-08-20"},
    ]
}


def ramp(index):
    """Linear in time, so interpolated values are exact: 10 per hour."""
    return (index - T("1980-01-01")) / pd.Timedelta(hours=1) * 10.0


@pytest.fixture
def des(tmp_path, monkeypatch):
    """Fake DES services; returns a namespace to adjust and run downloads."""
    state = {"failing": set(), "rejected": set(), "queries": [], "failures": []}

    def fake_query(program_id, result_id, start, end):
        state["queries"].append(result_id)
        if result_id in state["failing"]:
            raise RuntimeError("server error")
        first, last = READING_DATES[result_id]
        index = pd.date_range(max(start, first, T("1960-01-01")), min(end, last), freq=FREQ[result_id])
        df = pd.DataFrame({"value": ramp(index), "qaqc_flag_id": "G"}, index=index)
        df.index.name = "time"
        for t in state["rejected"]:
            if t in df.index:
                df.loc[t, ["value", "qaqc_flag_id"]] = [-99.0, "X"]
        df["qaqc_flag_desc"] = df["qaqc_flag_id"].map(dd._flag_dict)
        return df

    monkeypatch.setattr(dd, "_load_inventory", lambda: INVENTORY)
    monkeypatch.setattr(dd, "reading_dates", fake_reading_dates(READING_DATES))
    monkeypatch.setattr(dd, "query_station_data", fake_query)
    dest = tmp_path / "raw"

    def run(start, end, subloc="upper", overwrite=False, **request):
        req = pd.DataFrame(
            [dict(station_id="mrz", agency_id=40, src_var_id="SpC", param="ec", subloc=subloc) | request]
        )
        failures = dd.des_download(req, str(dest), T(start), T(end), overwrite=overwrite, overrides=OVERRIDES)
        state["failures"][:] = failures
        return sorted(p.name for p in dest.glob("*.csv"))

    state["run"] = run
    state["dest"] = dest

    class NS:
        pass

    ns = NS()
    ns.__dict__.update(state)
    return ns


def _read_raw(path):
    df = pd.read_csv(path, comment="#", index_col="time", parse_dates=["time"])
    return df


def test_hourly_only_window_is_written_at_the_plan_frequency(des):
    files = des.run("1995-01-01", "1995-01-02")
    assert files == ["des_mrz@upper_40_ec_1995_1995.csv"]
    path = des.dest / files[0]
    df = _read_raw(path)
    assert pd.infer_freq(df.index) == "15min"
    assert df.loc["1995-01-01 00:15", "value"] == pytest.approx(float(ramp(pd.DatetimeIndex([T("1995-01-01 00:15")]))[0]), abs=1)
    assert set(df.qaqc_flag_id) == {"A"}
    meta = read_yaml_header(str(path))
    assert "interpolated to a common frequency (15min)" in meta["sampling_caveat"]
    assert meta["priority_source"] == "override"
    assert meta["agency_result_id"] == 912
    ts = read_ts(str(path))
    assert ts.index.freq == "15min"


def test_native_rows_are_kept_with_their_provider_flags(des):
    des.rejected.add(T("2010-01-01 06:00"))
    files = des.run("2010-01-01", "2010-01-02")
    df = _read_raw(des.dest / files[0])
    assert df.loc["2010-01-01 06:00", "qaqc_flag_id"] == "X"
    assert df.loc["2010-01-01 06:00", "value"] == -99.0
    assert set(df.qaqc_flag_id) == {"G", "X"}


def test_interpolation_never_bridges_a_rejected_reading(des):
    des.rejected.add(T("1995-01-01 06:00"))
    files = des.run("1995-01-01", "1995-01-02")
    df = _read_raw(des.dest / files[0])
    for t in ["05:15", "05:45", "06:00", "06:30", "06:45"]:
        assert T(f"1995-01-01 {t}") not in df.index
    assert T("1995-01-01 05:00") in df.index and T("1995-01-01 07:00") in df.index


def test_handover_uses_one_instrument_at_a_time(des):
    files = des.run("2004-09-20", "2004-09-22")
    df = _read_raw(des.dest / files[0])
    before = df.loc[: T("2004-09-20 23:59")]
    after = df.loc[T("2004-09-21"):]
    assert set(before.qaqc_flag_id) == {"A"}  # Schneider, interpolated
    assert set(after.qaqc_flag_id) == {"G"}  # YSI, native
    assert after.index[0] == T("2004-09-21 11:45")
    meta = read_yaml_header(str(des.dest / files[0]))
    # history is the full plan, not just the window downloaded
    history = meta["agency_instrument_history"]
    assert [h["result_id"] for h in history] == [912, 1323, 1577, 1323]
    assert history[-1]["end"] is None  # 1323 still reporting
    assert meta["agency_result_id"] == 1323


def test_failed_segment_writes_nothing_and_the_run_continues(des, caplog):
    des.failing.add(1323)
    with caplog.at_level("WARNING"):
        files = des.run("2004-09-20", "2004-09-22")
    assert files == []
    assert [f[:3] for f in des.failures] == [("mrz", "upper", "ec")]
    assert "1 DES series failed and were not written" in caplog.text


def test_single_rate_series_uses_default_plan_without_caveat(des):
    files = des.run("2012-07-09 23:00", "2012-07-10 01:00", subloc="lower")
    assert files == ["des_mrz@lower_40_ec_2012_2012.csv"]
    path = des.dest / files[0]
    meta = read_yaml_header(str(path))
    assert "sampling_caveat" not in meta
    assert meta["priority_source"] == "default"
    history = meta["agency_instrument_history"]
    assert [h["result_id"] for h in history] == [919, 2718]
    # 2718's stray first reading is ignored: it takes over at its inventory start_date
    assert history[1]["start"] == "2012-07-10T00:00:00"
    df = _read_raw(path)
    assert not df.index.has_duplicates


TURBIDITY = dict(subloc="default", src_var_id="Turbidity", param="turbidity")


def test_unit_change_is_an_instrument_handover(des):
    files = des.run("2021-11-30", "2021-12-02", **TURBIDITY)
    assert files == ["des_mrz_40_turbidity_2021_2021.csv"]
    meta = read_yaml_header(str(des.dest / files[0]))
    history = meta["agency_instrument_history"]
    assert [(h["result_id"], h["unit"], h["end"]) for h in history] == [
        (5001, "NTU", "2021-12-01T00:00:00"),
        (5002, "FNU", None),
    ]
    assert meta["unit"] == "FNU"


def test_reformat_labels_each_year_with_the_unit_in_effect(
    des, tmp_path, monkeypatch
):
    from dms_datastore import dstore_config
    from dms_datastore.reformat import build_des_year_metadata

    repos = dstore_config.config["repos"]
    formatted = dict(repos["formatted"], root=str(tmp_path))
    formatted.pop("alt", None)
    monkeypatch.setitem(repos, "formatted", formatted)
    monkeypatch.setattr(dstore_config, "_repo_cache", None)

    files = des.run("2020-12-31", "2022-01-01", **TURBIDITY)
    year_meta = build_des_year_metadata([str(des.dest / files[0])])
    assert {y: m["unit"] for y, m in year_meta.items()} == {2020: "NTU", 2021: "FNU", 2022: "FNU"}
    assert [h["result_id"] for h in year_meta[2020]["agency_instrument_history"]] == [5001, 5002]


def test_existing_file_is_skipped_without_overwrite(des):
    des.run("2010-01-01", "2010-01-02")
    des.queries.clear()
    des.run("2010-01-01", "2010-01-02")
    assert des.queries == []
    des.run("2010-01-01", "2010-01-02", overwrite=True)
    assert des.queries == [1323]


def test_show_priorities_plots_readings_of_every_instrument_in_the_window(des):
    req = pd.DataFrame(
        [dict(station_id="mrz", agency_id=40, src_var_id="SpC", param="ec", subloc="all")]
    )
    des.rejected.add(T("2008-08-20 12:00"))
    (fig,) = dd.des_show_priorities(req, "2008-08-19", "2008-08-21", overrides=OVERRIDES)
    titles = [ax.get_title(loc="left") for ax in fig.axes]
    assert titles == ["subloc: lower (default)", "subloc: upper (override)"]
    # only instruments with readings in the window are fetched
    assert sorted(des.queries) == [919, 1323, 1577]
    labels = [t.get_text() for t in fig.axes[1].get_legend().get_texts()]
    assert "100 / Schneider / 912 (no data in window)" in labels
    assert "100 / YSI Sonde (In Situ) / 1577 [Evaluation]" in labels
    assert "rejected by provider" in labels
    assert not any("1818" in label for label in labels)  # skipped: no readings in its window
    handovers = [t.get_text() for t in fig.axes[1].texts]
    assert handovers == ["1323"]  # 2008-08-20 hand-back is the only one in the window


def test_main_instrument_without_readings_in_its_window_is_skipped(des, monkeypatch, caplog):
    # Foxboro 919's readings moved outside its 1990..2012 inventory window
    dates = {**READING_DATES, 919: (T("1980-01-01"), T("1985-01-01"))}
    monkeypatch.setattr(dd, "reading_dates", fake_reading_dates(dates))
    with caplog.at_level("WARNING"):
        files = des.run("2018-01-01", "2018-01-02", subloc="lower")
    assert files == ["des_mrz@lower_40_ec_2018_2018.csv"]
    assert "Skipping 100 / Foxboro / 919: no readings inside its inventory window" in caplog.text
    meta = read_yaml_header(str(des.dest / files[0]))
    assert [h["result_id"] for h in meta["agency_instrument_history"]] == [2718]


def test_main_instrument_with_readings_in_the_future_fails_the_series(des, monkeypatch):
    dates = {**READING_DATES, 2718: (T("2012-07-10"), T("2031-01-01"))}
    monkeypatch.setattr(dd, "reading_dates", fake_reading_dates(dates))
    assert des.run("2018-01-01", "2018-01-02", subloc="lower") == []
    assert "2718 has readings in the future" in des.failures[0][3]


def test_override_naming_a_skipped_instrument_reports_why(des, monkeypatch):
    dates = {**READING_DATES, 1323: (T("2001-01-01"), T("2002-01-01"))}
    monkeypatch.setattr(dd, "reading_dates", fake_reading_dates(dates))
    assert des.run("2010-01-01", "2010-01-02") == []
    assert "100 / YSI Sonde was skipped:" in des.failures[0][3]
    assert "no readings inside" in des.failures[0][3]


def test_instrument_without_readings_is_skipped(des, caplog):
    with caplog.at_level("WARNING"):
        files = des.run("2020-01-01", "2020-01-02")
    assert files == ["des_mrz@upper_40_ec_2020_2020.csv"]
    assert "Skipping 100 / Sensor Reading / 6000: DES reports no readings" in caplog.text


def test_series_without_any_readings_is_no_data_not_a_failure(des, monkeypatch):
    monkeypatch.setattr(dd, "reading_dates", lambda prog, rid: (pd.NaT, pd.NaT, 0))
    assert des.run("2020-01-01", "2020-01-02", subloc="lower") == []


def _times(start, n, freq="15min", shift="0min"):
    index = pd.date_range(start, periods=n, freq=freq) + pd.Timedelta(shift)
    return pd.DataFrame({"value": 1.0}, index=index)


def test_interval_check_accepts_clock_offset_stretches():
    # hsl 1998-11: a run of readings at :03/:18/:33/:48 within regular 15-min data
    df = pd.concat([_times("1998-11-18", 50), _times("1998-11-18 13:00", 40, shift="3min"),
                    _times("1998-11-19", 50)]).sort_index()
    dd._check_interval(df, "15min", "200 / Shaft Encoder / 23")


def test_interval_check_accepts_a_few_readings_with_one_off_grid():
    df = pd.DataFrame({"value": 1.0}, index=pd.to_datetime(
        ["2008-08-20 11:30", "2008-08-20 11:45", "2008-08-20 11:47", "2008-08-20 12:00"]))
    dd._check_interval(df, "15min", "100 / YSI Sonde / 1323")


@pytest.mark.parametrize("actual", ["6min", "h"])
def test_interval_check_rejects_data_at_another_interval(actual):
    with pytest.raises(ValueError, match="do not follow its inventory interval 15min"):
        dd._check_interval(_times("2010-01-01", 200, freq=actual), "15min", "x")


def test_cli_help_lists_show_priorities():
    result = CliRunner().invoke(dd.download_des_cli, ["-h"])
    assert result.exit_code == 0
    assert "--show-priorities" in result.output


@pytest.mark.integration
def test_live_mrz_known_points(tmp_path):
    """Download short MRZ windows around hand-overs, check known values, then discard."""
    from dms_datastore.des_priority import load_overrides

    req = pd.DataFrame(
        [
            dict(station_id="mrz", agency_id=40, src_var_id="SpC", param="ec", subloc="upper"),
            dict(station_id="mrz", agency_id=40, src_var_id="SpC", param="ec", subloc="lower"),
        ]
    )
    dd.des_download(req, str(tmp_path), T("2000-01-01"), T("2000-01-01 03:00"), overrides=load_overrides())
    upper = _read_raw(tmp_path / "des_mrz@upper_40_ec_2000_2000.csv")
    assert upper.loc["2000-01-01 00:00", "value"] == 24971.0
    assert upper.loc["2000-01-01 01:00", "value"] == 25580.0
    assert 24971.0 < upper.loc["2000-01-01 00:15", "value"] < 25580.0
    assert set(upper.qaqc_flag_id) == {"A"}

    for p in tmp_path.glob("*.csv"):
        p.unlink()
    dd.des_download(req, str(tmp_path), T("2008-08-19 23:00"), T("2008-08-20 12:00"), overrides=load_overrides())
    upper = _read_raw(tmp_path / "des_mrz@upper_40_ec_2008_2008.csv")
    assert upper.loc["2008-08-19 23:45", "value"] == 24141.0  # 1577 (Evaluation) by override
    assert T("2008-08-20 00:00") not in upper.index  # 1577 hands back; 1323 resumes 11:30
    assert upper.loc["2008-08-20 11:45", "value"] == 23496.0  # 1323

    for p in tmp_path.glob("*.csv"):
        p.unlink()
    dd.des_download(req, str(tmp_path), T("2012-07-09 23:00"), T("2012-07-10 11:00"), overrides=load_overrides())
    path = tmp_path / "des_mrz@lower_40_ec_2012_2012.csv"
    lower = _read_raw(path)
    assert lower.loc["2012-07-09 23:45", "value"] == 26914.0  # Foxboro 919
    # 2718 takes over at its inventory start_date; its first readings are flagged bad
    assert T("2012-07-10 00:00") not in lower.index
    assert lower.loc["2012-07-10 10:00", "qaqc_flag_id"] == "X"
    assert lower.loc["2012-07-10 10:30", "value"] == 26982.0
    assert read_yaml_header(str(path))["agency_result_id"] == 2718
    for p in tmp_path.glob("*.csv"):
        p.unlink()
