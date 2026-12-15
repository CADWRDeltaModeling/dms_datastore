import datetime as dt

import pandas as pd
import pytest
import yaml
from click.testing import CliRunner

from dms_datastore import download_usgs as du
from dms_datastore.read_ts import is_usgs_json1, read_ts, read_yaml_header
from dms_datastore.write_ts import write_ts_csv

PST = dt.timezone(dt.timedelta(hours=-8))

SITE_INFO = {
    "properties": {
        "monitoring_location_name": "SACRAMENTO R A FREEPORT CA",
        "agency_code": "USGS",
        "uses_daylight_savings": "Y",
    },
    "coordinates": [-121.5016, 38.4557],
    "time_zone": {
        "id": "PST",
        "time_zone_utc_offset": "-08:00",
        "time_zone_daylight_savings_utc_offset": "-07:00",
        "time_zone_daylight_savings_time_code": "PDT",
    },
}

SITE_SERIES = (
    {
        "id": "bbbb",
        "parameter_code": "00010",
        "sublocation_identifier": "BGC PROJECT",
        "web_description": "East Fender",
        "parameter_name": "Temperature, water",
        "parameter_description": "Temperature, water, degrees Celsius",
        "unit_of_measure": "degC",
        "begin": "2013-08-30T19:30:00+00:00",
        "end": "2026-12-03T06:15:00+00:00",
    },
    {
        "id": "aaaa",
        "parameter_code": "00010",
        "sublocation_identifier": None,
        "web_description": "Right Bank Pump Stand",
        "begin": "2000-01-01T00:00:00+00:00",
        "end": "2026-12-03T06:15:00+00:00",
    },
    {"id": "cccc", "parameter_code": "00065", "begin": None, "end": None},
)

def _rec(ts_id, time, value, approval="Approved", qualifier=None):
    return {
        "time_series_id": ts_id,
        "time": time,
        "value": value,
        "approval_status": approval,
        "qualifier": qualifier,
    }


RECORDS = [
    _rec("aaaa", "2023-01-01T08:00:00+00:00", "10.70"),
    _rec("aaaa", "2023-01-01T08:15:00+00:00", "10.7", qualifier=["ESTIMATED"]),
    _rec("bbbb", "2023-01-01T08:00:00+00:00", "10.5", "Provisional"),
    _rec("bbbb", "2023-01-01T08:15:00+00:00", None, "Provisional", ["UNAVAIL"]),
]


def _row(station="fpt", agency_id="11447650", param="temp", code="10"):
    return pd.Series(
        {"station_id": station, "agency_id": agency_id, "param": param, "src_var_id": code}
    )


class QueryLog(list):
    """Data query URLs, with the session headers of each request in ``headers``."""

    def __init__(self):
        super().__init__()
        self.headers = []


@pytest.fixture
def offline(monkeypatch):
    """Replace every network call; returns the log of data queries made."""
    queries = QueryLog()

    def fake_features(session, url, max_pages=du.MAX_PAGES):
        queries.append(url)
        queries.headers.append(dict(session.headers))
        return list(RECORDS) if len(queries) == 1 else []

    monkeypatch.delenv(du.API_KEY_ENV, raising=False)
    monkeypatch.setattr(du, "fetch_site_series", lambda agency_id, **kw: SITE_SERIES)
    monkeypatch.setattr(du, "fetch_site_info", lambda agency_id, **kw: SITE_INFO)
    monkeypatch.setattr(du, "fetch_features", fake_features)
    return queries


class FakeResponse:
    def __init__(self, status, body):
        self.status_code = status
        self._body = body
        self.text = str(body)

    def json(self):
        return self._body


class FakeSession:
    def __init__(self, responses):
        self.responses = list(responses)
        self.urls = []
        self.headers = {}

    def get(self, url, timeout=None):
        self.urls.append(url)
        return self.responses.pop(0)


def test_request_window_uses_whole_standard_time_days():
    s, e = du.request_window(dt.datetime(2024, 3, 8, 14), dt.datetime(2024, 3, 12), PST)
    assert s == pd.Timestamp("2024-03-08T08:00:00Z")
    assert e == pd.Timestamp("2024-03-13T08:00:00Z")


def test_request_window_rejects_reversed_dates():
    with pytest.raises(ValueError):
        du.request_window(dt.datetime(2024, 2, 1), dt.datetime(2024, 1, 1), PST)


def test_year_chunks_stay_under_api_cap_and_tile_window():
    s, e = du.request_window(dt.datetime(2019, 6, 1), dt.datetime(2026, 12, 31), PST)
    chunks = du.year_chunks(s, e, PST)
    assert chunks[0][0] == s and chunks[-1][1] == e
    assert all(a[1] == b[0] for a, b in zip(chunks, chunks[1:]))
    assert all((ce - cs) <= pd.Timedelta(days=1100) for cs, ce in chunks)
    # Boundaries fall on local standard January 1
    assert [cs.tz_convert(PST).strftime("%m-%d %H") for cs, _ in chunks[1:]] == ["01-01 00"] * 2
    assert len(chunks) == 3


def test_continuous_query_interval_end_is_inclusive_last_second():
    url = du.build_continuous_query(
        "11447650", "10", pd.Timestamp("2023-01-01T08:00Z"), pd.Timestamp("2024-01-01T08:00Z")
    )
    assert "monitoring_location_id=USGS-11447650" in url
    assert "parameter_code=00010" in url
    assert "statistic_id=00011" in url
    assert "time=2023-01-01T08%3A00%3A00Z%2F2024-01-01T07%3A59%3A59Z" in url
    # sortby forces offset paging, which the API rejects past the first page
    assert "sortby" not in url


@pytest.mark.parametrize(
    "approval, qualifier, expected",
    [
        ("Approved", None, "A"),
        ("Provisional", None, "P"),
        ("Approved", ["ESTIMATED"], "A,e"),
        ("Provisional", ["UNAVAIL"], "P,***"),
        ("Approved", ["REVISED"], "A,R"),
        ("Provisional", ["DISCONTINUED"], "P,Dis"),
        ("Provisional", ["EQUIP"], "P,Eqp"),
        ("Provisional", ["DISCONTINUED", "SEASONAL"], "P,Dis,Ssn"),
        ("Approved", ["NOTMAXGH"], "A"),
        ("Approved", ["FORCEINTERPOLATION"], "A"),
        ("Provisional", "ICE", "P,ICE"),
    ],
)
def test_flag_string_matches_legacy_vocabulary(approval, qualifier, expected):
    assert du.flag_string(approval, qualifier) == expected


def test_unmapped_qualifiers_lists_only_codes_without_legacy_equivalent():
    records = [
        _rec("a", "t", "1", qualifier=["ESTIMATED", "REVISED"]),
        _rec("a", "t", "1", qualifier=["NOTMAXGH"]),
        _rec("a", "t", "1", qualifier="ICE"),
        _rec("a", "t", "1", qualifier=["ICE", "FLOOD"]),
        _rec("a", "t", "1"),
    ]
    assert du.unmapped_qualifiers(records) == ["FLOOD", "ICE"]
    assert du.unmapped_qualifiers(records[:2] + records[-1:]) == []


def test_unmapped_qualifier_warns_once_and_is_written_unchanged(tmp_path, offline, monkeypatch, caplog):
    icy = RECORDS + [
        _rec("aaaa", "2023-01-01T08:30:00+00:00", "9.9", qualifier=["ICE"]),
        _rec("aaaa", "2023-01-01T08:45:00+00:00", "9.8", qualifier=["ICE"]),
    ]
    monkeypatch.setattr(du, "fetch_features", lambda session, url, max_pages=du.MAX_PAGES: list(icy))
    with caplog.at_level("WARNING"):
        result = du.download_station(_row(), tmp_path, dt.datetime(2023, 1, 1), dt.datetime(2023, 1, 1), 2023, False)
    assert result["reason"] == "success"
    warnings = [r.getMessage() for r in caplog.records if "Unmapped USGS qualifier" in r.getMessage()]
    assert len(warnings) == 1
    assert "['ICE']" in warnings[0] and "fpt" in warnings[0]
    raw = pd.read_csv(result["path"], comment="#", dtype=str, index_col=0)
    assert list(raw["aaaa_qualifiers"])[-2:] == ["A,ICE", "A,ICE"]


def test_mapped_qualifiers_do_not_warn(tmp_path, offline, caplog):
    # RECORDS carry ESTIMATED and UNAVAIL, which have legacy equivalents
    with caplog.at_level("WARNING"):
        du.download_station(_row(), tmp_path, dt.datetime(2023, 1, 1), dt.datetime(2023, 1, 1), 2023, False)
    assert "Unmapped USGS qualifier" not in caplog.text


@pytest.mark.parametrize(
    "meta, expected",
    [
        ({"sublocation_identifier": "BGC PROJECT", "web_description": "East Fender"}, "BGC PROJECT, [East Fender]"),
        ({"sublocation_identifier": None, "web_description": "Right Bank Pump Stand"}, "[Right Bank Pump Stand]"),
        ({"sublocation_identifier": "LOWER-4 FT FROM BED", "web_description": None}, "LOWER-4 FT FROM BED"),
        ({}, ""),
    ],
)
def test_method_description_rebuilds_legacy_text(meta, expected):
    assert du.method_description(meta) == expected


def test_fetch_features_follows_next_links():
    session = FakeSession(
        [
            FakeResponse(200, {"features": [{"properties": {"v": 1}}], "links": [{"rel": "next", "href": "p2"}]}),
            FakeResponse(200, {"features": [{"properties": {"v": 2}}], "links": [{"rel": "self", "href": "p2"}]}),
        ]
    )
    assert du.fetch_features(session, "p1") == [{"v": 1}, {"v": 2}]
    assert session.urls == ["p1", "p2"]


def test_fetch_features_guards_against_endless_paging():
    page = {"features": [], "links": [{"rel": "next", "href": "again"}]}
    session = FakeSession([FakeResponse(200, page)] * 3)
    with pytest.raises(du.UsgsRequestError):
        du.fetch_features(session, "p1", max_pages=3)


def test_get_json_throttle_and_client_errors(monkeypatch):
    with pytest.raises(du.UsgsThrottleError):
        du._get_json(FakeSession([FakeResponse(429, {})]), "u")
    with pytest.raises(du.UsgsRequestError, match="time envelope is too large"):
        du._get_json(FakeSession([FakeResponse(400, {"description": "time envelope is too large"})]), "u")


def test_get_json_retries_server_errors(monkeypatch):
    monkeypatch.setattr(du.time, "sleep", lambda s: None)
    session = FakeSession([FakeResponse(503, {}), FakeResponse(200, {"ok": 1})])
    assert du._get_json(session, "u") == {"ok": 1}
    with pytest.raises(du.UsgsRequestError):
        du._get_json(FakeSession([FakeResponse(503, {})] * 3), "u")


def test_retry_wait_starts_at_four_seconds_and_doubles(monkeypatch):
    waits = []
    monkeypatch.setattr(du.time, "sleep", waits.append)
    with pytest.raises(du.UsgsRequestError):
        du._get_json(FakeSession([FakeResponse(503, {})] * 3), "u")
    assert waits == [4, 8]


def test_continuous_frame_truncates_seconds_and_prefers_values():
    recs = [
        _rec("aaaa", "2026-12-08T11:45:00+00:00", None, "Provisional", ["DISCONTINUED"]),
        _rec("aaaa", "2026-12-08T11:45:22+00:00", "9.1", "Provisional"),
        _rec("aaaa", "2026-12-08T12:00:21+00:00", "9.2"),
        _rec("aaaa", "2026-12-08T12:00:40+00:00", "9.3"),
        _rec("bbbb", "2026-12-08T11:45:00+00:00", "5.0"),
    ]
    frame = du.continuous_frame(recs, PST)
    assert list(frame.index.strftime("%H:%M:%S")) == ["03:45:00", "04:00:00"]
    assert frame["aaaa_value"].tolist() == ["9.1", "9.3"]
    assert frame["aaaa_qualifiers"].tolist() == ["P", "A"]
    assert frame["bbbb_value"].tolist()[0] == "5.0" and pd.isna(frame["bbbb_value"].iloc[1])


def test_download_station_writes_legacy_layout(tmp_path, offline):
    result = du.download_station(
        _row(), tmp_path, dt.datetime(2023, 1, 1), dt.datetime(2023, 1, 15), 2023, overwrite=False
    )
    assert result["reason"] == "success"
    path = tmp_path / "usgs_fpt_11447650_temp_2023_2023.csv"
    assert result["path"] == str(path)

    raw = pd.read_csv(path, comment="#", dtype=str, index_col=0)
    assert list(raw.columns) == ["aaaa_value", "aaaa_qualifiers", "bbbb_value", "bbbb_qualifiers"]
    # Standard-time stamps and provider value strings preserved
    assert list(raw.index) == ["2023-01-01T00:00:00", "2023-01-01T00:15:00"]
    assert list(raw["aaaa_value"]) == ["10.70", "10.7"]
    assert list(raw["aaaa_qualifiers"]) == ["A", "A,e"]
    assert raw["bbbb_value"].isna().tolist() == [False, True]
    assert list(raw["bbbb_qualifiers"]) == ["P", "P,***"]

    header = read_yaml_header(str(path))
    assert header["format_modifier"] == "parse-usgs-json"
    assert header["variable_code"] == "00010"
    assert header["time_zone"] == "PST"
    assert header["sublocations"] == [
        {"subloc": "aaaa", "site_code": "11447650", "method_description": "[Right Bank Pump Stand]"},
        {"subloc": "bbbb", "site_code": "11447650", "method_description": "BGC PROJECT, [East Fender]"},
    ]
    assert is_usgs_json1(str(path))


def test_download_station_skips_years_outside_period_of_record(tmp_path, offline):
    du.download_station(_row(), tmp_path, dt.datetime(1980, 1, 1), dt.datetime(2005, 12, 31), 2005, False)
    # Series begin in 2000, so the 1980-1997 chunks are never requested
    assert len(offline) == 3
    assert "time=1998-01-01" in offline[0]


def test_download_station_no_series_writes_nothing(tmp_path, offline):
    result = du.download_station(_row(code="95"), tmp_path, dt.datetime(2023, 1, 1), dt.datetime(2023, 1, 2), 2023, False)
    assert result["reason"] == "no_data"
    assert offline == []
    assert list(tmp_path.iterdir()) == []


def test_download_station_skips_existing_file(tmp_path, offline):
    existing = tmp_path / "usgs_fpt_11447650_temp_2023_2023.csv"
    existing.write_text("keep")
    result = du.download_station(_row(), tmp_path, dt.datetime(2023, 1, 1), dt.datetime(2023, 1, 2), 2023, False)
    assert result["reason"] == "exists"
    assert existing.read_text() == "keep"
    assert offline == []


def test_download_station_request_error_is_reported(tmp_path, monkeypatch, offline):
    def boom(session, url, max_pages=du.MAX_PAGES):
        raise du.UsgsRequestError("HTTP 500")

    monkeypatch.setattr(du, "fetch_features", boom)
    result = du.download_station(_row(), tmp_path, dt.datetime(2023, 1, 1), dt.datetime(2023, 1, 2), 2023, False)
    assert result["reason"] == "request_failed"
    assert list(tmp_path.iterdir()) == []


def test_download_candidates_first_code_with_data_wins(monkeypatch, tmp_path):
    tried = []

    def fake_station(row, *args, **kwargs):
        tried.append(row.src_var_id)
        found = row.src_var_id in ("65", "63160")
        return {"found": found, "skipped": False, "param_code": row.src_var_id}

    monkeypatch.setattr(du, "download_station", fake_station)
    rows = pd.DataFrame([_row(param="elev", code=c) for c in ("72293", "65", "63160")])
    du.download_candidates(rows, tmp_path, None, None, 2023, True)
    assert tried == ["72293", "65"]


def test_usgs_download_open_ended_uses_9999(tmp_path, offline):
    stations = pd.DataFrame([_row()])
    results = du.usgs_download(stations, tmp_path, dt.datetime(2023, 1, 1))
    assert [r["reason"] for r in results] == ["success"]
    assert (tmp_path / "usgs_fpt_11447650_temp_2023_9999.csv").exists()


def test_usgs_download_throttle_aborts_run(tmp_path, monkeypatch, offline):
    def throttled(session, url, max_pages=du.MAX_PAGES):
        raise du.UsgsThrottleError("HTTP 429")

    monkeypatch.setattr(du, "fetch_features", throttled)
    with pytest.raises(du.UsgsThrottleError):
        du.usgs_download(pd.DataFrame([_row()]), tmp_path, dt.datetime(2023, 1, 1), dt.datetime(2023, 1, 2))


def test_api_key_from_environment_sent_as_header_only(tmp_path, monkeypatch, offline):
    monkeypatch.setenv(du.API_KEY_ENV, "secret-key")
    du.usgs_download(pd.DataFrame([_row()]), tmp_path, dt.datetime(2023, 1, 1), dt.datetime(2023, 1, 2))
    assert offline.headers[0]["X-Api-Key"] == "secret-key"
    assert not any("secret-key" in q for q in offline)
    written = (tmp_path / "usgs_fpt_11447650_temp_2023_2023.csv").read_text()
    assert "secret-key" not in written


def test_explicit_api_key_overrides_environment(tmp_path, monkeypatch, offline):
    monkeypatch.setenv(du.API_KEY_ENV, "env-key")
    du.usgs_download(
        pd.DataFrame([_row()]), tmp_path, dt.datetime(2023, 1, 1), dt.datetime(2023, 1, 2), api_key="arg-key"
    )
    assert offline.headers[0]["X-Api-Key"] == "arg-key"


def test_no_api_key_sends_no_header(tmp_path, offline):
    du.usgs_download(pd.DataFrame([_row()]), tmp_path, dt.datetime(2023, 1, 1), dt.datetime(2023, 1, 2))
    assert "X-Api-Key" not in offline.headers[0]


def test_throttle_message_suggests_key_only_when_missing():
    with pytest.raises(du.UsgsThrottleError, match=du.API_KEY_ENV):
        du._get_json(FakeSession([FakeResponse(429, {})]), "u")
    keyed = FakeSession([FakeResponse(429, {})])
    keyed.headers = {"X-Api-Key": "k"}
    with pytest.raises(du.UsgsThrottleError) as err:
        du._get_json(keyed, "u")
    assert du.API_KEY_ENV not in str(err.value)


def _formatted_c24_velocity(path, ts_ids, descriptions):
    index = pd.date_range("2026-12-01", periods=96, freq="15min", name="datetime")
    frame = pd.DataFrame({f"{i}_value": [float(n)] * len(index) for n, i in enumerate(ts_ids, start=1)}, index=index)
    original = {
        "format_modifier": "parse-usgs-json",
        "sublocations": [
            {"subloc": i, "site_code": "380318121571501", "method_description": d}
            for i, d in zip(ts_ids, descriptions)
        ],
        "variable_code": "72254",
    }
    original_header = "\n".join("# " + line for line in yaml.safe_dump(original, sort_keys=False).splitlines())
    meta = {"param": "velocity", "agency": "usgs", "source": "usgs", "station_id": "c24",
            "agency_id": "380318121571501", "unit": "ft/s", "original_header": original_header + "\n"}
    write_ts_csv(frame, str(path), meta, chunk_years=False)


def test_usgs_multi_splits_c24_velocity_by_time_series_id(tmp_path, monkeypatch):
    from dms_datastore.usgs_multi import process_multivariate_usgs

    data = tmp_path / "formatted"
    data.mkdir()
    work = tmp_path / "work"
    work.mkdir()
    monkeypatch.chdir(work)
    vertical = "5de508bbe8f140b9a40411643e1de4dd"
    upward = "b64203c0cb2d426d8495c3631e2347d6"
    _formatted_c24_velocity(data / "usgs_c24_380318121571501_velocity_2026.csv", [vertical, upward], ["[VERTICAL]", ""])

    process_multivariate_usgs(data_path=str(data), pat="usgs*.csv", rescan=True)

    assert sorted(p.name for p in data.iterdir()) == [
        "usgs_c24@upward_380318121571501_velocity_2026.csv",
        "usgs_c24@vertical_380318121571501_velocity_2026.csv",
    ]
    assert read_ts(str(data / "usgs_c24@vertical_380318121571501_velocity_2026.csv"))["value"].iloc[0] == 1.0
    assert read_ts(str(data / "usgs_c24@upward_380318121571501_velocity_2026.csv"))["value"].iloc[0] == 2.0


def test_cli_help_and_argument_passing(monkeypatch):
    runner = CliRunner()
    assert runner.invoke(du.download_usgs_cli, ["-h"]).exit_code == 0

    captured = {}
    monkeypatch.setattr(du, "download_usgs", lambda **kwargs: captured.update(kwargs))
    monkeypatch.setattr(du, "configure_logging", lambda **kwargs: None)
    result = runner.invoke(
        du.download_usgs_cli,
        ["--start", "2024-01-01", "--end", "2024-01-31", "--stations", "fpt", "--param", "flow", "--dest", "out"],
    )
    assert result.exit_code == 0, result.output
    assert captured["stations"] == ("fpt",)
    assert captured["param"] == "flow"
    assert captured["start"] == "2024-01-01" and captured["end"] == "2024-01-31"
    assert captured["dest_dir"] == "out" and captured["daily"] is False


@pytest.mark.integration
def test_live_continuous_two_series(tmp_path):
    row = _row()
    result = du.download_station(row, tmp_path, dt.datetime(2023, 1, 1), dt.datetime(2023, 1, 2), 2023, False)
    assert result["reason"] == "success"
    raw = pd.read_csv(result["path"], comment="#", dtype=str, index_col=0)
    assert raw.shape == (192, 4)
    assert raw.index[0] == "2023-01-01T00:00:00"
