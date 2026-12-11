"""Tests for populate_core_series: manifest, routing, completeness and failure policy."""

import logging

import numpy as np
import pandas as pd
import pytest
from click.testing import CliRunner

from dms_datastore import dstore_config
from dms_datastore import populate_core_series as pcs
from dms_datastore.write_ts import write_ts_csv

META = "station_id: xyz\nparam: ec\nunit: uS/cm\n"
START = pd.Timestamp("2026-01-01")

REGISTRY = pd.DataFrame(
    {
        "station_id": ["fpt", "ryf", "bac", "srh", "zzz"],
        "agency": ["usgs", "usbr", "dwr_ncro", "dwr_des", "noaa"],
    }
)


@pytest.fixture(autouse=True)
def _isolate_repo_roots(monkeypatch, tmp_path):
    # repo_config() requires the configured root to exist; stub it so the tests do
    # not depend on the network repo being reachable.
    root = tmp_path / "repo_root"
    root.mkdir()
    for name in ("formatted", "raw"):
        spec = dict(dstore_config.config["repos"][name])
        spec["root"] = str(root)
        spec.pop("alt", None)
        monkeypatch.setitem(dstore_config.config["repos"], name, spec)
    monkeypatch.setattr(dstore_config, "_repo_cache", None)


def _manifest(tmp_path, text):
    path = tmp_path / "manifest.csv"
    path.write_text(text)
    return str(path)


def _write_raw(dest, name, last="2026-01-05"):
    idx = pd.date_range("2026-01-02", last, freq="h")
    df = pd.DataFrame({"value": np.linspace(1.0, 2.0, len(idx))}, index=idx)
    df.index.name = "datetime"
    write_ts_csv(df, dest / name, metadata=META, chunk_years=False)


# ---------------------------------------------------------------------
# Manifest
# ---------------------------------------------------------------------
def test_read_manifest_normalizes_and_skips_comments(tmp_path):
    path = _manifest(
        tmp_path,
        "# note\nstation_id,param,subloc,priority\n"
        "FPT,Temp,,Critical\n"
        "# held back\n"
        "mrz,ec,upper,important\n",
    )
    df = pcs.read_core_manifest(path)
    assert df.values.tolist() == [
        ["fpt", "temp", "default", "critical"],
        ["mrz", "ec", "upper", "important"],
    ]


@pytest.mark.parametrize(
    "text, match",
    [
        ("station_id,param,priority\nfpt,temp,critical\n", "missing required columns"),
        ("station_id,param,subloc,priority\nfpt,temp,default,urgent\n", "priority"),
        (
            "station_id,param,subloc,priority\nfpt,temp,default,critical\n"
            "fpt,temp,default,important\n",
            "Duplicate",
        ),
    ],
)
def test_read_manifest_rejects_invalid(tmp_path, text, match):
    with pytest.raises(ValueError, match=match):
        pcs.read_core_manifest(_manifest(tmp_path, text))


@pytest.mark.integration
def test_shipped_manifest_is_valid_and_routable():
    df = pcs.read_core_manifest("core_data_manifest")
    assert {"critical", "important"} == set(df["priority"])
    plan = pcs.resolve_download_plan(df)
    assert set(plan) <= set(pcs.SOURCE_ORDER)


# ---------------------------------------------------------------------
# Routing
# ---------------------------------------------------------------------
def test_plan_sends_ncro_rows_to_cdec_backup():
    df = pd.DataFrame(
        {
            "station_id": ["fpt", "ryf", "bac", "srh"],
            "param": "ec",
            "subloc": "default",
            "priority": "critical",
        }
    )
    plan = pcs.resolve_download_plan(df, registry=REGISTRY)
    assert list(plan) == ["usgs", "des", "ncro", "cdec"]
    assert plan["usgs"].station_id.tolist() == ["fpt"]
    assert plan["des"].station_id.tolist() == ["srh"]
    assert plan["ncro"].station_id.tolist() == ["bac"]
    assert plan["cdec"].station_id.tolist() == ["ryf", "bac"]


def test_plan_rejects_unregistered_station():
    df = pd.DataFrame(
        {"station_id": ["nope"], "param": "ec", "subloc": "default", "priority": "critical"}
    )
    with pytest.raises(ValueError, match="not in the station registry"):
        pcs.resolve_download_plan(df, registry=REGISTRY)


def test_plan_rejects_agency_without_sequence():
    df = pd.DataFrame(
        {"station_id": ["zzz"], "param": "ec", "subloc": "default", "priority": "critical"}
    )
    with pytest.raises(ValueError, match="No download sequence"):
        pcs.resolve_download_plan(df, registry=REGISTRY)


@pytest.mark.integration
def test_cdec_request_keeps_registry_agency_id_for_ncro_backup():
    rows = pd.DataFrame({"station_id": ["bac"], "param": ["ec"], "subloc": ["default"]})
    request = pcs.build_source_request(rows, "cdec")
    reg = dstore_config.repo_registry("formatted").set_index("station_id").loc["bac"]
    # One row per cdec sensor code that maps to the parameter.
    assert set(request.agency_id) == {str(reg["agency_id"])}
    assert set(request.src_site_id) == {str(reg["cdec_id"])}


def test_run_downloader_dispatches_by_source(monkeypatch):
    calls = []
    for name, source in [
        ("nwis_download", "usgs"),
        ("cdec_download", "cdec"),
        ("des_download", "des"),
        ("ncro_download", "ncro"),
    ]:
        monkeypatch.setattr(
            pcs, name,
            lambda request, dest, start, end, param, overwrite, s=source, **kw: calls.append(s),
        )
        pcs._run_downloader(source, None, "d", START, True)
    assert calls == ["usgs", "cdec", "des", "ncro"]
    with pytest.raises(ValueError, match="Unknown source"):
        pcs._run_downloader("nope", None, "d", START, True)


def test_nwis_runs_with_one_worker_and_others_keep_their_default(monkeypatch):
    seen = {}
    monkeypatch.setattr(pcs, "nwis_download", lambda *a, **kw: seen.update(nwis=kw))
    monkeypatch.setattr(pcs, "cdec_download", lambda *a, **kw: seen.update(cdec=kw))
    pcs._run_downloader("usgs", None, "d", START, True)
    pcs._run_downloader("cdec", None, "d", START, True)
    assert seen["nwis"]["max_workers"] == 1
    assert "max_workers" not in seen["cdec"]


def test_critical_series_are_requested_first():
    rows = pd.DataFrame(
        {
            "station_id": ["a", "b", "c"],
            "param": "ec",
            "subloc": "default",
            "priority": ["important", "critical", "important"],
        }
    )
    request = rows[["station_id", "param", "subloc"]]
    assert pcs._critical_first(request, rows).station_id.tolist() == ["b", "a", "c"]


def _series_request(n):
    return pd.DataFrame(
        {"station_id": [f"s{i}" for i in range(n)], "param": "ec", "subloc": "default"}
    )


def test_nwis_batches_stop_after_consecutive_refusals(monkeypatch):
    batches = []

    def refuse(source, request, dest, start, overwrite):
        batches.append(len(request))
        return [{"found": False, "reason": "request_failed"}]

    monkeypatch.setattr(pcs, "_run_downloader", refuse)
    request = _series_request(40)
    failed = pcs._download_nwis_batched(request, "d", START, True)
    assert batches == [pcs.NWIS_BATCH_SERIES] * pcs.NWIS_MAX_FAILED_BATCHES
    skipped = request.iloc[pcs.NWIS_BATCH_SERIES * pcs.NWIS_MAX_FAILED_BATCHES :]
    assert set(pcs._series_keys(skipped)) <= failed


def test_nwis_failure_needs_a_failed_request_and_no_code_found():
    keys = [("a", "default", "ec"), ("b", "default", "ec"), ("c", "default", "ec")]
    results = [
        {"station": "a", "paramname": "ec", "found": False, "reason": "request_failed"},
        {"station": "a", "paramname": "ec", "found": True, "reason": "success"},
        {"station": "b", "paramname": "ec", "found": False, "reason": "request_failed"},
        {"station": "c", "paramname": "ec", "found": False, "reason": "no_data"},
    ]
    assert pcs._nwis_failed_keys(keys, results) == {("b", "default", "ec")}


def test_ncro_failures_mark_every_row_of_the_station():
    group = pd.DataFrame(
        {"station_id": ["bac", "bac", "orm"], "param": ["ec", "temp", "ec"], "subloc": "default"}
    )
    failures = [("bac", "B95250", "trace", "ReadTimeout")]
    assert pcs._ncro_failed_keys(group, failures) == {
        ("bac", "default", "ec"),
        ("bac", "default", "temp"),
    }


def test_nwis_batches_continue_when_some_answer(monkeypatch):
    calls = []

    def alternate(source, request, dest, start, overwrite):
        calls.append(1)
        if len(calls) % 2:
            return [{"found": False, "reason": "request_failed"}]
        return [{"found": True}]

    monkeypatch.setattr(pcs, "_run_downloader", alternate)
    pcs._download_nwis_batched(_series_request(40), "d", START, True)
    assert len(calls) == 5


# ---------------------------------------------------------------------
# Completeness and failure policy
# ---------------------------------------------------------------------
def test_check_counts_backup_source_and_flags_stale(tmp_path):
    _write_raw(tmp_path, "cdec_bac_B95250_ec_2026_9999.csv")
    _write_raw(tmp_path, "usgs_fpt_11447650_ec_2026_9999.csv", last="2026-01-03")
    df = pd.DataFrame(
        {
            "station_id": ["bac", "fpt", "ryf"],
            "param": "ec",
            "subloc": "default",
            "priority": "critical",
        }
    )
    missing = pcs.check_core_series(df, str(tmp_path), pd.Timestamp("2026-01-04"))
    assert missing.station_id.tolist() == ["fpt", "ryf"]


def test_check_requires_enough_valid_values(tmp_path):
    idx = pd.date_range("2026-01-02", periods=10, freq="h")
    df = pd.DataFrame({"value": np.arange(10.0)}, index=idx)
    df.index.name = "datetime"
    write_ts_csv(df, tmp_path / "usgs_fpt_11447650_ec_2026_9999.csv", metadata=META, chunk_years=False)
    manifest = pd.DataFrame(
        {"station_id": ["fpt"], "param": "ec", "subloc": "default", "priority": "critical"}
    )
    assert len(pcs.check_core_series(manifest, str(tmp_path), START)) == 1
    assert pcs.check_core_series(manifest, str(tmp_path), START, min_valid=10).empty


def test_assess_reports_coverage_and_gaps_including_the_ends(tmp_path):
    idx = pd.date_range("2026-01-02", "2026-01-08", freq="h", inclusive="left")
    values = pd.Series(1.0, index=idx)
    values.loc["2026-01-04":"2026-01-05"] = np.nan
    df = values.to_frame("value")
    df.index.name = "datetime"
    write_ts_csv(df, tmp_path / "usgs_fpt_11447650_ec_2026_9999.csv", metadata=META, chunk_years=False)
    manifest = pd.DataFrame(
        {"station_id": ["fpt", "ryf"], "param": "ec", "subloc": "default", "priority": "critical"}
    )
    end = pd.Timestamp("2026-01-10")
    report = pcs.assess_core_series(manifest, str(tmp_path), START, end)

    fpt, ryf = report.iloc[0], report.iloc[1]
    expected = 9 * 24 + 1
    assert fpt.n_valid == 6 * 24 - 2 * 24
    assert fpt.coverage == pytest.approx(fpt.n_valid / expected)
    assert fpt.gaps == [
        (pd.Timestamp("2026-01-03 23:00"), pd.Timestamp("2026-01-06 00:00")),
        (pd.Timestamp("2026-01-07 23:00"), end),
    ]
    assert fpt.longest_gap == pd.Timedelta("2D1h")
    assert ryf.n_valid == 0 and ryf.coverage == 0.0
    assert ryf.gaps == [(START, end)]


@pytest.fixture
def core_run(tmp_path, monkeypatch):
    """Run populate_core_series with fake downloads writing the given raw files."""
    orig = pcs.resolve_download_plan
    monkeypatch.setattr(pcs, "resolve_download_plan", lambda df: orig(df, registry=REGISTRY))
    monkeypatch.setattr(pcs, "rationalize_time_partitions", lambda *a, **k: None)
    dest = tmp_path / "raw"
    dest.mkdir()
    monkeypatch.chdir(tmp_path)  # revise_filename_syear_eyear may create ./quarantine

    def run(files_by_source, manifest_text, failing=(), downloader=None, **kwargs):
        def fake_download(source, rows, dest_, start, overwrite):
            if source in failing:
                raise RuntimeError(f"{source} down")
            for name in files_by_source.get(source, []):
                _write_raw(dest, name)

        monkeypatch.setattr(pcs, "_download_source", downloader or fake_download)
        manifest = _manifest(tmp_path, manifest_text)
        return pcs.populate_core_series(manifest, str(dest), start=START, **kwargs)

    run.dest = dest
    run.tmp_path = tmp_path
    return run


MANIFEST = (
    "station_id,param,subloc,priority\n"
    "fpt,ec,default,critical\n"
    "ryf,ec,default,important\n"
)


def _statuses(report):
    return dict(zip(report.station_id, report.status))


def test_complete_run_reports_ok(core_run):
    report = core_run(
        {"usgs": ["usgs_fpt_11447650_ec_2026_9999.csv"], "cdec": ["cdec_ryf_ryf_ec_2026_9999.csv"]},
        MANIFEST,
    )
    assert _statuses(report) == {"fpt": "ok", "ryf": "ok"}


def test_failed_critical_query_raises(core_run):
    with pytest.raises(RuntimeError, match="query failed for .*fpt@default/ec"):
        core_run({"cdec": ["cdec_ryf_ryf_ec_2026_9999.csv"]}, MANIFEST, failing=("usgs",))


def test_critical_row_without_data_warns_but_does_not_fail(core_run):
    report = core_run({"cdec": ["cdec_ryf_ryf_ec_2026_9999.csv"]}, MANIFEST)
    assert _statuses(report) == {"fpt": "no_data", "ryf": "ok"}


def test_low_coverage_warns_but_does_not_fail(core_run, caplog):
    manifest = "station_id,param,subloc,priority\nfpt,ec,default,critical\n"
    with caplog.at_level(logging.WARNING, logger=pcs.logger.name):
        report = core_run({"usgs": ["usgs_fpt_11447650_ec_2026_9999.csv"]}, manifest)
    assert report.status.tolist() == ["ok"]
    assert report.coverage.iloc[0] < pcs.MIN_COVERAGE
    assert "Low coverage for fpt@default/ec" in caplog.text
    assert "Gap report (1 series)" in caplog.text


def test_failed_important_query_is_logged_not_fatal(core_run):
    report = core_run(
        {"usgs": ["usgs_fpt_11447650_ec_2026_9999.csv"]}, MANIFEST, failing=("cdec",)
    )
    assert _statuses(report) == {"fpt": "ok", "ryf": "failed"}


def test_fail_on_any_raises_for_important(core_run):
    with pytest.raises(RuntimeError, match="ryf@default/ec"):
        core_run(
            {"usgs": ["usgs_fpt_11447650_ec_2026_9999.csv"]},
            MANIFEST,
            failing=("cdec",),
            fail_on="any",
        )


def test_invalid_arguments(tmp_path):
    with pytest.raises(ValueError, match="fail_on"):
        pcs.populate_core_series("m", str(tmp_path), fail_on="some")
    with pytest.raises(ValueError, match="retries"):
        pcs.populate_core_series("m", str(tmp_path), retries=-1)
    with pytest.raises(ValueError, match="min_coverage"):
        pcs.populate_core_series("m", str(tmp_path), min_coverage=1.5)
    with pytest.raises(ValueError, match="does not exist"):
        pcs.populate_core_series("m", str(tmp_path / "absent"))
    with pytest.raises(ValueError, match="at most one of start"):
        pcs.populate_core_series(
            "m", str(tmp_path), start=pd.Timestamp("2026-01-01"), lookback_days=5
        )


def test_usgs_rows_are_retried_until_they_arrive(core_run):
    calls = []

    def flaky(source, rows, dest, start, overwrite):
        calls.append(source)
        if calls.count("usgs") == 1:
            raise RuntimeError("NWIS refused")
        _write_raw(core_run.dest, "usgs_fpt_11447650_ec_2026_9999.csv")

    manifest = "station_id,param,subloc,priority\nfpt,ec,default,critical\n"
    report = core_run({}, manifest, downloader=flaky, retries=2)
    assert report.status.tolist() == ["ok"]
    assert calls == ["usgs", "usgs"]


def test_retries_are_limited_to_the_configured_count(core_run):
    calls = []
    manifest = "station_id,param,subloc,priority\nfpt,ec,default,important\n"
    core_run({}, manifest, downloader=lambda source, *a: calls.append(source), retries=3)
    assert calls == ["usgs"] * 4


def test_other_sources_are_not_retried(core_run):
    calls = []
    manifest = "station_id,param,subloc,priority\nsrh,ec,default,important\n"
    core_run({}, manifest, downloader=lambda source, *a: calls.append(source), retries=3)
    assert calls == ["des"]


def test_des_rationalize_failure_does_not_skip_the_completeness_check(core_run, monkeypatch):
    seen = {}

    def broken(*args, **kwargs):
        seen.update(kwargs)
        raise ValueError("include fname not found in pool")

    monkeypatch.setattr(pcs, "rationalize_time_partitions", broken)
    manifest = "station_id,param,subloc,priority\nsrh,ec,default,critical\n"
    report = core_run({"des": ["des_srh_70_ec_2026_2026.csv"]}, manifest)
    assert report.status.tolist() == ["ok"]
    assert seen["spec"] == "generic"


# ---------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------
def test_cli_help_needs_no_arguments():
    result = CliRunner().invoke(pcs.populate_core_series_cli, ["-h"])
    assert result.exit_code == 0
    assert "--lookback-days" in result.output


def test_cli_passes_arguments_to_work_function(tmp_path, monkeypatch):
    captured = {}
    monkeypatch.setattr(pcs, "populate_core_series", lambda **kw: captured.update(kw))
    result = CliRunner().invoke(
        pcs.populate_core_series_cli,
        [
            "m.csv", "--dest", str(tmp_path), "--start", "2026-01-01",
            "--fail-on", "any", "--logdir", str(tmp_path / "logs"), "--quiet",
        ],
    )
    assert result.exit_code == 0, result.output
    assert captured["manifest"] == "m.csv"
    assert captured["start"] == pd.Timestamp("2026-01-01")
    assert captured["fail_on"] == "any"
    assert captured["lookback_days"] is None
    assert captured["retries"] == 2
    assert captured["min_coverage"] == pcs.MIN_COVERAGE


def test_cli_logs_the_failure_to_the_log_file(tmp_path, monkeypatch):
    def boom(**kwargs):
        raise RuntimeError("no recent data for ['fpt@default/temp']")

    monkeypatch.setattr(pcs, "populate_core_series", boom)
    logdir = tmp_path / "logs"
    result = CliRunner().invoke(
        pcs.populate_core_series_cli,
        ["m.csv", "--dest", str(tmp_path), "--logdir", str(logdir), "--quiet"],
    )
    assert result.exit_code != 0
    text = next(logdir.glob("populate_core_series_*.log")).read_text()
    assert "no recent data for" in text


# ---------------------------------------------------------------------
# Network
# ---------------------------------------------------------------------
@pytest.mark.integration
def test_live_download_of_critical_stations(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    dest = tmp_path / "raw"
    dest.mkdir()
    manifest = _manifest(
        tmp_path,
        "station_id,param,subloc,priority\n"
        "srh,ec,default,critical\n"
        "bac,ec,default,important\n",
    )
    report = pcs.populate_core_series(manifest, str(dest), lookback_days=5)
    assert "failed" not in set(report.status)
