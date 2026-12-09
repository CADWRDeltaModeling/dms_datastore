"""Tests for populate_core_series: manifest, routing, completeness and failure policy."""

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
        "station_id": ["von", "ryf", "bac", "srh", "zzz"],
        "agency": ["usgs", "usbr", "dwr_ncro", "dwr_des", "noaa"],
    }
)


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
        "VON,Temp,,Critical\n"
        "# held back\n"
        "mrz,ec,upper,important\n",
    )
    df = pcs.read_core_manifest(path)
    assert df.values.tolist() == [
        ["von", "temp", "default", "critical"],
        ["mrz", "ec", "upper", "important"],
    ]


@pytest.mark.parametrize(
    "text, match",
    [
        ("station_id,param,priority\nvon,temp,critical\n", "missing required columns"),
        ("station_id,param,subloc,priority\nvon,temp,default,urgent\n", "priority"),
        (
            "station_id,param,subloc,priority\nvon,temp,default,critical\n"
            "von,temp,default,important\n",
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
            "station_id": ["von", "ryf", "bac", "srh"],
            "param": "ec",
            "subloc": "default",
            "priority": "critical",
        }
    )
    plan = pcs.resolve_download_plan(df, registry=REGISTRY)
    assert list(plan) == ["usgs", "des", "ncro", "cdec"]
    assert plan["usgs"].station_id.tolist() == ["von"]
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
            pcs, name, lambda request, dest, start, end, param, overwrite, s=source: calls.append(s)
        )
        pcs._run_downloader(source, None, "d", START, True)
    assert calls == ["usgs", "cdec", "des", "ncro"]
    with pytest.raises(ValueError, match="Unknown source"):
        pcs._run_downloader("nope", None, "d", START, True)


# ---------------------------------------------------------------------
# Completeness and failure policy
# ---------------------------------------------------------------------
def test_check_counts_backup_source_and_flags_stale(tmp_path):
    _write_raw(tmp_path, "cdec_bac_B95250_ec_2026_9999.csv")
    _write_raw(tmp_path, "usgs_von_11425500_ec_2026_9999.csv", last="2026-01-03")
    df = pd.DataFrame(
        {
            "station_id": ["bac", "von", "ryf"],
            "param": "ec",
            "subloc": "default",
            "priority": "critical",
        }
    )
    missing = pcs.check_core_series(df, str(tmp_path), pd.Timestamp("2026-01-04"))
    assert missing.station_id.tolist() == ["von", "ryf"]


@pytest.fixture
def core_run(tmp_path, monkeypatch):
    """Run populate_core_series with fake downloads writing the given raw files."""
    orig = pcs.resolve_download_plan
    monkeypatch.setattr(pcs, "resolve_download_plan", lambda df: orig(df, registry=REGISTRY))
    monkeypatch.setattr(pcs, "rationalize_time_partitions", lambda *a, **k: None)
    dest = tmp_path / "raw"
    dest.mkdir()
    monkeypatch.chdir(tmp_path)  # revise_filename_syear_eyear may create ./quarantine

    def run(files_by_source, manifest_text, failing=(), **kwargs):
        def fake_download(source, rows, dest_, start, overwrite):
            if source in failing:
                raise RuntimeError(f"{source} down")
            for name in files_by_source.get(source, []):
                _write_raw(dest, name)

        monkeypatch.setattr(pcs, "_download_source", fake_download)
        manifest = _manifest(tmp_path, manifest_text)
        return pcs.populate_core_series(manifest, str(dest), start=START, **kwargs)

    return run


MANIFEST = (
    "station_id,param,subloc,priority\n"
    "von,ec,default,critical\n"
    "ryf,ec,default,important\n"
)


def test_complete_run_returns_empty(core_run):
    missing = core_run(
        {"usgs": ["usgs_von_11425500_ec_2026_9999.csv"], "cdec": ["cdec_ryf_ryf_ec_2026_9999.csv"]},
        MANIFEST,
    )
    assert missing.empty


def test_missing_critical_raises(core_run):
    with pytest.raises(RuntimeError, match="von@default/ec"):
        core_run({"cdec": ["cdec_ryf_ryf_ec_2026_9999.csv"]}, MANIFEST)


def test_missing_important_is_logged_not_fatal(core_run):
    missing = core_run({"usgs": ["usgs_von_11425500_ec_2026_9999.csv"]}, MANIFEST)
    assert missing.station_id.tolist() == ["ryf"]


def test_fail_on_any_raises_for_important(core_run):
    with pytest.raises(RuntimeError, match="ryf@default/ec"):
        core_run(
            {"usgs": ["usgs_von_11425500_ec_2026_9999.csv"]}, MANIFEST, fail_on="any"
        )


def test_failed_source_does_not_stop_other_sources(core_run):
    missing = core_run(
        {"usgs": ["usgs_von_11425500_ec_2026_9999.csv"]}, MANIFEST, failing=("cdec",)
    )
    assert missing.station_id.tolist() == ["ryf"]


def test_invalid_arguments(tmp_path):
    with pytest.raises(ValueError, match="fail_on"):
        pcs.populate_core_series("m", str(tmp_path), fail_on="some")
    with pytest.raises(ValueError, match="does not exist"):
        pcs.populate_core_series("m", str(tmp_path / "absent"))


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
    assert captured["lookback_days"] == 7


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
        "von,temp,default,critical\n"
        "srh,ec,default,critical\n"
        "bac,ec,default,important\n",
    )
    missing = pcs.populate_core_series(manifest, str(dest), lookback_days=2)
    assert "von" not in set(missing.station_id)
