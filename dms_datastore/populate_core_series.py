#!/usr/bin/env python
# -*- coding: utf-8 -*-

"""
Populate core time series from a manifest.

Core series are the stations and parameters needed frequently (every few hours)
for boundary conditions, nudging and other analyses. This command downloads them,
by default from Jan 1 of the current year, into a raw directory using the
agency-specific downloaders chosen from the station registry. It does not reformat.

Workflow:
    populate_core_series -> core raw -> reformat -> core formatted
        -> update_repo -> auto_screen -> update_flagged_data -> screened

The core directories live in ``repo_staging_auto/core``, apart from the bulk
``repo_staging_auto/continuous`` tree.
"""

import glob
import logging
import os
from pathlib import Path

import click
import pandas as pd

from dms_datastore import dstore_config
from dms_datastore.download_cdec import cdec_download
from dms_datastore.download_des import des_download
from dms_datastore.download_ncro import mapping_df as ncro_mapping_df
from dms_datastore.download_ncro import ncro_download
from dms_datastore.download_nwis import nwis_download
from dms_datastore.filename import interpret_fname
from dms_datastore.logging_config import configure_logging, resolve_loglevel
from dms_datastore.populate_repo import (
    _apply_source_availability,
    _load_source_availability,
    revise_filename_syear_eyear,
)
from dms_datastore.process_station_variable import (
    attach_agency_id,
    attach_src_var_id,
    normalize_station_request,
)
from dms_datastore.rationalize_time_partitions import rationalize_time_partitions
from dms_datastore.read_ts import read_ts

logger = logging.getLogger(__name__)

REQUIRED_COLUMNS = ["station_id", "param", "subloc", "priority"]
PRIORITIES = ("critical", "important")
FAIL_ON_CHOICES = ("critical", "any")

# Registry agency -> ordered download sources. The first is primary and later
# ones are backups (cdec backs up ncro realtime).
AGENCY_SOURCES = {
    "usgs": ("usgs",),
    "usbr": ("cdec",),
    "dwr": ("cdec",),
    "dwr_om": ("cdec",),
    "usace": ("cdec",),
    "dwr_des": ("des",),
    "dwr_ncro": ("ncro", "cdec"),
}

# Fixed processing order; cdec is last so it can carry the ncro backup requests.
SOURCE_ORDER = ("usgs", "des", "ncro", "cdec")

# NWIS drops connections from the agent when requests arrive in a burst, so it runs
# serially in small batches and gives up after consecutive batches get nothing.
NWIS_MAX_WORKERS = 1
NWIS_BATCH_SERIES = 8
NWIS_MAX_FAILED_BATCHES = 2

# Sources whose failures are usually transient and worth another pass.
RETRY_SOURCES = ("usgs",)

# Same threshold reformat applies; fewer valid values and the file is dropped.
MIN_VALID_VALUES = 15

# Defaults for the warning-only coverage and gap report.
MIN_COVERAGE = 0.5
GAP_THRESHOLD = "1D"

# Source name used in variable_mappings.csv.
_MAPPING_SOURCE = {"usgs": "usgs", "cdec": "cdec", "des": "dwr_des", "ncro": "ncro"}


# ---------------------------------------------------------------------
# Manifest handling
# ---------------------------------------------------------------------
def read_core_manifest(manifest):
    """
    Read and validate the core data manifest.

    Parameters
    ----------
    manifest : str
        Path to the manifest CSV or a label resolvable by
        ``dstore_config.config_file``.

    Returns
    -------
    pandas.DataFrame
        Columns ``station_id``, ``param``, ``subloc`` and ``priority``, lower case.

    Raises
    ------
    ValueError
        If columns are missing, a priority is not recognized, or rows are duplicated.
    """
    manifest_path = (
        manifest if os.path.exists(manifest) else dstore_config.config_file(manifest)
    )
    df = pd.read_csv(manifest_path, comment="#", dtype=str)

    missing = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"Manifest missing required columns: {missing}")

    df = df[REQUIRED_COLUMNS].copy()
    df["subloc"] = df["subloc"].fillna("default")
    for col in REQUIRED_COLUMNS:
        df[col] = df[col].astype(str).str.strip().str.lower()
    df.loc[df["subloc"].isin(["", "nan", "none"]), "subloc"] = "default"

    bad = df.loc[~df["priority"].isin(PRIORITIES)]
    if not bad.empty:
        raise ValueError(f"Unsupported priority in manifest (use {PRIORITIES}):\n{bad}")

    dup = df.duplicated(subset=["station_id", "param", "subloc"], keep=False)
    if dup.any():
        raise ValueError(f"Duplicate station/param/subloc rows in manifest:\n{df[dup]}")

    return df.reset_index(drop=True)


def resolve_download_plan(df, registry=None):
    """
    Group manifest rows by download source using the registry agency.

    Parameters
    ----------
    df : pandas.DataFrame
        Validated manifest from `read_core_manifest`.
    registry : pandas.DataFrame, optional
        Frame with ``station_id`` and ``agency`` columns. Defaults to the
        ``formatted`` repo registry.

    Returns
    -------
    dict
        Maps source name (``usgs``, ``des``, ``ncro``, ``cdec``) to the manifest
        rows requested from it, in `SOURCE_ORDER`. A row appears under every source in
        its agency's sequence, so ncro rows are also requested from cdec.

    Raises
    ------
    ValueError
        If a station is not in the registry or its agency has no download sequence.
    """
    if registry is None:
        registry = dstore_config.repo_registry("formatted")
    agency = registry.set_index("station_id")["agency"].astype(str).str.lower()

    unregistered = sorted(set(df["station_id"]) - set(agency.index))
    if unregistered:
        raise ValueError(f"Stations not in the station registry: {unregistered}")

    rows = df.copy()
    rows["agency"] = rows["station_id"].map(agency)
    unsupported = sorted(set(rows["agency"]) - set(AGENCY_SOURCES))
    if unsupported:
        raise ValueError(
            f"No download sequence for registry agencies {unsupported}; "
            f"supported: {sorted(AGENCY_SOURCES)}"
        )

    plan = {}
    for source in SOURCE_ORDER:
        wanted = rows["agency"].map(lambda a: source in AGENCY_SOURCES[a])
        if wanted.any():
            plan[source] = rows.loc[wanted].reset_index(drop=True)
    return plan


# ---------------------------------------------------------------------
# Download
# ---------------------------------------------------------------------
def build_source_request(rows, source):
    """
    Build the downloader request table for one source.

    Parameters
    ----------
    rows : pandas.DataFrame
        Manifest rows for the source.
    source : str
        One of ``usgs``, ``des``, ``ncro``, ``cdec``.

    Returns
    -------
    pandas.DataFrame
        Request with ``station_id``, ``param``, ``subloc``, ``agency_id``,
        ``src_site_id`` and ``src_var_id``.

    Notes
    -----
    The cdec request keeps the registry ``agency_id`` (not the cdec id) in the
    filename so ncro backup files name the same series as the ncro files. Rows
    without a ``cdec_id`` are dropped with a warning.
    """
    request = normalize_station_request(
        stationframe=rows[["station_id", "param", "subloc"]],
        default_subloc="default",
    )
    request = attach_agency_id(
        request,
        repo_name="formatted",
        agency_id_col="agency_id",
        src_site_id_col="cdec_id" if source == "cdec" else None,
        on_missing="drop" if source == "cdec" else "raise",
    )
    mapping = (
        ncro_mapping_df
        if source == "ncro"
        else dstore_config.config_file("variable_mappings")
    )
    return attach_src_var_id(request, mapping, source=_MAPPING_SOURCE[source])


def _run_downloader(source, request, dest, start, overwrite):
    if source == "usgs":
        return nwis_download(
            request, dest, start, None, param=None, overwrite=overwrite,
            max_workers=NWIS_MAX_WORKERS,
        )
    if source == "cdec":
        return cdec_download(request, dest, start, None, param=None, overwrite=overwrite)
    if source == "des":
        return des_download(request, dest, start, None, param=None, overwrite=overwrite)
    if source == "ncro":
        return ncro_download(request, dest, start, None, param=None, overwrite=overwrite)
    raise ValueError(f"Unknown source: {source}")


def _critical_first(request, rows):
    """Order request rows so critical series are asked for before important ones."""
    priority = rows[["station_id", "param", "subloc", "priority"]]
    ranked = request.merge(priority, on=["station_id", "param", "subloc"], how="left")
    ranked["_rank"] = (ranked["priority"] != "critical").astype(int)
    return ranked.sort_values("_rank", kind="stable").drop(columns=["_rank"])


def _series_keys(frame):
    """(station_id, subloc, param) keys, the identity used for manifest rows."""
    return list(zip(frame["station_id"], frame["subloc"], frame["param"]))


def _nwis_failed_keys(batch_keys, results):
    """Keys in the batch whose NWIS query failed and that no parameter code supplied."""
    failed = set()
    for key in batch_keys:
        station, _, param = key
        mine = [
            r for r in results
            if r and r.get("station") == station and r.get("paramname") == param
        ]
        if any(r.get("found") for r in mine):
            continue
        if any(r.get("reason") == "request_failed" for r in mine):
            failed.add(key)
    return failed


def _download_nwis_batched(request, dest, start, overwrite):
    """
    Run NWIS requests in batches of series, stopping once NWIS stops answering.

    Returns
    -------
    set of tuple
        (station_id, subloc, param) keys whose query failed, including every series
        skipped after NWIS stopped answering.
    """
    keys = _series_keys(request)
    unique = list(dict.fromkeys(keys))
    failed = set()
    failed_batches = 0
    for i in range(0, len(unique), NWIS_BATCH_SERIES):
        batch_keys = unique[i : i + NWIS_BATCH_SERIES]
        batch = set(batch_keys)
        batch_rows = request.loc[[k in batch for k in keys]]
        results = _run_downloader("usgs", batch_rows, dest, start, overwrite) or []
        failed |= _nwis_failed_keys(batch_keys, results)
        answered = any(r and r.get("found") for r in results)
        refused = any(r and r.get("reason") == "request_failed" for r in results)
        failed_batches = failed_batches + 1 if refused and not answered else 0
        if failed_batches >= NWIS_MAX_FAILED_BATCHES:
            skipped = unique[i + NWIS_BATCH_SERIES :]
            logger.error(
                "NWIS not answering after %d consecutive batches; skipping %d more series",
                failed_batches,
                len(skipped),
            )
            failed |= set(skipped)
            break
    return failed


def _ncro_failed_keys(group, failures):
    """Keys for stations with a failed NCRO trace; NCRO reports failures by station only."""
    stations = {f[0] for f in failures or () if isinstance(f, tuple) and len(f) == 4}
    return {k for k in _series_keys(group) if k[0] in stations}


def _download_source(source, rows, dest, start, overwrite):
    """
    Download one source's rows.

    Returns
    -------
    set of tuple
        (station_id, subloc, param) keys whose query is known to have failed. CDEC
        and DES do not separate a failed query from an absence of data, so they
        never report failures here.
    """
    request = build_source_request(rows, source)
    if request.empty:
        logger.warning("No %s requests remain after registry resolution", source)
        return set()
    if source == "usgs":
        request = _critical_first(request, rows)
    availability = _load_source_availability(
        dstore_config.config_file("source_availability")
    )
    failed = set()
    for effective_start, group in _apply_source_availability(
        request, source, start, None, availability
    ):
        logger.info(
            "Dispatching %d rows to %s from %s", len(group), source, effective_start
        )
        if source == "usgs":
            failed |= _download_nwis_batched(group, dest, effective_start, overwrite)
        elif source == "ncro":
            failures = _run_downloader(source, group, dest, effective_start, overwrite)
            failed |= _ncro_failed_keys(group, failures)
        else:
            _run_downloader(source, group, dest, effective_start, overwrite)
    return failed


# ---------------------------------------------------------------------
# Completeness
# ---------------------------------------------------------------------
def check_core_series(df, dest, start, min_valid=MIN_VALID_VALUES):
    """
    Find manifest rows without a usable raw file on or after ``start``.

    Downloaders log and swallow per-station failures, so completeness must be
    checked from the files actually written.

    Parameters
    ----------
    df : pandas.DataFrame
        Validated manifest.
    dest : str
        Raw directory that was populated.
    start : pandas.Timestamp
        Earliest time that counts.
    min_valid : int, default 15
        Valid values a single file needs on or after ``start``; the threshold
        ``reformat`` applies, so a row that passes is not dropped later.

    Returns
    -------
    pandas.DataFrame
        Manifest rows without a file (from any source) meeting ``min_valid``.
    """
    valid = _valid_values_by_file(dest, start)
    usable = {key for key, series in valid if len(series) >= min_valid}
    return df.loc[[k not in usable for k in _series_keys(df)]].reset_index(drop=True)


def _valid_values_by_file(dest, start):
    """(key, valid series on or after ``start``) for each readable raw file in ``dest``."""
    out = []
    for fname in sorted(glob.glob(os.path.join(dest, "*.csv"))):
        meta = interpret_fname(os.path.basename(fname), repo="raw")
        key = (meta["station_id"], meta.get("subloc") or "default", meta["param"])
        try:
            ts = read_ts(fname, force_regular=False)
        except Exception:
            logger.exception("Unable to read %s while checking completeness", fname)
            continue
        col = ts.iloc[:, 0]
        out.append((key, col.loc[ts.index >= start].dropna()))
    return out


def _gaps(times, start, end, threshold):
    """Intervals longer than ``threshold`` between ``start``, each time in ``times``, and ``end``."""
    bounds = [start, *times, end]
    return [
        (left, right)
        for left, right in zip(bounds[:-1], bounds[1:])
        if right - left > threshold
    ]


def _coverage(series, start, end):
    """Fraction of the values expected from ``start`` to ``end`` at the median spacing."""
    if len(series) < 2:
        return 0.0
    interval = pd.Series(series.index).diff().median()
    expected = int((end - start) / interval) + 1
    return min(len(series) / expected, 1.0)


def assess_core_series(df, dest, start, end, gap_threshold=GAP_THRESHOLD):
    """
    Measure coverage and gaps of each manifest row's raw data.

    Where several files supply a row (for example ncro and its cdec backup), the
    file with the most valid values is assessed.

    Parameters
    ----------
    df : pandas.DataFrame
        Validated manifest.
    dest : str
        Raw directory that was populated.
    start, end : pandas.Timestamp
        Window assessed. Leading and trailing stretches without data count as gaps.
    gap_threshold : str or pandas.Timedelta, default "1D"
        Shortest interval without valid values that is reported as a gap.

    Returns
    -------
    pandas.DataFrame
        ``df`` plus ``n_valid``, ``coverage`` (0 to 1; values found over values
        expected at the file's median spacing), ``longest_gap`` and ``gaps`` (list of
        ``(start, end)`` tuples).
    """
    threshold = pd.Timedelta(gap_threshold)
    best = {}
    for key, series in _valid_values_by_file(dest, start):
        if key not in best or len(series) > len(best[key]):
            best[key] = series

    empty = pd.Series(dtype=float, index=pd.DatetimeIndex([]))
    rows = []
    for key in _series_keys(df):
        series = best.get(key, empty)
        gaps = _gaps(list(series.index), start, end, threshold)
        rows.append(
            {
                "n_valid": len(series),
                "coverage": _coverage(series, start, end),
                "longest_gap": max((r - l for l, r in gaps), default=pd.Timedelta(0)),
                "gaps": gaps,
            }
        )
    return pd.concat([df.reset_index(drop=True), pd.DataFrame(rows)], axis=1)


def _guarded_download(source, rows, dest, start, overwrite):
    """Download one source; a source that raises marks all its rows as failed."""
    try:
        return set(_download_source(source, rows, dest, start, overwrite) or ())
    except Exception:
        # Remaining sources still run.
        logger.exception("Download from %s failed", source)
        return set(_series_keys(rows))


def _retry_missing(df, missing, failed, dest, start, overwrite, retries):
    """
    Re-request rows still missing from the sources in `RETRY_SOURCES`.

    Returns the updated failed keys; a retried row's failure is replaced by the
    outcome of its latest attempt.
    """
    for attempt in range(1, retries + 1):
        if missing.empty:
            break
        retry_plan = resolve_download_plan(missing)
        retry_sources = [s for s in RETRY_SOURCES if s in retry_plan]
        if not retry_sources:
            break
        logger.info("Retry %d of %d for %d rows", attempt, retries, len(missing))
        for source in retry_sources:
            rows = retry_plan[source]
            failed = (failed - set(_series_keys(rows))) | _guarded_download(
                source, rows, dest, start, overwrite
            )
        missing = check_core_series(df, dest, start)
    return failed


# ---------------------------------------------------------------------
# Main logic
# ---------------------------------------------------------------------
def populate_core_series(
    manifest,
    dest,
    start=None,
    lookback_days=None,
    overwrite=True,
    fail_on="critical",
    retries=2,
    min_coverage=MIN_COVERAGE,
    gap_threshold=GAP_THRESHOLD,
):
    """
    Populate core raw series from the manifest.

    Steps: validate the manifest; resolve each station's download sources from
    the registry (ncro rows also go to cdec as backup); download, with NWIS run
    serially, critical series first; retry rows NWIS did not supply; rationalize
    DES instrument files; clip filenames to the data extent; report each row's
    status, coverage and gaps.

    Only a failed query fails the run. A station that was queried successfully but
    has little or no data since ``start`` is reported as a warning: gaps in the
    record are real, not a bad grab.

    Parameters
    ----------
    manifest : str
        Path or label of the manifest CSV.
    dest : str
        Existing raw directory.
    start : pandas.Timestamp, optional
        Download start. Mutually exclusive with ``lookback_days``. When both
        are None (the default and recommended usage) the start is Jan 1 of
        the current year.
    lookback_days : int, optional
        Start the download this many days before today at 00:00. Mutually
        exclusive with ``start``.

        .. warning::
           A ``start`` or ``lookback_days`` later than Jan 1 leaves a gap at the
           beginning of the year in the raw files. In settings where downstream
           steps replace whole annual shards, good repository data for that gap
           may be overwritten with NaN. Use the default unless you know the
           downstream handling tolerates a partial year.
    overwrite : bool, default True
        Replace existing files so recent revisions are picked up.
    fail_on : {"critical", "any"}
        Rows whose failed query raises. Other failed rows are logged and the run
        continues.
    retries : int, default 2
        Extra passes over rows still missing from NWIS.
    min_coverage : float, default 0.5
        Rows whose coverage since ``start`` is below this fraction are warned
        about. Never fails the run.
    gap_threshold : str or pandas.Timedelta, default "1D"
        Shortest interval without valid values listed in the gap report.

    Returns
    -------
    pandas.DataFrame
        One row per manifest row: the manifest columns plus ``status``,
        ``n_valid``, ``coverage``, ``longest_gap`` and ``gaps`` (see
        `assess_core_series`). ``status`` is ``ok`` (usable file), ``failed``
        (no usable file and a query for it failed) or ``no_data`` (no usable file
        and no failure reported).

    Raises
    ------
    ValueError
        For a bad ``dest``, ``fail_on``, ``retries``, ``min_coverage`` or manifest,
        or if both ``start`` and ``lookback_days`` are given.
    RuntimeError
        If rows selected by ``fail_on`` have status ``failed``.

    Notes
    -----
    A query failure is detected only where the downloader reports one: NWIS
    (including series skipped after NWIS stops answering), NCRO (by station), and
    any source that raises. CDEC and DES do not separate a failed query from an
    absence of data, so their missing rows are reported as ``no_data``.
    """
    if fail_on not in FAIL_ON_CHOICES:
        raise ValueError(f"fail_on must be one of {FAIL_ON_CHOICES}, got {fail_on!r}")
    if retries < 0:
        raise ValueError(f"retries must be >= 0, got {retries}")
    if not 0.0 <= min_coverage <= 1.0:
        raise ValueError(f"min_coverage must be between 0 and 1, got {min_coverage}")
    if not os.path.exists(dest):
        raise ValueError(f"Destination directory does not exist: {dest}")
    if start is not None and lookback_days is not None:
        raise ValueError(
            f"Give at most one of start ({start}) and lookback_days ({lookback_days}); "
            "leave both unset to start at Jan 1 of the current year."
        )

    if start is not None:
        start = pd.Timestamp(start)
    elif lookback_days is not None:
        start = pd.Timestamp.now().normalize() - pd.Timedelta(days=lookback_days)
    else:
        start = pd.Timestamp(year=pd.Timestamp.now().year, month=1, day=1)

    df = read_core_manifest(manifest)
    logger.info("Loaded manifest with %d rows; start %s", len(df), start)

    plan = resolve_download_plan(df)
    failed = set()
    for source, rows in plan.items():
        failed |= _guarded_download(source, rows, dest, start, overwrite)

    missing = check_core_series(df, dest, start)
    failed = _retry_missing(df, missing, failed, dest, start, overwrite, retries)

    if "des" in plan and glob.glob(os.path.join(dest, "des*_*.csv")):
        try:
            # A short window does not contain the files the explicit des rules name.
            rationalize_time_partitions(
                "des*_*.csv",
                spec="generic",
                root_dir=dest,
                dry_run=False,
                warn_on_remaining_overlap=True,
            )
        except Exception:
            logger.exception("DES rationalize failed; DES files left as downloaded")

    logger.info("Revising filenames based on actual data extent")
    revise_filename_syear_eyear(os.path.join(dest, "*.csv"))

    missing = set(_series_keys(check_core_series(df, dest, start)))
    report = assess_core_series(df, dest, start, pd.Timestamp.now(), gap_threshold)
    report.insert(
        len(df.columns),
        "status",
        [
            "ok" if k not in missing else "failed" if k in failed else "no_data"
            for k in _series_keys(df)
        ],
    )
    _log_report(report, start, min_coverage)

    bad = report.loc[report["status"] == "failed"]
    fatal = bad if fail_on == "any" else bad.loc[bad["priority"] == "critical"]
    if not fatal.empty:
        names = [f"{r.station_id}@{r.subloc}/{r.param}" for r in fatal.itertuples()]
        raise RuntimeError(f"populate_core_series: query failed for {names}")

    logger.info(
        "populate_core_series complete; %d failed, %d without data",
        len(bad),
        int((report["status"] == "no_data").sum()),
    )
    return report


def _log_report(report, start, min_coverage):
    """Log failed rows, the coverage warnings and the gap report."""
    for row in report.itertuples():
        name = f"{row.station_id}@{row.subloc}/{row.param} ({row.priority})"
        if row.status == "failed":
            logger.log(
                logging.ERROR if row.priority == "critical" else logging.WARNING,
                "Query failed for %s",
                name,
            )
        elif row.coverage < min_coverage:
            logger.warning(
                "Low coverage for %s: %.0f%% since %s (%d values; status %s)",
                name,
                100 * row.coverage,
                start,
                row.n_valid,
                row.status,
            )
    gappy = report.loc[report["gaps"].map(len) > 0]
    if gappy.empty:
        return
    lines = [
        f"  {r.station_id}@{r.subloc}/{r.param}: "
        + ", ".join(f"{left} to {right}" for left, right in r.gaps)
        for r in gappy.itertuples()
    ]
    logger.warning("Gap report (%d series):\n%s", len(gappy), "\n".join(lines))


# ---------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------
@click.command()
@click.argument("manifest", default="core_data_manifest")
@click.option("--dest", required=True, help="Existing directory where raw files will be stored.")
@click.option(
    "--start",
    default=None,
    help="Start date (YYYY-MM-DD). Not allowed with --lookback-days. "
    "Default (recommended) is Jan 1 of the current year; a later start can "
    "leave a gap that downstream steps overwrite with NaN.",
)
@click.option(
    "--lookback-days",
    default=None,
    type=int,
    help="Days before today to start the download. Not allowed with --start. "
    "Same gap caution as --start.",
)
@click.option(
    "--fail-on",
    type=click.Choice(FAIL_ON_CHOICES),
    default="critical",
    show_default=True,
    help="Rows whose failed query fails the run; the rest are logged.",
)
@click.option(
    "--retries",
    default=2,
    type=int,
    show_default=True,
    help="Extra passes over rows still missing from NWIS.",
)
@click.option(
    "--min-coverage",
    default=MIN_COVERAGE,
    type=click.FloatRange(0.0, 1.0),
    show_default=True,
    help="Warn (never fail) for rows with a smaller fraction of expected values since start.",
)
@click.option("--logdir", type=click.Path(path_type=Path), default="logs")
@click.option("--debug", is_flag=True)
@click.option("--quiet", is_flag=True)
@click.help_option("-h", "--help")
def populate_core_series_cli(
    manifest, dest, start, lookback_days, fail_on, retries, min_coverage, logdir,
    debug, quiet,
):
    """Populate core raw time series from MANIFEST (path or label)."""
    level, console = resolve_loglevel(debug=debug, quiet=quiet)
    configure_logging(
        package_name="dms_datastore",
        level=level,
        console=console,
        logdir=logdir,
        logfile_prefix="populate_core_series",
    )
    try:
        populate_core_series(
            manifest=manifest,
            dest=dest,
            start=pd.to_datetime(start) if start else None,
            lookback_days=lookback_days,
            fail_on=fail_on,
            retries=retries,
            min_coverage=min_coverage,
        )
    except Exception:
        # The traceback otherwise reaches only the console, not the log file.
        logger.exception("populate_core_series failed")
        raise


if __name__ == "__main__":
    populate_core_series_cli()
