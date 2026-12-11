#!/usr/bin/env python
# -*- coding: utf-8 -*-

"""
Populate core time series from a manifest.

Core series are the stations and parameters needed frequently (every few hours)
for boundary conditions, nudging and other analyses. This command downloads a
rolling recent window into a raw directory using the agency-specific downloaders
chosen from the station registry. It does not reformat.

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

# Registry agencies whose rows may fall back to NWIS through the registry nwis_id.
NWIS_FALLBACK_AGENCIES = ("usbr",)

# Same threshold reformat applies; fewer valid values and the file is dropped.
MIN_VALID_VALUES = 15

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


def _download_nwis_batched(request, dest, start, overwrite):
    """Run NWIS requests in batches of series, stopping once NWIS stops answering."""
    keys = list(zip(request["station_id"], request["param"], request["subloc"]))
    unique = list(dict.fromkeys(keys))
    failed_batches = 0
    for i in range(0, len(unique), NWIS_BATCH_SERIES):
        batch = set(unique[i : i + NWIS_BATCH_SERIES])
        batch_rows = request.loc[[k in batch for k in keys]]
        results = _run_downloader("usgs", batch_rows, dest, start, overwrite) or []
        answered = any(r and r.get("found") for r in results)
        refused = any(r and r.get("reason") == "request_failed" for r in results)
        failed_batches = failed_batches + 1 if refused and not answered else 0
        if failed_batches >= NWIS_MAX_FAILED_BATCHES:
            remaining = len(unique) - (i + NWIS_BATCH_SERIES)
            logger.error(
                "NWIS not answering after %d consecutive batches; skipping %d more series",
                failed_batches,
                max(remaining, 0),
            )
            return


def _download_source(source, rows, dest, start, overwrite):
    request = build_source_request(rows, source)
    if request.empty:
        logger.warning("No %s requests remain after registry resolution", source)
        return
    if source == "usgs":
        request = _critical_first(request, rows)
    availability = _load_source_availability(
        dstore_config.config_file("source_availability")
    )
    for effective_start, group in _apply_source_availability(
        request, source, start, None, availability
    ):
        logger.info(
            "Dispatching %d rows to %s from %s", len(group), source, effective_start
        )
        if source == "usgs":
            _download_nwis_batched(group, dest, effective_start, overwrite)
        else:
            _run_downloader(source, group, dest, effective_start, overwrite)


def _download_nwis_fallback(rows, dest, start, overwrite):
    """Request NWIS through the registry ``nwis_id`` for rows no other source supplied.

    NWIS names files by the id it was queried with, so files are renamed to the
    registry ``agency_id`` to stay one series with the converted repo files.
    """
    registry = dstore_config.repo_registry("formatted").set_index("station_id")
    nwis_id = registry["nwis_id"].astype(str).str.strip()
    request = normalize_station_request(
        stationframe=rows[["station_id", "param", "subloc"]], default_subloc="default"
    )
    request["agency_id"] = request["station_id"].map(nwis_id)
    request = request.loc[request["agency_id"].str.fullmatch(r"\d+", na=False)].copy()
    if request.empty:
        return
    request["src_site_id"] = request["agency_id"]
    request = attach_src_var_id(
        request, dstore_config.config_file("variable_mappings"), source="usgs"
    )
    logger.info("NWIS fallback for %d series", len(request))
    results = _run_downloader("usgs", request, dest, start, overwrite) or []
    for result in results:
        if not (result and result.get("found")):
            continue
        station = result["station"]
        folder, name = os.path.split(result["path"])
        renamed = name.replace(
            f"_{nwis_id[station]}_", f"_{registry.loc[station, 'agency_id']}_", 1
        ).lower()
        os.replace(result["path"], os.path.join(folder, renamed))


# ---------------------------------------------------------------------
# Completeness
# ---------------------------------------------------------------------
def check_core_series(df, dest, start, min_valid=MIN_VALID_VALUES):
    """
    Find manifest rows without enough raw data on or after ``start``.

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
    fresh = set()
    for fname in glob.glob(os.path.join(dest, "*.csv")):
        meta = interpret_fname(os.path.basename(fname), repo="raw")
        try:
            ts = read_ts(fname, force_regular=False)
            nvalid = int(ts.iloc[:, 0].loc[ts.index >= start].notna().sum())
        except Exception:
            logger.exception("Unable to read %s while checking completeness", fname)
            continue
        if nvalid >= min_valid:
            fresh.add((meta["station_id"], meta.get("subloc") or "default", meta["param"]))

    keys = list(zip(df["station_id"], df["subloc"], df["param"]))
    return df.loc[[k not in fresh for k in keys]].reset_index(drop=True)


def _guarded_download(source, rows, dest, start, overwrite):
    try:
        _download_source(source, rows, dest, start, overwrite)
    except Exception:
        # Remaining sources still run; absent data is caught by the completeness check.
        logger.exception("Download from %s failed", source)


def _retry_missing(df, missing, dest, start, overwrite, retries):
    """Re-request rows still missing from the sources in `RETRY_SOURCES`."""
    for attempt in range(1, retries + 1):
        if missing.empty:
            break
        retry_plan = resolve_download_plan(missing)
        retry_sources = [s for s in RETRY_SOURCES if s in retry_plan]
        if not retry_sources:
            break
        logger.info("Retry %d of %d for %d rows", attempt, retries, len(missing))
        for source in retry_sources:
            _guarded_download(source, retry_plan[source], dest, start, overwrite)
        missing = check_core_series(df, dest, start)
    return missing


def _fallback_missing(df, missing, dest, start, overwrite):
    """Try NWIS for usbr rows that cdec did not supply."""
    if missing.empty:
        return missing
    rows = resolve_download_plan(missing).get("cdec")
    if rows is None:
        return missing
    rows = rows.loc[rows["agency"].isin(NWIS_FALLBACK_AGENCIES)]
    if rows.empty:
        return missing
    try:
        _download_nwis_fallback(rows, dest, start, overwrite)
    except Exception:
        logger.exception("NWIS fallback failed")
        return missing
    return check_core_series(df, dest, start)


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
):
    """
    Populate core raw series from the manifest.

    Steps: validate the manifest; resolve each station's download sources from
    the registry (ncro rows also go to cdec as backup); download, with NWIS run
    serially, critical series first; retry rows NWIS did not supply; fall back to
    NWIS for usbr rows cdec did not supply; rationalize DES instrument files; clip
    filenames to the data extent; check that every row has enough recent data.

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
        Rows whose absence raises. Other missing rows are logged and the run continues.
    retries : int, default 2
        Extra passes over rows still missing from NWIS.

    Returns
    -------
    pandas.DataFrame
        Manifest rows that have no recent data (empty when complete).

    Raises
    ------
    ValueError
        For a bad ``dest``, ``fail_on``, ``retries`` or manifest, or if both
        ``start`` and ``lookback_days`` are given.
    RuntimeError
        If rows selected by ``fail_on`` have no recent data.
    """
    if fail_on not in FAIL_ON_CHOICES:
        raise ValueError(f"fail_on must be one of {FAIL_ON_CHOICES}, got {fail_on!r}")
    if retries < 0:
        raise ValueError(f"retries must be >= 0, got {retries}")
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
    for source, rows in plan.items():
        _guarded_download(source, rows, dest, start, overwrite)

    missing = check_core_series(df, dest, start)
    missing = _retry_missing(df, missing, dest, start, overwrite, retries)
    _fallback_missing(df, missing, dest, start, overwrite)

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

    missing = check_core_series(df, dest, start)
    for row in missing.itertuples():
        logger.log(
            logging.ERROR if row.priority == "critical" else logging.WARNING,
            "No data since %s for %s %s %s (%s)",
            start,
            row.station_id,
            row.subloc,
            row.param,
            row.priority,
        )

    fatal = missing if fail_on == "any" else missing.loc[missing["priority"] == "critical"]
    if not fatal.empty:
        names = [f"{r.station_id}@{r.subloc}/{r.param}" for r in fatal.itertuples()]
        raise RuntimeError(f"populate_core_series: no recent data for {names}")

    logger.info("populate_core_series complete; %d rows without data", len(missing))
    return missing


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
    help="Missing rows that fail the run; the rest are logged.",
)
@click.option(
    "--retries",
    default=2,
    type=int,
    show_default=True,
    help="Extra passes over rows still missing from NWIS.",
)
@click.option("--logdir", type=click.Path(path_type=Path), default="logs")
@click.option("--debug", is_flag=True)
@click.option("--quiet", is_flag=True)
@click.help_option("-h", "--help")
def populate_core_series_cli(
    manifest, dest, start, lookback_days, fail_on, retries, logdir, debug, quiet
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
        )
    except Exception:
        # The traceback otherwise reaches only the console, not the log file.
        logger.exception("populate_core_series failed")
        raise


if __name__ == "__main__":
    populate_core_series_cli()
