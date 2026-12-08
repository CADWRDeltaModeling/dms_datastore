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
        -> dropbox (practice repo, then repo) -> auto_screen -> screened

The core directories must stay separate from ``repo_staging_auto``.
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
        nwis_download(request, dest, start, None, param=None, overwrite=overwrite)
    elif source == "cdec":
        cdec_download(request, dest, start, None, param=None, overwrite=overwrite)
    elif source == "des":
        des_download(request, dest, start, None, param=None, overwrite=overwrite)
    elif source == "ncro":
        ncro_download(request, dest, start, None, param=None, overwrite=overwrite)
    else:
        raise ValueError(f"Unknown source: {source}")


def _download_source(source, rows, dest, start, overwrite):
    request = build_source_request(rows, source)
    if request.empty:
        logger.warning("No %s requests remain after registry resolution", source)
        return
    availability = _load_source_availability(
        dstore_config.config_file("source_availability")
    )
    for effective_start, group in _apply_source_availability(
        request, source, start, None, availability
    ):
        logger.info(
            "Dispatching %d rows to %s from %s", len(group), source, effective_start
        )
        _run_downloader(source, group, dest, effective_start, overwrite)


# ---------------------------------------------------------------------
# Completeness
# ---------------------------------------------------------------------
def check_core_series(df, dest, start):
    """
    Find manifest rows with no raw data on or after ``start``.

    Downloaders log and swallow per-station failures, so completeness must be
    checked from the files actually written.

    Parameters
    ----------
    df : pandas.DataFrame
        Validated manifest.
    dest : str
        Raw directory that was populated.
    start : pandas.Timestamp
        Earliest acceptable last valid time.

    Returns
    -------
    pandas.DataFrame
        Manifest rows without a file (from any source) holding data at or after ``start``.
    """
    fresh = set()
    for fname in glob.glob(os.path.join(dest, "*.csv")):
        meta = interpret_fname(os.path.basename(fname), repo="raw")
        try:
            ts = read_ts(fname, force_regular=False)
            last = ts.last_valid_index()
        except Exception:
            logger.exception("Unable to read %s while checking completeness", fname)
            continue
        if last is not None and last >= start:
            fresh.add((meta["station_id"], meta.get("subloc") or "default", meta["param"]))

    keys = list(zip(df["station_id"], df["subloc"], df["param"]))
    return df.loc[[k not in fresh for k in keys]].reset_index(drop=True)


# ---------------------------------------------------------------------
# Main logic
# ---------------------------------------------------------------------
def populate_core_series(
    manifest,
    dest,
    start=None,
    lookback_days=7,
    overwrite=True,
    fail_on="critical",
):
    """
    Populate core raw series from the manifest.

    Steps: validate the manifest; resolve each station's download sources from
    the registry (ncro rows also go to cdec as backup); download; rationalize DES
    instrument files; clip filenames to the data extent; check that every row has
    recent data.

    Parameters
    ----------
    manifest : str
        Path or label of the manifest CSV.
    dest : str
        Existing raw directory.
    start : pandas.Timestamp, optional
        Download start. Defaults to ``lookback_days`` before today at 00:00.
    lookback_days : int, default 7
        Window used when ``start`` is not given.
    overwrite : bool, default True
        Replace existing files so recent revisions are picked up.
    fail_on : {"critical", "any"}
        Rows whose absence raises. Other missing rows are logged and the run continues.

    Returns
    -------
    pandas.DataFrame
        Manifest rows that have no recent data (empty when complete).

    Raises
    ------
    ValueError
        For a bad ``dest``, ``fail_on`` or manifest.
    RuntimeError
        If rows selected by ``fail_on`` have no recent data.
    """
    if fail_on not in FAIL_ON_CHOICES:
        raise ValueError(f"fail_on must be one of {FAIL_ON_CHOICES}, got {fail_on!r}")
    if not os.path.exists(dest):
        raise ValueError(f"Destination directory does not exist: {dest}")

    if start is None:
        start = pd.Timestamp.now().normalize() - pd.Timedelta(days=lookback_days)
    start = pd.Timestamp(start)

    df = read_core_manifest(manifest)
    logger.info("Loaded manifest with %d rows; start %s", len(df), start)

    plan = resolve_download_plan(df)
    for source, rows in plan.items():
        try:
            _download_source(source, rows, dest, start, overwrite)
        except Exception:
            # Remaining sources still run; absent data is caught by the check below.
            logger.exception("Download from %s failed", source)

    if "des" in plan and glob.glob(os.path.join(dest, "des*_*.csv")):
        rationalize_time_partitions(
            "des*_*.csv",
            spec="des_rationalize_time_spec",
            root_dir=dest,
            dry_run=False,
            warn_on_remaining_overlap=True,
        )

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
@click.option("--start", default=None, help="Start date (YYYY-MM-DD). Overrides --lookback-days.")
@click.option(
    "--lookback-days",
    default=7,
    type=int,
    show_default=True,
    help="Days before today to download when --start is not given.",
)
@click.option(
    "--fail-on",
    type=click.Choice(FAIL_ON_CHOICES),
    default="critical",
    show_default=True,
    help="Missing rows that fail the run; the rest are logged.",
)
@click.option("--logdir", type=click.Path(path_type=Path), default="logs")
@click.option("--debug", is_flag=True)
@click.option("--quiet", is_flag=True)
@click.help_option("-h", "--help")
def populate_core_series_cli(manifest, dest, start, lookback_days, fail_on, logdir, debug, quiet):
    """Populate core raw time series from MANIFEST (path or label)."""
    level, console = resolve_loglevel(debug=debug, quiet=quiet)
    configure_logging(
        package_name="dms_datastore",
        level=level,
        console=console,
        logdir=logdir,
        logfile_prefix="populate_core_series",
    )
    populate_core_series(
        manifest=manifest,
        dest=dest,
        start=pd.to_datetime(start) if start else None,
        lookback_days=lookback_days,
        fail_on=fail_on,
    )


if __name__ == "__main__":
    populate_core_series_cli()
