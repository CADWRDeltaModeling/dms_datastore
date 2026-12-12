#!/usr/bin/env python
# -*- coding: utf-8 -*-

"""Download DWR Environmental Services (DES) time series.

Use :func:`des_download` for prepared station requests and
:func:`des_show_priorities` to inspect instrument selection.
"""
import click
import os
import datetime as dt
import time
import re
import ssl
import requests
import io
import json
from dms_datastore.des_priority import (
    ACCEPTED_FLAGS as _ACCEPTED_FLAGS,
    NON_CONTINUOUS_INTERVALS,
    READING_DATE_FLOOR,
    SAMPLING_CAVEAT,
    build_instruments,
    clip_plan,
    default_plan,
    load_overrides,
    override_plan,
    plan_frequency,
    plot_priorities,
)
from dms_datastore.process_station_variable import (
    attach_agency_id,
    attach_src_var_id,
    normalize_station_request,
    stationfile_or_stations,
)
from dms_datastore import dstore_config
import pandas as pd
from vtools.data.indexing import infer_freq_robust

from pathlib import Path
from dms_datastore import dstore_config
from dms_datastore.logging_config import configure_logging, resolve_loglevel
import logging
logging.captureWarnings(True)
logger = logging.getLogger(__name__)
__all__ = ["des_download", "des_show_priorities"]

des_local_dir = os.path.split(__file__)[0]


# These are the current flag definitions for both EMP and MARSH as of 9/14/2020.
# There is no web service to retrieve this information.
_flag_dict = {
    "A": "Added Filler Data",
    "X": "Bad Data",
    "B": "Bad Qualified",
    "G": "Good Data",
    "M": "Missing Data",
    "Q": "Qualified Good Data",
    "U": "Unchecked",
}
INTERPOLATED_DESC = "Interpolated to common frequency"


def is_unique(s):
    """Test whether all entries in a non-empty series equal its first entry.

    Parameters
    ----------
    s : pandas.Series
        Values to compare.

    Returns
    -------
    bool
        Whether all entries are equal.
    """
    a = s.to_numpy()  # s.values (pandas<0.24)
    return (a[0] == a).all()


def open_url_no_ssl_cert_check(url):
    """Fetch a DES response with Windows authentication and no TLS verification.

    Parameters
    ----------
    url : str
        DES service URL.

    Returns
    -------
    io.BytesIO
        Response body as a readable buffer.

    Raises
    ------
    ImportError
        If the Windows authentication dependency is unavailable.
    requests.HTTPError
        If the request returns an HTTP error.
    """
    # Imported lazily so the module still imports on non-Windows platforms
    try:
        from requests_negotiate_sspi import HttpNegotiateAuth
    except ImportError as e:
        raise ImportError(
            "DWR-DES downloads require Windows integrated authentication via "
            "requests-negotiate-sspi (Windows only). Install with "
            "'conda install -c conda-forge requests-negotiate-sspi' or "
            "'pip install dms_datastore[des]'."
        ) from e

    response = requests.get(url, verify=False, auth=HttpNegotiateAuth())
    response.raise_for_status()
    return io.BytesIO(response.content)


def query_station_data(program_id, result_id, start, end):
    """Fetch readings for one DES datastream.

    Parameters
    ----------
    program_id, result_id : int
        DES program and datastream identifiers.
    start, end : datetime-like
        Request bounds. A missing end is replaced with the current time.

    Returns
    -------
    pandas.DataFrame
        Readings sorted by timestamp, with ``value``, ``qaqc_flag_id``, and
        ``qaqc_flag_desc`` columns.
    """
    if pd.isnull(end):
        end = pd.Timestamp.now()
    url = (
        f"https://dwrmsweb1105.ad.water.ca.gov/TelemetryDirect/api/Results/ResultData?program={program_id}"
        f"&resultid={result_id}&start={start:%Y-%m-%d:%H:%M:%S}&end={end:%Y-%m-%d:%H:%M:%S}&version=1"
    )
    logger.info("url=" + url)
    data_df = pd.read_csv(
        open_url_no_ssl_cert_check(url),
        parse_dates=["time"],
        index_col="time",
        sep="|",
        encoding="utf-8",
        dtype={"value": float},
    )
    data_df.sort_index(inplace=True)
    data_df["qaqc_flag_desc"] = data_df["qaqc_flag_id"].map(_flag_dict)
    data_df = data_df.filter(["value", "qaqc_flag_id", "qaqc_flag_desc"], axis=1)
    return data_df


def write_ts(fpath, df, meta):
    """Write DES raw data with a commented metadata header.

    Parameters
    ----------
    fpath : path-like
        Output CSV path.
    df : pandas.DataFrame
        Readings indexed by time.
    meta : dict
        Header fields to write before the CSV table.
    """
    with open(fpath, "w", encoding="utf-8") as fout:
        for item in meta.keys():
            fout.write(f"# {item} : {meta[item]}\n")
        df.to_csv(
            fout,
            sep=",",
            header=True,
            lineterminator="\n",
            date_format="%Y-%m-%dT%H:%M",
        )


des_unit_map = {
    "ÂµS/cm": "microS/cm",
    "µS/cm": "microS/cm",
    "μS/cm at 25°C": "microS/cm",
    "°C": "deg_c",
    "°F": "deg_f",
    "CFS": "ft^3/s",
    "ft (MSL)": "feet",
    "inches": "inches",
    "ft/s": "ft/s",
    "W/m2": "Wm^-2",
    "Âµg/L": "ug/l",
    "µg/L": "ug/l",
    "μg/L": "ug/l",
    "mg/L": "mg/l",
    "1": "psu",
    "% saturation": "% saturation",
    "NTU": "NTU",
    "FNU": "FNU",
    "mph": "mph",
    "Degrees": "deg",
    "ft": "feet",
    "km/h": "km/h",
    "pH Units": "pH",
    "Cal/cm2/min": "Cal/cm2/min",
}


def des_metadata(station_id, agency_id, rid):
    """Build raw header fields from a DES inventory row.

    Parameters
    ----------
    station_id : str
        Datastore station identifier.
    agency_id : int or str
        DES station identifier.
    rid : pandas.Series
        Inventory row for the datastream.

    Returns
    -------
    dict
        Station, provider, and instrument metadata for the raw header.
    """
    meta = {}
    meta["provider"] = "DWR-DES"
    meta["station_id"] = station_id
    meta["agency_station_id"] = agency_id
    meta["agency_result_id"] = rid.result_id
    meta["agency_analyte_name"] = rid.analyte_name
    meta["agency_probe_depth"] = rid.probe_depth
    meta["agency_unit_name"] = rid.unit_name
    meta["agency_equipment_name"] = rid.equipment_name
    meta["agency aggregate_name"] = rid.aggregate_name
    meta["agency_interval_name"] = rid.interval_name
    meta["agency_station_name"] = rid.station_name
    meta["source"] = (
        "https://dwrmsweb1105.ad.water.ca.gov/TelemetryDirect/api/Results/ReadingDates"
    )
    return meta


def inventory(program_name, program_id):
    """Retrieve datastream inventory for all stations in a DES program.

    Parameters
    ----------
    program_name : str
        Program name (EMP or Suisun Marsh); not used in the query.
    program_id : int
        DES program identifier (100 for EMP or 200 for Suisun Marsh).

    Returns
    -------
    pandas.DataFrame
        Inventory rows after excluding visit interval IDs and retaining
        aggregate IDs no greater than two.
    """

    url = (
        "https://dwrmsweb1105.ad.water.ca.gov/TelemetryDirect/api/Results?program="
        + str(program_id)
    )
    print(url)
    results_df = pd.read_csv(
        open_url_no_ssl_cert_check(url),
        sep="|",
        dtype={"interval_id": int, "aggregate_id": int, "station_active": str},
        parse_dates=["start_date", "end_date"],
    )

    results_df = results_df.loc[results_df.interval_id != 4, :]  # Not "Visit"
    results_df = results_df.loc[
        results_df.aggregate_id <= 2, :
    ]  # Not labeled "inst" or "Avg"
    # results_df = results_df.loc[results_df.station_active=="Y",:]  # Active
    inventory_cols = [
        "result_id",
        "station_id",
        "station_name",
        "station_active",
        "constituent_id",
        "analyte_name",
        "unit_name",
        "equipment_name",
        "aggregate_id",
        "aggregate_name",
        "interval_id",
        "interval_name",
        "reading_type_id",
        "reading_type_name",
        "rank_id",
        "rank_name",
        "probe_depth",
        "start_date",
        "end_date",
        "cdec_code",
        "automated",
        "automated_name",
        "public_station",
        "version",
    ]
    results_df = results_df[inventory_cols]
    return results_df


def _depth_trans(x):
    """Map a DES probe depth to a datastore sublocation.

    Parameters
    ----------
    x : str
        DES inventory depth label, of the form ``depth = <meters>``.

    Returns
    -------
    str
        ``air`` below 0 m, ``upper`` from 0 to 1 m inclusive, or ``lower``
        above 1 m.
    """
    if not x.startswith("depth"):
        # Looks like most do, but this provides some safety
        raise ValueError("Unexpected probe depth")
    dpart = float(x.split("=")[1].strip())
    if dpart < 0.0:
        return "air"
    else:
        return "upper" if dpart <= 1.0 else "lower"


def _load_inventory():
    """Load the DES inventory for EMP (100) and Suisun Marsh (200).

    Returns
    -------
    pandas.DataFrame
        Combined inventory with a ``program_id`` column.
    """
    inventoryfile = os.path.join(des_local_dir, "inventory_full.csv")

    if (
        os.path.exists(inventoryfile)
        and (time.time() - os.stat(inventoryfile).st_mtime) < 0.0
    ):  # 6000.
        logger.info(f"Loading existing inventory file {inventoryfile}")
        inventory_full = pd.read_csv(
            inventoryfile,
            header=0,
            sep=",",
            dtype={"interval_id": int, "aggregate_id": int, "station_active": str},
            parse_dates=["start_date", "end_date"],
        )
    else:
        logger.info(f"Reloading and saving inventory file {inventoryfile}")
        inventory100 = inventory("emp", 100)
        inventory200 = inventory("marsh", 200)
        inventory100["program_id"] = 100
        inventory200["program_id"] = 200
        inventory_full = pd.concat([inventory100, inventory200], axis=0)
        inventory_full.to_csv(inventoryfile, header=True, sep=",", index=False)
    return inventory_full


def reading_dates(program_id, result_id):
    """Fetch the reading bounds and record count for one DES datastream.

    Parameters
    ----------
    program_id, result_id : int
        DES program and datastream identifiers.

    Returns
    -------
    tuple
        ``(first, last, records)``; unparseable dates are ``NaT`` and are
        handled by :func:`dms_datastore.des_priority.build_instruments`.
    """
    url = f"https://dwrmsweb1105.ad.water.ca.gov/TelemetryDirect/api/Results/ReadingDates?program={program_id}&resultid={result_id}"
    max_retry = 12
    itry = 0
    while True:
        try:
            dates = pd.read_csv(open_url_no_ssl_cert_check(url), sep="|")
            break
        except Exception:
            itry = itry + 1
            if itry >= max_retry:
                raise
            time.sleep(4.0 if itry > 5 else 2.0)
    if len(dates) != 1:
        raise ValueError(
            f"ReadingDates for program {program_id} result_id {result_id} returned {len(dates)} rows"
        )
    first = pd.to_datetime(dates["first_date"].iloc[0], errors="coerce")
    last = pd.to_datetime(dates["last_date"].iloc[0], errors="coerce")
    return first, last, int(dates["records"].iloc[0])


def _series_candidates(inventory_full, row):
    """Select inventory rows eligible for one station request.

    Applies the station/analyte match, the cross-program CDEC check, removal of
    non-continuous intervals and of saturation/NFU units, and the
    probe-depth-to-sublocation translation.

    Parameters
    ----------
    inventory_full : pandas.DataFrame
        Combined DES inventory.
    row : pandas.Series
        Station request with ``agency_id``, ``station_id``, ``src_var_id``,
        and ``subloc``.

    Returns
    -------
    pandas.DataFrame
        Eligible rows with a ``subloc`` column.
    """
    try:
        tst_id = int(row.agency_id)
    except (TypeError, ValueError):
        raise ValueError(
            f"agency_id '{row.agency_id}' for station {row.station_id} is not an integer, "
            "which is unexpected for DES. Check the station registry."
        ) from None

    rids = inventory_full.loc[
        (inventory_full["station_id"] == tst_id)
        & (~inventory_full["interval_name"].isin(NON_CONTINUOUS_INTERVALS))
        & (inventory_full["analyte_name"] == row.src_var_id),
        [
            "result_id",
            "station_id",
            "station_name",
            "analyte_name",
            "program_id",
            "probe_depth",
            "unit_name",
            "equipment_name",
            "aggregate_name",
            "interval_name",
            "rank_name",
            "cdec_code",
            "start_date",
            "end_date",
        ],
    ].copy()
    unit = rids["unit_name"].astype(str)
    rids = rids.loc[~unit.str.contains("saturation") & ~unit.str.contains("NFU")]
    # DES reuses these station IDs across programs; the CDEC prefix distinguishes them.
    cross_program_redundant_ids = [10, 21, 22, 40, 110, 120]
    if tst_id in cross_program_redundant_ids:
        row_station_id = row.station_id.upper()
        rids = rids.loc[rids["cdec_code"].str[0:3] == row_station_id[0:3]]

    # Add subloc column that is translated to "air", "upper" or "lower".
    # If there is only a single subloc (depth=1) it is marked "default"
    rids["subloc"] = rids["probe_depth"].apply(_depth_trans)
    rids["nrep"] = rids.groupby(["station_id", "analyte_name"])["subloc"].transform("count")
    rids["nrepdepth"] = rids.groupby(["station_id", "analyte_name", "subloc"])[
        "subloc"
    ].transform("count")

    if row.subloc in ("all", "default"):
        # Assume default requests makes sense if all the rid entries are the same
        # otherwise we need a direct hit
        # todo: a better way to handle this would be to
        # link the subloc table and look and see if the station
        # has sublocations defined and only use 'default' if it isn't defined.
        # Here we hope the client application has done this.
        rids.loc[rids.nrep == rids.nrepdepth, "subloc"] = "default"
    else:
        rids = rids.loc[rids.subloc == row.subloc, :]
    return rids


def _series_plan(station, sub, paramname, rows, overrides):
    """Fetch reading dates and resolve instrument priority for one series.

    Parameters
    ----------
    station, sub, paramname : str
        Datastore station, sublocation, and parameter.
    rows : pandas.DataFrame
        Eligible inventory rows for the series.
    overrides : dict
        Explicit plans keyed by ``(station, subloc, param)``.

    Returns
    -------
    tuple
        ``(instruments, plan, source)``, where ``source`` is ``"default"``
        or ``"override"``. If no instrument remains, both ``plan`` and
        ``source`` are ``None``.
    """
    dates = {
        int(r.result_id): reading_dates(r.program_id, r.result_id)
        for r in rows.itertuples()
    }
    instruments, skipped = build_instruments(rows, dates)
    if not instruments:
        return instruments, None, None
    entries = overrides.get((station.lower(), sub, paramname))
    series = f"{station}@{sub} {paramname}"
    if entries is None:
        return instruments, default_plan(instruments), "default"
    return instruments, override_plan(instruments, entries, series, skipped), "override"


def _check_interval(df, freq, label):
    """Fail if fetched timestamps do not follow the inventory sampling interval.

    The spacing of the raw times, inferred with ``infer_freq_robust`` when there
    are at least 8 rows, and the median step between distinct grid-rounded
    times must both equal the interval. Clock offsets that keep the spacing
    (e.g. :03/:18/:33/:48) and occasional off-grid readings (11:47 beside
    11:45) can pass. The rounded-grid check requires at least three distinct
    grid times.

    Parameters
    ----------
    df : pandas.DataFrame
        Fetched readings with a sorted timestamp index.
    freq : str
        Inventory sampling interval as a pandas frequency label.
    label : str
        Instrument identifier for error messages.

    Raises
    ------
    ValueError
        If an applicable spacing check does not match the inventory interval.
    """
    interval = pd.Timedelta(pd.tseries.frequencies.to_offset(freq))
    idx = df.index
    problems = []
    if len(idx) >= 8:
        try:
            inferred = infer_freq_robust(idx)
        except ValueError:
            inferred = None
        if inferred is None or pd.Timedelta(pd.tseries.frequencies.to_offset(inferred)) != interval:
            problems.append(f"inferred spacing {inferred}")
    distinct = idx.round(freq).unique()
    if len(distinct) > 2:
        step = pd.Series(distinct).diff().median()
        if step != interval:
            problems.append(f"median step on the grid {step}")
    if problems:
        raise ValueError(
            f"Data from {label} do not follow its inventory interval {freq}: " + "; ".join(problems)
        )


def _to_target(df, freq, target, transform, segment):
    """Bring one fetched segment to the series' common frequency.

    Segments already at the target are returned unchanged. Others have
    provider-rejected values masked, are interpolated with the reformat rules
    (never across gaps), and are flagged ``A``.

    Parameters
    ----------
    df : pandas.DataFrame
        Fetched readings inside the segment.
    freq, target : str
        Instrument and resolved series frequencies.
    transform : callable or None
        Frequency conversion from the plan; unused when ``freq == target``.
    segment : Segment
        Segment bounds used to clip converted timestamps.

    Returns
    -------
    pandas.DataFrame
        Native rows unchanged, or converted rows with non-null values.
    """
    if freq == target:
        return df
    off = pd.tseries.frequencies.to_offset(freq)
    value = df["value"].where(df["qaqc_flag_id"].isin(_ACCEPTED_FLAGS))
    value.index = value.index.round(off)
    value = value.groupby(level=0).first()
    regular = value.to_frame("value").asfreq(off)
    out = transform(regular, pd.tseries.frequencies.to_offset(target))
    out = out.loc[segment.contains(out.index)].dropna()
    out["qaqc_flag_id"] = "A"
    out["qaqc_flag_desc"] = INTERPOLATED_DESC
    out.index.name = df.index.name
    return out


def _mapped_unit(by_rid, inst):
    """Resolve the agency and datastore unit names for an instrument.

    Parameters
    ----------
    by_rid : pandas.DataFrame
        Inventory rows indexed by result ID.
    inst : Instrument
        Datastream whose units are being resolved.

    Returns
    -------
    tuple of str
        ``(agency_unit, unit)``.

    Raises
    ------
    ValueError
        If the agency unit has no datastore mapping.
    """
    agency_unit = str(by_rid.loc[inst.result_id, "unit_name"]).strip()
    if agency_unit not in des_unit_map:
        raise ValueError(f"Unmapped DES unit {agency_unit!r} for {inst.label}")
    return agency_unit, des_unit_map[agency_unit]


def _instrument_history(plan, by_rid):
    """The series' full plan as a list of instrument periods.

    Independent of the download window, so every file of a series carries the
    same history. The final period's ``end`` is ``None`` if its inventory
    deployment has no end date.

    Parameters
    ----------
    plan : list of tuple
        Full plan of ``(instrument, start)`` entries in time order.
    by_rid : pandas.DataFrame
        Inventory rows indexed by result ID.

    Returns
    -------
    list of dict
        Instrument periods with identifiers, interval, units, and bounds.
    """
    history = []
    full = clip_plan(plan, READING_DATE_FLOOR, pd.Timestamp.max)
    for k, seg in enumerate(full):
        inst = seg.instrument
        agency_unit, unit = _mapped_unit(by_rid, inst)
        active = k == len(full) - 1 and pd.isnull(by_rid.loc[inst.result_id, "end_date"])
        end = None if active else (seg.end if seg.stop is None else seg.stop).isoformat()
        history.append(
            {
                "program_id": inst.program_id,
                "equipment": inst.equipment,
                "result_id": inst.result_id,
                "interval": inst.freq,
                "agency_unit": agency_unit,
                "unit": unit,
                "start": seg.start.isoformat(),
                "end": end,
            }
        )
    return history


def _series_metadata(station, agency_id, sub, paramname, rows, plan, segments, plan_source, target, mixed):
    """File header for one series.

    Instrument fields describe the last instrument downloaded;
    ``agency_instrument_history`` lists every instrument of the full plan.

    Parameters
    ----------
    station, sub, paramname : str
        Datastore station, sublocation, and parameter.
    agency_id : int or str
        DES station identifier.
    rows : pandas.DataFrame
        Eligible inventory rows for the series.
    plan : list of tuple
        Full plan of ``(instrument, start)`` entries in time order.
    segments : list of Segment
        Planned segments fetched for this request.
    plan_source : str
        ``"default"`` or ``"override"``.
    target : str
        Resolved series frequency.
    mixed : bool
        Whether the full plan contains multiple frequencies.

    Returns
    -------
    dict
        Raw file metadata, including a sampling caveat for mixed rates.
    """
    by_rid = rows.set_index("result_id")
    last_inst = segments[-1].instrument
    last = by_rid.loc[last_inst.result_id].copy()
    last["result_id"] = last_inst.result_id
    meta = des_metadata(station, agency_id, last)
    meta["subloc"] = sub
    meta["param"] = paramname
    meta["unit"] = _mapped_unit(by_rid, last_inst)[1]
    meta["priority_source"] = plan_source
    meta["agency_instrument_history"] = json.dumps(_instrument_history(plan, by_rid))
    if mixed:
        meta["sampling_caveat"] = SAMPLING_CAVEAT.format(freq=target)
    return meta


def _download_series(station, agency_id, sub, paramname, rows, start, end, dest_dir, overwrite, overrides):
    """Fetch all planned segments before writing one DES raw file.

    Parameters
    ----------
    station, sub, paramname : str
        Datastore station, sublocation, and parameter.
    agency_id : int or str
        DES station identifier.
    rows : pandas.DataFrame
        Eligible inventory rows for the series.
    start, end : pandas.Timestamp
        Inclusive request bounds.
    dest_dir : path-like
        Destination directory.
    overwrite : bool
        Whether to replace an existing raw file.
    overrides : dict
        Explicit plans keyed by ``(station, subloc, param)``.

    Returns
    -------
    str
        ``"success"``, ``"exists"`` or ``"no_data"`` (no readings in the window).

    Raises
    ------
    Exception
        Any planning, request or consistency failure; nothing is written.
    """
    instruments, plan, plan_source = _series_plan(station, sub, paramname, rows, overrides)
    if plan is None:
        return "no_data"
    for inst, s in plan:
        logger.info(
            f"{station}@{sub} {paramname}: {inst.label} ({inst.freq}) from "
            f"{'start' if s is None else s.date()} [{plan_source}]"
        )
    target, transform, mixed = plan_frequency(plan)
    segments = clip_plan(plan, start, end)
    if not segments:
        return "no_data"

    yearname = f"{segments[0].start.year}_{segments[-1].end.year}"
    if sub == "default":
        outfname = f"des_{station}_{agency_id}_{paramname}_{yearname}.csv"
    else:
        outfname = f"des_{station}@{sub}_{agency_id}_{paramname}_{yearname}.csv"
    path = os.path.join(dest_dir, outfname.lower())
    if os.path.exists(path) and not overwrite:
        logger.info(f"Skipping existing station because file exists: {path}")
        return "exists"

    frames = []
    for seg in segments:
        inst = seg.instrument
        logger.info(f"Downloading {station}@{sub} {paramname} from {inst.label}: {seg.start} to {seg.end}")
        df = query_station_data(inst.program_id, inst.result_id, seg.start, seg.end)
        df = df.loc[seg.contains(df.index)]
        if df.empty:
            raise ValueError(f"No data returned by {inst.label} for {seg.start} to {seg.end}")
        _check_interval(df, inst.freq, inst.label)
        frames.append(_to_target(df, inst.freq, target, transform, seg))
    data = pd.concat(frames)
    if data.index.has_duplicates or not data.index.is_monotonic_increasing:
        raise ValueError(f"Segments of {station}@{sub} {paramname} overlap or are out of order")

    meta = _series_metadata(station, agency_id, sub, paramname, rows, plan, segments, plan_source, target, mixed)
    write_ts(path, data, meta)
    return "success"


def des_download(stations, dest_dir, start, end=None, param=None, overwrite=False, overrides=None):
    """Download DES series net of instrument priority.

    For each (station, subloc, param) the instrument plan is worked out from the
    full DES inventory and reading dates (see :mod:`dms_datastore.des_priority`),
    restricted to the window, and fetched. One file is written per series, or
    none if any of its segments fails.

    As in the other downloaders, a failed series is logged as a warning and the
    run continues; the failures are summarized and returned at the end. Setup
    errors, including errors loading the inventory or override file, propagate.

    Parameters
    ----------
    stations : pandas.DataFrame
        Request frame with ``station_id``, ``agency_id``, ``src_var_id``,
        ``param`` and ``subloc``.
    dest_dir : str
        Destination directory.
    start : datetime-like
        Start of the window.
    end : datetime-like, optional
        End of the window; defaults to now.
    param : str, optional
        Unused; kept for the positional signature used by ``populate_repo``.
    overwrite : bool, optional
        Overwrite existing files instead of skipping them.
    overrides : dict, optional
        Override plans as returned by :func:`dms_datastore.des_priority.load_overrides`;
        read from the ``des_priority_spec`` config when omitted.

    Returns
    -------
    list of tuple
        ``(station, subloc, param, message)`` for each failed series.

    Raises
    ------
    ValueError
        If ``start`` is after ``end``.
    """
    start = pd.Timestamp(start)
    end = pd.Timestamp.now() if end is None else pd.Timestamp(end)
    if start > end:
        raise ValueError(f"start {start} is after end {end}")
    os.makedirs(dest_dir, exist_ok=True)
    if overrides is None:
        overrides = load_overrides()
    inventory_full = _load_inventory()

    failures = []
    no_data = []
    skips = []
    for _, row in stations.iterrows():
        station = row.station_id
        paramname = row.param
        try:
            rids = _series_candidates(inventory_full, row)
        except ValueError as exc:
            logger.warning(str(exc))
            failures.append((station, row.subloc, paramname, str(exc)))
            continue
        if rids.empty:
            logger.info(f"No data in inventory for station={station} param={paramname} agency_id={row.agency_id}")
            no_data.append((station, paramname))
            continue
        for sub, rows in rids.groupby("subloc"):
            try:
                outcome = _download_series(
                    station, row.agency_id, sub, paramname, rows, start, end, dest_dir, overwrite, overrides
                )
            except Exception as exc:
                logger.warning(f"DES series {station}@{sub} {paramname} failed; nothing written: {exc}")
                failures.append((station, sub, paramname, str(exc)))
                continue
            if outcome == "no_data":
                logger.info(f"No readings in window per inventory for station={station}@{sub} param={paramname}")
                no_data.append((station, paramname))
            elif outcome == "exists":
                skips.append((station, sub, paramname))

    logger.info(f"{len(no_data)} requests without data, {len(skips)} existing files skipped")
    if failures:
        lines = "\n".join(f"  {s}@{sub} {p}: {msg}" for s, sub, p, msg in failures)
        logger.warning(f"{len(failures)} DES series failed and were not written:\n{lines}")
    return failures


def _fetch_instruments(instruments, start, end):
    """Fetch eligible instruments independently of which ones the plan selects.

    Parameters
    ----------
    instruments : list of Instrument
        Instruments available for the series.
    start, end : pandas.Timestamp
        Inclusive request bounds, clipped to each instrument's span.

    Returns
    -------
    dict
        Result IDs mapped to frames of readings for instruments whose spans
        intersect the window.
    """
    data = {}
    for inst in instruments:
        lo, hi = max(start, inst.first), min(end, inst.last)
        if lo > hi:
            continue
        logger.info(f"Fetching {inst.label} from {lo} to {hi}")
        data[inst.result_id] = query_station_data(inst.program_id, inst.result_id, lo, hi)
    return data


def des_show_priorities(stations, start=None, end=None, overrides=None):
    """Plot the readings of every instrument and the planned priority for requested series.

    Each instrument's readings within the window are downloaded (nothing is
    written) and drawn solid where the plan selects them, faint elsewhere.

    Parameters
    ----------
    stations : pandas.DataFrame
        Request frame as for :func:`des_download`.
    start, end : datetime-like, optional
        Window to fetch and plot; defaults to each instrument's full span.
    overrides : dict, optional
        Override plans; read from the ``des_priority_spec`` config when omitted.

    Returns
    -------
    list of matplotlib.figure.Figure
        One figure per (station, param), one panel per sublocation.
    """
    if overrides is None:
        overrides = load_overrides()
    inventory_full = _load_inventory()
    window = None
    if start is not None or end is not None:
        window = (
            pd.Timestamp(start) if start is not None else READING_DATE_FLOOR,
            pd.Timestamp(end) if end is not None else pd.Timestamp.now(),
        )
    lo, hi = window if window is not None else (READING_DATE_FLOOR, pd.Timestamp.now())
    figures = []
    for _, row in stations.iterrows():
        rids = _series_candidates(inventory_full, row)
        if rids.empty:
            logger.info(f"No data in inventory for station={row.station_id} param={row.param}")
            continue
        panels = []
        for sub, rows in rids.groupby("subloc"):
            instruments, plan, plan_source = _series_plan(row.station_id, sub, row.param, rows, overrides)
            if plan is None:
                logger.info(f"No readings for station={row.station_id}@{sub} param={row.param}")
                continue
            logger.info(
                f"{row.station_id}@{sub} {row.param}: fetching {len(instruments)} instruments, {lo} to {hi}"
            )
            data = _fetch_instruments(instruments, lo, hi)
            panels.append((f"{sub} ({plan_source})", instruments, plan, data))
        if not panels:
            continue
        figures.append(plot_priorities(f"DES {row.station_id} {row.param}", panels, window))
    return figures


def download_des(dest_dir, start, end, param, stations, overwrite, stationfile, show_priorities=False):
    """Prepare station requests and dispatch a DES download or plot.

    Parameters
    ----------
    dest_dir : str
        Output directory for raw files.
    start, end : str or None
        Request bounds, such as ``"2009-03-31 14:00"``. A download defaults
        to 1900 through now; a plot uses the available span when omitted.
    param : str or None
        Parameter request used during station normalization.
    stations : sequence of str or None
        Station requests when not using a station file.
    overwrite : bool
        Whether to replace existing raw files.
    stationfile : sequence of str or None
        Positional station request file argument; at most one file.
    show_priorities : bool, optional
        Plot the instruments and their selection without writing raw files.
    """
    destdir = dest_dir
    if start is None:
        stime = pd.Timestamp(1900, 1, 1)
    else:
        stime = dt.datetime(*list(map(int, re.split(r"[^\d]", start))))
    if end is None:
        etime = dt.datetime.now()
    else:
        etime = dt.datetime(*list(map(int, re.split(r"[^\d]", end))))

    station_input = stationfile_or_stations(stationfile, stations)
    if isinstance(station_input, str):
        req = pd.read_csv(station_input, sep=",", comment="#", header=0)
    else:
        req = station_input

    df = normalize_station_request(
        stationframe=req if isinstance(req, pd.DataFrame) else None,
        stationlist=req if not isinstance(req, pd.DataFrame) else None,
        param=param,
        default_subloc="all",
    )
    df = attach_agency_id(df, repo_name="formatted", agency_id_col="agency_id")
    vlookup = dstore_config.config_file("variable_mappings")
    df = attach_src_var_id(df, vlookup, source="dwr_des")
    if show_priorities:
        import matplotlib.pyplot as plt

        window_start = None if start is None else stime
        window_end = None if end is None else etime
        figures = des_show_priorities(df, window_start, window_end)
        if figures:
            plt.show()
        return
    des_download(df, destdir, stime, etime, overwrite=overwrite)


@click.command()
@click.option(
    "--dest",
    "dest_dir",
    default="des_download",
    help="Destination directory for downloaded files.",
)
@click.option(
    "--start",
    default=None,
    help="Start time, format 2009-03-31 14:00",
)
@click.option(
    "--end",
    default=None,
    help="End time, format 2009-03-31 14:00",
)
@click.option(
    "--param",
    default=None,
    help="Parameter(s) to be downloaded.",
)
@click.option(
    "--stations",
    multiple=True,
    default=None,
    help="Id or name of one or more stations.",
)
@click.option(
    "--overwrite",
    is_flag=True,
    help="Overwrite existing files (if False they will be skipped, presumably for speed)",
)
@click.option(
    "--show-priorities",
    is_flag=True,
    help="Plot every instrument's readings within --start/--end (default: full record), solid "
    "where the plan selects it, one panel per sublocation, legend 'program / equipment / "
    "result_id' for overrides. Fetches data but writes no files.",
)
@click.option("--logdir", type=click.Path(path_type=Path), default="logs")
@click.option("--debug", is_flag=True)
@click.option("--quiet", is_flag=True)
@click.help_option("-h", "--help")
@click.argument("stationfile", nargs=-1)
def download_des_cli(dest_dir, start, end, param, stations, overwrite, show_priorities, stationfile, logdir, debug, quiet):
    """CLI for downloading DES (DWR Environmental Services) data.

    DES may hold several instruments for one series. Each output file uses one
    instrument at a time, chosen from the full DES inventory (default rules or
    an override in des_priority.yaml), independent of --start/--end. Mixed
    sampling rates are interpolated to the series' common frequency. A series
    is written only if all selected segments in the window are fetched.
    """
    level, console = resolve_loglevel(
        debug=debug,
        quiet=quiet,
    )
    configure_logging(
            package_name="dms_datastore",
            level=level,
            console=console,
            logdir=logdir,
            logfile_prefix="download_des",  # per-CLI identity
        
    )   
    download_des(dest_dir, start, end, param, stations, overwrite, stationfile, show_priorities)


if __name__ == "__main__":
    download_des_cli()
