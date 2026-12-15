#!/usr/bin/env python
"""Download robot for USGS water data using the OGC API (api.waterdata.usgs.gov).

This replaces the deprecated NWIS instantaneous-values service used by
:mod:`dms_datastore.download_nwis`. Continuous (15-minute sensor) data come from
the ``continuous`` collection and daily means from the ``daily`` collection.

Output files keep the names, layout and header shape written by the legacy
downloader so that ``reformat``, ``read_ts`` and ``usgs_multi`` read them
unchanged:

* one column pair ``<series_id>_value`` / ``<series_id>_qualifiers`` per USGS
  time series, where ``series_id`` is the OGC ``time_series_id`` (the legacy
  service used a numeric ``methodID``, which the new API does not expose);
* values written as the exact strings the provider sends (no float round trip);
* timestamps in the site's standard time (no daylight saving shift);
* qualifier strings in the legacy NWIS vocabulary (``A``, ``P``, ``A,e``,
  ``P,***``, ...).

Water-quality parameters (``param`` beginning with ``qual``) are still routed to
the legacy NWIS ``qwdata`` request in :mod:`dms_datastore.download_nwis`.

API key
-------
Set the ``USGS_API_KEY`` environment variable to use a USGS API key
(https://api.waterdata.usgs.gov/signup/). It is optional: without it, requests
use the anonymous rate limit (about 1000 requests per hour per IP address) and
a run aborts with :class:`UsgsThrottleError` if that limit is reached. The key
is sent in the ``X-Api-Key`` header, never in URLs, logs or output files.

# marathon
"""
import concurrent.futures
import datetime as dt
import functools
import json
import logging
import os
import time
from pathlib import Path
from urllib.parse import urlencode

import click
import pandas as pd
import requests

from dms_datastore import dstore_config
from dms_datastore import download_nwis
from dms_datastore.filename import meta_to_filename
from dms_datastore.logging_config import configure_logging, resolve_loglevel
from dms_datastore.process_station_variable import (
    attach_agency_id,
    attach_src_var_id,
    normalize_station_request,
    stationfile_or_stations,
)
from dms_datastore.write_ts import write_ts_csv

logger = logging.getLogger(__name__)

__all__ = ["usgs_download", "download_usgs", "download_station"]

OGC_BASE = "https://api.waterdata.usgs.gov/ogcapi/v1/collections"
PAGE_LIMIT = 50000
MAX_PAGES = 1000
YEARS_PER_CHUNK = 3
INSTANTANEOUS_STATISTIC_ID = "00011"
DAILY_MEAN_STATISTIC_ID = "00003"
REQUEST_TIMEOUT = 120
MAX_ATTEMPT = 3
RETRY_WAIT = 4  # seconds before the first retry; doubles after each failed attempt
API_KEY_ENV = "USGS_API_KEY"

APPROVAL_CODES = {"Approved": "A", "Provisional": "P"}
# Qualifiers mapped to the codes the legacy NWIS IV service reported for the
# same observations. All but SEASONAL were verified by comparing old and new
# files at the same instants; for SEASONAL the legacy files show only Dis where
# the new API reports DISCONTINUED and SEASONAL.
QUALIFIER_CODES = {"DISCONTINUED": "Dis",
                   "ESTIMATED": "e",
                   "EQUIP": "Eqp",
                   "REVISED": "R",
                   "SEASONAL": "Ssn",
                   "UNAVAIL": "***"}
# Qualifiers dropped because the legacy service reported a plain approval flag at the
# same instants: peak-related codes, and FORCEINTERPOLATION (values USGS filled by
# interpolation, which the legacy files kept).
SUPPRESSED_QUALIFIERS = {"NOTMAXGH", "GHNOTASSCPKQ", "FORCEINTERPOLATION"}


class UsgsRequestError(RuntimeError):
    """A USGS request failed or returned an error payload."""


class UsgsThrottleError(UsgsRequestError):
    """USGS rate limiting (HTTP 403/429). Aborts the whole run."""


def resolve_api_key(api_key=None):
    """Return ``api_key`` if given, else the ``USGS_API_KEY`` environment value, else None."""
    return api_key or os.environ.get(API_KEY_ENV) or None


def _new_session(api_key=None):
    """HTTP session that sends ``api_key`` in the ``X-Api-Key`` header.

    The header keeps the key out of request URLs, which are logged and
    written to file headers.
    """
    session = requests.Session()
    if api_key:
        session.headers["X-Api-Key"] = api_key
    return session


def _quarantine_payload(records, fname, quarantine_dir="quarantine"):
    """Write records that could not be parsed to the quarantine directory."""
    os.makedirs(quarantine_dir, exist_ok=True)
    qpath = os.path.join(quarantine_dir, os.path.basename(fname) + ".json")
    with open(qpath, "w", encoding="utf-8") as f:
        json.dump(records, f)
    return qpath


def _get_json(session, url, max_attempt=MAX_ATTEMPT, timeout=REQUEST_TIMEOUT):
    """GET a JSON document with bounded retries for transient failures.

    Parameters
    ----------
    session : requests.Session
        Session used for the request.
    url : str
        Fully formed request URL.
    max_attempt : int, optional
        Maximum number of attempts for connection errors, timeouts and 5xx.
    timeout : float, optional
        Request timeout in seconds.

    Returns
    -------
    dict
        Decoded JSON body.

    Raises
    ------
    UsgsThrottleError
        On HTTP 403 or 429.
    UsgsRequestError
        On other HTTP errors, an invalid JSON body, or when retries are exhausted.
    """
    last_exc = None
    for attempt in range(1, max_attempt + 1):
        try:
            response = session.get(url, timeout=timeout)
        except (requests.ConnectionError, requests.Timeout) as exc:
            last_exc = exc
            logger.warning(f"USGS request attempt {attempt} failed ({exc}): {url}")
            if attempt < max_attempt:
                time.sleep(RETRY_WAIT * 2 ** (attempt - 1))
            continue

        if response.status_code in (403, 429):
            retry_after = getattr(response, "headers", {}).get("Retry-After")
            hint = "" if "X-Api-Key" in getattr(session, "headers", {}) else f" Set {API_KEY_ENV} for a higher limit."
            raise UsgsThrottleError(
                f"USGS throttled the request (HTTP {response.status_code}, "
                f"retry after {retry_after} s).{hint} {url}"
            )
        if response.status_code >= 500:
            last_exc = UsgsRequestError(f"HTTP {response.status_code}: {url}")
            logger.warning(
                f"USGS request attempt {attempt} got HTTP {response.status_code}: {url}"
            )
            if attempt < max_attempt:
                time.sleep(RETRY_WAIT * 2 ** (attempt - 1))
            continue
        if response.status_code >= 400:
            try:
                description = response.json().get("description", response.text)
            except ValueError:
                description = response.text
            raise UsgsRequestError(
                f"HTTP {response.status_code} ({description}): {url}"
            )
        try:
            return response.json()
        except ValueError as exc:
            raise UsgsRequestError(f"Response was not valid JSON: {url}") from exc
    raise UsgsRequestError(f"USGS request failed after {max_attempt} attempts: {url}") from last_exc


def fetch_features(session, url, max_pages=MAX_PAGES):
    """Fetch every page of an OGC items query by following ``next`` links.

    Parameters
    ----------
    session : requests.Session
        Session used for the requests.
    url : str
        First-page URL.
    max_pages : int, optional
        Guard against a paging loop.

    Returns
    -------
    list of dict
        Feature ``properties`` from all pages, in response order.
    """
    records = []
    for page in range(1, max_pages + 1):
        logger.debug(f"USGS query page {page}: {url}")
        data = _get_json(session, url)
        features = data.get("features")
        if features is None:
            raise UsgsRequestError(f"Response has no 'features' member: {url}")
        records.extend(feat.get("properties", {}) for feat in features)
        logger.debug(f"Page {page} returned {len(features)} records")
        url = next(
            (link["href"] for link in data.get("links", []) if link.get("rel") == "next"),
            None,
        )
        if url is None:
            return records
    raise UsgsRequestError(f"Exceeded {max_pages} pages for query")


@functools.lru_cache(maxsize=4)
def _time_zone_codes(api_key=None):
    """USGS time zone abbreviations mapped to their properties."""
    url = f"{OGC_BASE}/time-zone-codes/items?" + urlencode(
        {"f": "json", "limit": 1000, "skipGeometry": "true"}
    )
    with _new_session(api_key) as session:
        records = fetch_features(session, url)
    return {rec["id"]: rec for rec in records}


@functools.lru_cache(maxsize=512)
def fetch_site_info(agency_id, api_key=None):
    """Site name, location and standard-time offset for one USGS site.

    Parameters
    ----------
    agency_id : str
        USGS site number without the ``USGS-`` prefix.
    api_key : str, optional
        USGS API key sent in the ``X-Api-Key`` header.

    Returns
    -------
    dict
        Keys ``properties`` (monitoring location properties), ``coordinates``
        (``[lon, lat]`` or None) and ``time_zone`` (time zone code properties).
    """
    url = f"{OGC_BASE}/monitoring-locations/items/USGS-{agency_id}?f=json"
    with _new_session(api_key) as session:
        data = _get_json(session, url)
    props = data.get("properties", {})
    tz_abbrev = props.get("time_zone_abbreviation")
    tz_codes = _time_zone_codes(api_key)
    if tz_abbrev not in tz_codes:
        raise UsgsRequestError(
            f"Unknown time zone {tz_abbrev!r} for USGS site {agency_id}"
        )
    geometry = data.get("geometry") or {}
    return {
        "properties": props,
        "coordinates": geometry.get("coordinates"),
        "time_zone": tz_codes[tz_abbrev],
    }


@functools.lru_cache(maxsize=512)
def fetch_site_series(agency_id, statistic_id=INSTANTANEOUS_STATISTIC_ID, api_key=None):
    """Time series metadata for every parameter at one site.

    One request per site (cached) keeps the request count within the
    USGS rate limit; callers select a parameter with :func:`series_for_param`.

    Parameters
    ----------
    agency_id : str
        USGS site number without the ``USGS-`` prefix.
    statistic_id : str, optional
        USGS statistic code; ``00011`` selects instantaneous series.
    api_key : str, optional
        USGS API key sent in the ``X-Api-Key`` header.

    Returns
    -------
    tuple of dict
        Metadata properties of each time series with the given statistic.
    """
    url = f"{OGC_BASE}/time-series-metadata/items?" + urlencode(
        {
            "f": "json",
            "limit": 1000,
            "skipGeometry": "true",
            "monitoring_location_id": f"USGS-{agency_id}",
            "statistic_id": statistic_id,
        }
    )
    with _new_session(api_key) as session:
        return tuple(fetch_features(session, url))


def series_for_param(site_series, param):
    """Select one parameter's series as ``time_series_id`` -> metadata."""
    code = f"{int(param):05d}"
    return {rec["id"]: rec for rec in site_series if rec.get("parameter_code") == code}


def standard_offset(site_info):
    """Fixed standard-time offset of a site as a ``datetime.timezone``."""
    offset = site_info["time_zone"]["time_zone_utc_offset"]
    sign = -1 if offset.startswith("-") else 1
    hours, minutes = offset.lstrip("+-").split(":")
    return dt.timezone(sign * dt.timedelta(hours=int(hours), minutes=int(minutes)))


def request_window(start, end, tz):
    """Request bounds matching the legacy NWIS day semantics.

    The legacy service treated ``start`` and ``end`` as whole local days with
    ``end`` inclusive. The window runs from local standard midnight of
    ``start`` to local standard midnight after ``end``.

    Returns
    -------
    tuple of pandas.Timestamp
        UTC start (inclusive) and end (exclusive).
    """
    s = pd.Timestamp(dt.datetime.combine(start.date(), dt.time(), tzinfo=tz))
    e = pd.Timestamp(
        dt.datetime.combine(end.date() + dt.timedelta(days=1), dt.time(), tzinfo=tz)
    )
    if s >= e:
        raise ValueError(f"start {start} is after end {end}")
    return s.tz_convert("UTC"), e.tz_convert("UTC")


def year_chunks(win_start, win_end, tz, years=YEARS_PER_CHUNK):
    """Split a window at local-standard January 1 boundaries.

    The continuous collection rejects time envelopes over 1100 days, so
    requests cover at most ``years`` calendar years (3 years <= 1096 days).

    Parameters
    ----------
    win_start, win_end : pandas.Timestamp
        Window bounds (UTC, end exclusive).
    tz : datetime.timezone
        Site standard-time offset used to place the year boundaries.
    years : int, optional
        Calendar years per chunk.

    Returns
    -------
    list of tuple
        Consecutive ``(start, end)`` pairs (end exclusive) covering the window.
    """
    local_start = win_start.tz_convert(tz)
    local_end = win_end.tz_convert(tz)
    chunks = []
    cursor = local_start
    while cursor < local_end:
        boundary = pd.Timestamp(dt.datetime(cursor.year + years, 1, 1, tzinfo=tz))
        chunk_end = min(boundary, local_end)
        chunks.append((cursor.tz_convert("UTC"), chunk_end.tz_convert("UTC")))
        cursor = chunk_end
    return chunks


def _interval(start, end):
    """OGC ``time`` interval for ``[start, end)``; the API end bound is inclusive."""
    last = end - pd.Timedelta(seconds=1)
    return f"{start:%Y-%m-%dT%H:%M:%SZ}/{last:%Y-%m-%dT%H:%M:%SZ}"


def build_continuous_query(agency_id, param, start, end, limit=PAGE_LIMIT):
    """First-page URL for continuous values of one site and parameter.

    Parameters
    ----------
    agency_id : str
        USGS site number without the ``USGS-`` prefix.
    param : str or int
        USGS parameter code.
    start, end : pandas.Timestamp
        UTC bounds, end exclusive. Must span no more than 1100 days.
    limit : int, optional
        Records per page.

    Returns
    -------
    str
        Request URL.
    """
    params = {
        "f": "json",
        "limit": limit,
        "properties": "time_series_id,time,value,approval_status,qualifier",
        "skipGeometry": "true",
        "monitoring_location_id": f"USGS-{agency_id}",
        "parameter_code": f"{int(param):05d}",
        "statistic_id": INSTANTANEOUS_STATISTIC_ID,
        "time": _interval(start, end),
    }
    return f"{OGC_BASE}/continuous/items?" + urlencode(params)


def build_daily_query(agency_id, param, start, end, limit=PAGE_LIMIT):
    """First-page URL for daily mean values of one site and parameter.

    ``start`` and ``end`` are inclusive dates.
    """
    params = {
        "f": "json",
        "limit": limit,
        "properties": "time,value",
        "skipGeometry": "true",
        "monitoring_location_id": f"USGS-{agency_id}",
        "parameter_code": f"{int(param):05d}",
        "statistic_id": DAILY_MEAN_STATISTIC_ID,
        "time": f"{start:%Y-%m-%d}T00:00:00Z/{end:%Y-%m-%d}T00:00:00Z",
    }
    return f"{OGC_BASE}/daily/items?" + urlencode(params)


def method_description(series_meta):
    """Rebuild the legacy NWIS ``methodDescription`` for a time series.

    The legacy text was ``"<sublocation>, [<web description>]"`` with either
    part omitted when absent.
    """
    parts = []
    if series_meta.get("sublocation_identifier"):
        parts.append(series_meta["sublocation_identifier"])
    if series_meta.get("web_description"):
        parts.append(f"[{series_meta['web_description']}]")
    return ", ".join(parts)


def flag_string(approval_status, qualifier):
    """Translate OGC approval status and qualifiers to the legacy NWIS string.

    Parameters
    ----------
    approval_status : str or None
        ``"Approved"`` or ``"Provisional"``.
    qualifier : str, list of str or None
        OGC qualifier codes.

    Returns
    -------
    str
        Comma separated codes, e.g. ``"A"``, ``"P,e"`` or ``"P,***"``.
        Qualifiers without a known legacy equivalent are passed through
        unchanged so that downstream readers treat them as unaccepted; the
        fetch layer logs a warning for them (see :func:`unmapped_qualifiers`).
    """
    codes = []
    if approval_status:
        codes.append(APPROVAL_CODES.get(approval_status, approval_status))
    if qualifier:
        quals = [qualifier] if isinstance(qualifier, str) else list(qualifier)
        for q in quals:
            if q in SUPPRESSED_QUALIFIERS:
                continue
            codes.append(QUALIFIER_CODES.get(q, q))
    return ",".join(codes)


def unmapped_qualifiers(records):
    """Qualifier codes in ``records`` that have no legacy equivalent.

    Parameters
    ----------
    records : list of dict
        Feature properties, each with an optional ``qualifier`` (string or list).

    Returns
    -------
    list of str
        Sorted qualifier codes that are neither in ``QUALIFIER_CODES`` nor
        ``SUPPRESSED_QUALIFIERS``. :func:`flag_string` passes these through
        unchanged.
    """
    unknown = set()
    for rec in records:
        qualifier = rec.get("qualifier")
        if not qualifier:
            continue
        quals = [qualifier] if isinstance(qualifier, str) else qualifier
        unknown.update(q for q in quals if q not in QUALIFIER_CODES and q not in SUPPRESSED_QUALIFIERS)
    return sorted(unknown)


def continuous_frame(records, tz):
    """Arrange continuous records as one value/qualifier column pair per series.

    Parameters
    ----------
    records : list of dict
        Feature properties with ``time_series_id``, ``time``, ``value``,
        ``approval_status`` and ``qualifier``.
    tz : datetime.timezone
        Site standard-time offset for the index.

    Returns
    -------
    pandas.DataFrame
        Index ``dateTime`` in site standard time, string columns
        ``<series_id>_value`` and ``<series_id>_qualifiers`` ordered by series id.

    Notes
    -----
    The legacy NWIS service never reported seconds, but the new API occasionally
    stamps readings a few seconds off the minute (e.g. ``10:45:24``). Times are
    truncated to the minute to match. When several records of one series fall in the
    same minute, a record with a value wins over one without, then the latest.
    """
    df = pd.DataFrame.from_records(
        records, columns=["time_series_id", "time", "value", "approval_status", "qualifier"]
    )
    df["dateTime"] = pd.to_datetime(df["time"], utc=True).dt.tz_convert(tz)
    df["_exact"] = df["dateTime"]
    df["dateTime"] = df["dateTime"].dt.floor("min")
    df["qualifiers"] = [
        flag_string(a, q) for a, q in zip(df["approval_status"], df["qualifier"])
    ]
    df["value"] = df["value"].astype(object)
    frames = []
    for ts_id in sorted(df["time_series_id"].unique()):
        sub = df.loc[df["time_series_id"] == ts_id, ["dateTime", "value", "qualifiers", "_exact"]]
        sub = sub.assign(_has_value=sub["value"].notna()).sort_values(["dateTime", "_has_value", "_exact"])
        sub = sub.drop_duplicates(subset="dateTime", keep="last").set_index("dateTime")[["value", "qualifiers"]]
        sub.columns = [f"{ts_id}_value", f"{ts_id}_qualifiers"]
        frames.append(sub)
    result = pd.concat(frames, axis=1).sort_index()
    result.index.name = "dateTime"
    return result


def continuous_metadata(site_info, agency_id, param, series_meta, ts_ids, query):
    """Header metadata in the shape written by the legacy NWIS parser."""
    props = site_info["properties"]
    tzinfo = site_info["time_zone"]
    coords = site_info["coordinates"] or [None, None]
    uses_dst = props.get("uses_daylight_savings") == "Y"
    tz_label = tzinfo["id"]
    tz_offset = tzinfo["time_zone_utc_offset"]
    first = series_meta[ts_ids[0]] if ts_ids and ts_ids[0] in series_meta else {}
    param_code = f"{int(param):05d}"
    source_info = {
        "siteName": props.get("monitoring_location_name"),
        "siteCode": [
            {"value": str(agency_id), "network": "NWIS", "agencyCode": props.get("agency_code", "USGS")}
        ],
        "timeZoneInfo": {
            "defaultTimeZone": {"zoneOffset": tz_offset, "zoneAbbreviation": tz_label},
            "daylightSavingsTimeZone": {
                "zoneOffset": tzinfo.get("time_zone_daylight_savings_utc_offset"),
                "zoneAbbreviation": tzinfo.get("time_zone_daylight_savings_time_code"),
            },
            "siteUsesDaylightSavingsTime": uses_dst,
            "parseNoteDWR": f"Timestamps converted to {tz_label}. siteUsesDaylightSavingsTime not relevant.",
        },
        "geoLocation": {
            "geogLocation": {"srs": "EPSG:4326", "latitude": coords[1], "longitude": coords[0]}
        },
        "monitoring_location_id": f"USGS-{agency_id}",
        "data_source": query,
    }
    variables = {
        "variableCode": [{"value": param_code, "network": "NWIS"}],
        "variableName": first.get("parameter_name"),
        "variableDescription": first.get("parameter_description"),
        "unit": {"unitCode": first.get("unit_of_measure")},
        "statistic_id": INSTANTANEOUS_STATISTIC_ID,
    }
    sublocations = []
    for ts_id in ts_ids:
        if ts_id not in series_meta:
            logger.warning(f"No time-series metadata for series {ts_id} at USGS site {agency_id}")
        sublocations.append(
            {
                "subloc": ts_id,
                "site_code": str(agency_id),
                "method_description": method_description(series_meta.get(ts_id, {})),
            }
        )
    return {
        "format_modifier": "parse-usgs-json",
        "source_info": source_info,
        "variables": variables,
        "sublocations": sublocations,
        "time_zone": tz_label,
        "time_zone_offset": tz_offset,
        "variable_code": param_code,
    }


def daily_frame(records):
    """Daily records as a single numeric ``value`` column indexed by date."""
    df = pd.DataFrame.from_records(records, columns=["time", "value"])
    df = df.dropna(subset=["time"])
    df["datetime"] = pd.to_datetime(df["time"], errors="raise")
    df["value"] = pd.to_numeric(df["value"], errors="coerce")
    df = df.sort_values("datetime").set_index("datetime")[["value"]]
    return df


def _output_path(dest_dir, row, start, endfile):
    meta = {
        "source": "usgs",
        "station_id": row.station_id,
        "subloc": None,
        "agency_id": row.agency_id,
        "param": row.param,
        "syear": str(start.year),
        "eyear": str(endfile),
    }
    return os.path.join(dest_dir, meta_to_filename(meta, repo="raw").lower())


def _fetch_continuous(session, row, start, end, api_key=None):
    """Fetch continuous records for one request row.

    Every USGS time series of the parameter at the site (for example the upper
    and lower sensors) is returned as its own column pair in one frame.

    Returns
    -------
    tuple
        ``(records, frame, metadata)``; ``records`` is empty when there is no data.
    """
    agency_id = row.agency_id
    param = row.src_var_id
    series_meta = series_for_param(fetch_site_series(agency_id, api_key=api_key), param)
    if not series_meta:
        return [], None, None
    site_info = fetch_site_info(agency_id, api_key=api_key)
    tz = standard_offset(site_info)
    win_start, win_end = request_window(start, end, tz)

    # Skip years outside every series' period of record.
    begins = [pd.Timestamp(m["begin"]) for m in series_meta.values() if m.get("begin")]
    ends = [pd.Timestamp(m["end"]) for m in series_meta.values() if m.get("end")]
    chunks = year_chunks(win_start, win_end, tz)
    if begins and ends:
        por_start, por_end = min(begins), max(ends)
        chunks = [(s, e) for s, e in chunks if e > por_start and s <= por_end]

    records = []
    first_query = None
    for s, e in chunks:
        query = build_continuous_query(agency_id, param, s, e)
        first_query = first_query or query
        chunk_records = fetch_features(session, query)
        logger.debug(f"{row.station_id} {param} {s:%Y}: {len(chunk_records)} records")
        records.extend(chunk_records)
    if not records:
        return [], None, None

    unknown = unmapped_qualifiers(records)
    if unknown:
        logger.warning(
            f"Unmapped USGS qualifier(s) {unknown} for station {row.station_id} {row.param} ({param}); "
            "written unchanged, so readers will mask values flagged with them. "
            "Add them to QUALIFIER_CODES if they have a legacy NWIS equivalent."
        )

    frame = continuous_frame(records, tz)
    ts_ids = sorted({rec["time_series_id"] for rec in records})
    meta = continuous_metadata(site_info, agency_id, param, series_meta, ts_ids, first_query)
    return records, frame, meta


def _fetch_daily(session, row, start, end, api_key=None):
    """Fetch daily mean records for one request row."""
    query = build_daily_query(row.agency_id, row.src_var_id, start, end)
    records = fetch_features(session, query)
    if not records:
        return [], None, None
    meta = {
        "format_modifier": "parse-usgs-daily-json",
        "data_source": query,
        "agency": "usgs",
        "source": "usgs",
        "station_id": row.station_id,
        "agency_id": row.agency_id,
        "param": row.param,
        "src_var_id": row.src_var_id,
        "statistic_id": DAILY_MEAN_STATISTIC_ID,
    }
    return records, daily_frame(records), meta


def download_station(row, dest_dir, start, end, endfile, overwrite, daily=False, api_key=None):
    """Download and write one station/parameter-code request.

    Parameters
    ----------
    row : pandas.Series
        Request row with ``station_id``, ``agency_id``, ``param`` and ``src_var_id``.
    dest_dir : str or path-like
        Destination directory.
    start, end : datetime.datetime
        Requested days (inclusive) in site standard time.
    endfile : int
        End year token for the file name (9999 when open-ended).
    overwrite : bool
        If False, an existing file is skipped.
    daily : bool, optional
        If True, request daily means instead of continuous values.
    api_key : str, optional
        USGS API key sent in the ``X-Api-Key`` header. None means anonymous.

    Returns
    -------
    dict
        Result record with ``found``, ``skipped`` and ``reason``
        (``success``, ``exists``, ``no_data``, ``request_failed`` or ``parse_failed``).

    Raises
    ------
    UsgsThrottleError
        When USGS rate limits the request.
    """
    station = row.station_id
    paramname = row.param
    param = row.src_var_id
    path = _output_path(dest_dir, row, start, endfile)
    result = {
        "station": station,
        "paramname": paramname,
        "param_code": param,
        "semantic_key": (station, paramname),
        "path": path,
        "found": False,
        "skipped": False,
        "reason": None,
    }
    if os.path.exists(path) and not overwrite:
        logger.info(f"Skipping existing station because file exists: {path}")
        result["skipped"] = True
        result["reason"] = "exists"
        return result

    fetch = _fetch_daily if daily else _fetch_continuous
    with _new_session(api_key) as session:
        try:
            records, frame, meta = fetch(session, row, start, end, api_key=api_key)
        except UsgsThrottleError:
            raise
        except UsgsRequestError as exc:
            logger.error(f"Request failed for station {station} {paramname} ({param}): {exc}")
            result["reason"] = "request_failed"
            return result

    if not records:
        logger.debug(f"No data for station {station} {paramname} ({param})")
        result["reason"] = "no_data"
        return result

    try:
        logger.info(f"Writing USGS data: {path} param {param}")
        write_ts_csv(frame, path, meta, chunk_years=False)
    except Exception as exc:
        qpath = _quarantine_payload(records, path)
        logger.error(
            f"Writing {station} {paramname} ({param}) failed ({exc}). Records quarantined to {qpath}"
        )
        if os.path.exists(path):
            os.remove(path)
        result["reason"] = "parse_failed"
        return result

    result["found"] = True
    result["reason"] = "success"
    return result


def download_candidates(rows, dest_dir, start, end, endfile, overwrite, daily=False, api_key=None):
    """Try alternative USGS parameter codes for one station/parameter in order.

    All codes for a project parameter write to the same file, so codes are
    tried in ``variable_mappings.csv`` order and the first one with data wins.
    This keeps the choice deterministic when several codes have data
    (e.g. ``elev`` as gage height 00065 and NAVD elevation 63160).

    Parameters
    ----------
    rows : pandas.DataFrame
        Request rows for a single ``(station_id, param)``, in preference order.
    dest_dir, start, end, endfile, overwrite, daily
        As for :func:`download_station`.

    Returns
    -------
    list of dict
        Result records for the codes that were tried.
    """
    results = []
    for _, row in rows.iterrows():
        result = download_station(row, dest_dir, start, end, endfile, overwrite, daily, api_key)
        results.append(result)
        if result["found"] or result["skipped"]:
            break
    return results


def usgs_download(
    stations, dest_dir, start, end=None, param=None, overwrite=False, max_workers=4, daily=False, api_key=None
):
    """Download USGS continuous (or daily) data for a station request table.

    Parameters
    ----------
    stations : pandas.DataFrame
        Normalized request with ``station_id``, ``agency_id``, ``param`` and
        ``src_var_id``. Rows sharing a ``param`` are alternative USGS parameter
        codes, tried in row order until one returns data (see
        :func:`download_candidates`). All USGS time series of a parameter at a
        site (e.g. upper and lower sensors) are written to one file, one column
        pair per series; ``usgs_multi`` separates sublocations later.
    dest_dir : str or path-like
        Destination directory, created if missing.
    start : datetime.datetime
        First requested day.
    end : datetime.datetime, optional
        Last requested day (inclusive). Defaults to now, with ``9999`` as the
        file name end year.
    param : str, optional
        Unused; kept for the ``populate_repo`` downloader signature.
    overwrite : bool, optional
        If False, existing files are skipped.
    max_workers : int, optional
        Number of concurrent station requests.
    daily : bool, optional
        If True, download daily means from the ``daily`` collection.
    api_key : str, optional
        USGS API key. Defaults to the ``USGS_API_KEY`` environment variable.
        Without a key, requests use the anonymous rate limit (about 1000
        requests per hour per IP address); a key raises that limit. The key is
        sent in the ``X-Api-Key`` header and never appears in URLs, logs or
        output files. Request one at https://api.waterdata.usgs.gov/signup/.

    Returns
    -------
    list of dict
        One result record per parameter code tried (see :func:`download_station`).

    Raises
    ------
    UsgsThrottleError
        If USGS rate limits a request; remaining requests are cancelled.
    """
    if end is None:
        end = dt.datetime.now()
        endfile = 9999
    else:
        endfile = end.year
    if start > end:
        raise ValueError(f"start {start} is after end {end}")
    os.makedirs(dest_dir, exist_ok=True)
    api_key = resolve_api_key(api_key)
    if api_key is None:
        logger.info(f"{API_KEY_ENV} is not set; using the USGS anonymous rate limit.")

    stations = stations.drop_duplicates(subset=["station_id", "agency_id", "param", "src_var_id"])
    is_qual = stations["param"].astype(str).str.startswith("qual")

    results = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = []
        for _, rows in stations.loc[~is_qual].groupby(["station_id", "param"], sort=False):
            futures.append(
                executor.submit(
                    download_candidates, rows, dest_dir, start, end, endfile, overwrite, daily, api_key
                )
            )
        for _, row in stations.loc[is_qual].iterrows():
            # Water-quality samples are not in the continuous collection.
            futures.append(
                executor.submit(
                    download_nwis.download_station, row, dest_dir, start, end, param, overwrite, endfile
                )
            )
        for future in concurrent.futures.as_completed(futures):
            try:
                outcome = future.result()
            except UsgsThrottleError:
                executor.shutdown(wait=False, cancel_futures=True)
                raise
            except Exception as exc:
                logger.error(f"Exception occurred during download: {exc}")
                continue
            results.extend(outcome if isinstance(outcome, list) else [outcome])

    grouped = {}
    for result in results:
        if result is not None:
            grouped.setdefault(result["semantic_key"], []).append(result)

    no_data = []
    failures = []
    for key, group in grouped.items():
        if any(item.get("found") for item in group):
            codes = [str(item["param_code"]) for item in group if item.get("found")]
            logger.debug(f"Semantic success for {key} via code(s): {', '.join(codes)}")
            continue
        if all(item.get("skipped") for item in group):
            continue
        codes = sorted(str(item["param_code"]) for item in group)
        if any(item.get("reason") in ("request_failed", "parse_failed") for item in group):
            failures.append(key)
        else:
            logger.info(f"No data found for station={key[0]} param={key[1]} codes={codes}")
            no_data.append(key)

    if no_data or failures:
        logger.info("Failed query stations:")
        for key in no_data + failures:
            logger.info(key)
    else:
        logger.info("No failed stations")
    if failures:
        logger.error(f"Request or parse errors for: {failures}")
    return results


def download_usgs(dest_dir, start, end, param, stations, overwrite, stationfile, daily=False, api_key=None):
    """Resolve a station request and download it from the USGS OGC API.

    Parameters
    ----------
    dest_dir : str
        Destination directory.
    start : str
        Start date, e.g. ``2024-01-01`` or ``2024-01-01 14:00`` (the day is used).
    end : str or None
        End date (inclusive day). None means now.
    param : str or None
        Project parameter name (``flow``, ``elev``, ``temp``, ...).
    stations : sequence of str
        Station ids; mutually exclusive with ``stationfile``.
    overwrite : bool
        Overwrite existing files.
    stationfile : sequence of str
        At most one CSV with a ``station_id`` (and optionally ``param``) column.
    daily : bool, optional
        Download daily means instead of continuous values.
    api_key : str, optional
        USGS API key. Defaults to the ``USGS_API_KEY`` environment variable
        (see :func:`usgs_download`).
    """
    stime = pd.Timestamp(start).to_pydatetime()
    etime = pd.Timestamp(end).to_pydatetime() if end else None

    station_input = stationfile_or_stations(stationfile, stations)
    if isinstance(station_input, str):
        req = pd.read_csv(station_input, sep=",", comment="#", header=0)
        df = normalize_station_request(stationframe=req, param=param, default_subloc=None)
    else:
        df = normalize_station_request(stationlist=station_input, param=param, default_subloc=None)
    df = attach_agency_id(df, repo_name="formatted", agency_id_col="agency_id")
    df = attach_src_var_id(df, dstore_config.config_file("variable_mappings"), source="usgs")
    usgs_download(df, dest_dir, stime, etime, param, overwrite, daily=daily, api_key=api_key)


@click.command()
@click.help_option("-h", "--help")
@click.option("--dest", "dest_dir", default="usgs_download", help="Destination directory for downloaded files.")
@click.option("--start", required=True, help="Start date, format 2009-03-31 (time of day is ignored).")
@click.option("--end", default=None, help="End date (inclusive), format 2009-03-31. Defaults to now.")
@click.option(
    "--param",
    default=None,
    help="Parameter name (e.g. flow, elev, temp, ec), mapped to USGS codes through variable_mappings.csv.",
)
@click.option(
    "--stations",
    multiple=True,
    default=None,
    help="Registry id of one or more stations.",
)
@click.option(
    "--overwrite",
    is_flag=True,
    default=False,
    help="Overwrite existing files (if False they will be skipped, presumably for speed)",
)
@click.option("--daily", is_flag=True, default=False, help="Download daily means instead of continuous data.")
@click.option("--logdir", type=click.Path(path_type=Path), default="logs")
@click.option("--debug", is_flag=True)
@click.option("--quiet", is_flag=True)
@click.argument("stationfile", nargs=-1)
def download_usgs_cli(dest_dir, start, end, param, stations, overwrite, daily, stationfile, logdir, debug, quiet):
    """Download USGS continuous data from the USGS Water Data OGC API.

    Set the USGS_API_KEY environment variable to use a USGS API key for a
    higher rate limit; without it the anonymous limit applies.
    """
    level, console = resolve_loglevel(debug=debug, quiet=quiet)
    configure_logging(
        package_name="dms_datastore",
        level=level,
        console=console,
        logdir=logdir,
        logfile_prefix="download_usgs",
    )
    download_usgs(
        dest_dir=dest_dir,
        start=start,
        end=end,
        param=param,
        stations=stations,
        overwrite=overwrite,
        stationfile=stationfile,
        daily=daily,
    )


if __name__ == "__main__":
    download_usgs_cli()
