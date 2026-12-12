#!/usr/bin/env python
# -*- coding: utf-8 -*-
import concurrent.futures
import glob
import re
import os
import sys
import traceback
import click
import pandas as pd
from dms_datastore.read_ts import *
from dms_datastore.write_ts import *
from dms_datastore.filename import interpret_fname, meta_to_filename, naming_spec
from dms_datastore.dstore_config import config_file, station_dbase
from dms_datastore.logging_config import configure_logging, resolve_loglevel
import logging
from pathlib import Path
from collections import defaultdict
import warnings
from dms_datastore.read_multi import _apply_freq_resolution, _series_freq_label
from vtools.functions.merge import ts_merge

logger = logging.getLogger(__name__)


__all__ = [
    "reformat",
    "reformat_main",
    "block_bounds",
    "cdec_unit",
    "ncro_unit",
    "infer_internal_meta_for_file",
]


def block_bounds(ts, block_size):
    firstyr = ts.first_valid_index().year
    lastyr = ts.last_valid_index().year
    # Get a number that is "neat" w.r.t. block size
    neat_lower_bound = int(block_size * (firstyr // block_size))
    neat_upper_bound = int(block_size * (lastyr // block_size))
    bounds = []
    for bound in range(neat_lower_bound, neat_upper_bound + 1, block_size):
        lo = max(firstyr, bound)
        hi = min(lastyr, bound + block_size - 1)
        hi = bound + block_size - 1
        bounds.append((lo, hi))
    return bounds


def test_block_size():
    dr = pd.date_range(pd.Timestamp(2003, 10, 1), freq="H", periods=200000)
    data = np.arange(0.0, 200000.0)
    df = pd.DataFrame(data=data, index=dr)
    trial = df["20090301":"20130101"]
    print("***")
    print(trial)
    print(block_bounds(trial, 5))
    print("***")
    trial = df["20100301":"20110101"]
    print(trial)
    print(block_bounds(trial, 1))
    print("***")
    trial = df["20100301":"20150201"]
    print(trial)
    print(block_bounds(trial, 1))


variable_mappings = None


def _ordered_unique(seq):
    out = []
    for x in seq:
        if x not in out:
            out.append(x)
    return out


def reformat_freq_resolver_from_labels(freq_labels):
    """Choose a frequency reconciliation policy for ordered inputs.

    Parameters
    ----------
    freq_labels : iterable of str
        Frequency labels in effective order, such as the instrument intervals
        in a DES plan or the frequencies of raw files.

    Returns
    -------
    str or None
        Resolver name, or ``None`` if there is at most one distinct frequency.

    Raises
    ------
    ValueError
        If the input sequence has no supported transition.

    Notes
    -----
    Supported transitions:

    - h -> 6min      : resolve to 6min using asfreq (no interpolation)
    - 10min -> 15min : resolve to 15min with interpolation
    - 20min -> 15min : resolve to 15min with interpolation
    - h -> 15min     : resolve to 15min with interpolation

    - h/D mix        : warn and resolve to D using asfreq
    - 15min/D mix    : warn and resolve to D using asfreq

    Any other combination is considered ambiguous and raises an error.
    """
    sig = _ordered_unique(freq_labels)

    if len(sig) <= 1:
        return None

    if sig == ["h", "6min"]:
        return "as_freq_finer"

    if sig == ["10min", "15min"]:
        return "interp_to_latest"

    if sig == ["20min", "15min"]:
        return "interp_to_latest"

    if sig == ["h", "15min"]:
        return "interp_to_finer"

    if set(sig) == {"h", "D"}:
        warnings.warn(
            f"Mixed hourly/daily frequencies detected ({sig}); resolving to daily with asfreq.",
            stacklevel=2,
        )
        return "as_freq_coarser"

    if set(sig) == {"15min", "D"}:
        warnings.warn(
            f"Mixed 15min/daily frequencies detected ({sig}); resolving to daily with asfreq.",
            stacklevel=2,
        )
        return "as_freq_coarser"

    raise ValueError(
        f"Unrecognized frequency transition sequence {sig}. "
        "Add an explicit rule to reformat_freq_resolver_from_labels()."
    )


def reformat_freq_resolver(items):
    """
    Wrapper that derives the ordered frequency signature from resolver items.
    """
    freq_labels = [item["freq_label"] for item in items]
    return reformat_freq_resolver_from_labels(freq_labels)


def infer_unit(fname, param, src):
    global variable_mappings
    if variable_mappings is None:
        variablemapfile = config_file("variable_mappings")
        variable_mappings = pd.read_csv(variablemapfile, header=0, comment="#")
    thisvar = variable_mappings.loc[
        (variable_mappings.var_name == param) & (variable_mappings.src_name == src), :
    ]



DES_METADATA_CAVEAT = (
    "Transitions metadata (such as instruments, sublocations, and agency-specific "
    "details) over the lifetime of a series may not be resolved in time. "
    "Metadata from the last original raw file covering a year is used for that year's shard."
)


def raw_data_key_from_meta(meta):
    """
    Grouping key for raw files that should become one formatted logical series.
    """
    return (
        meta["source"],
        meta["station_id"],
        meta.get("subloc"),
        meta["param"],
    )


def _years_covered_by_valid_data(ts):
    """
    Years touched by non-NaN data in a normalized time series.
    """
    if ts is None or ts.empty:
        return []

    if isinstance(ts, pd.Series):
        valid = ts.notna()
    else:
        valid = ts.notna().any(axis=1)

    if not valid.any():
        return []

    years = pd.Index(ts.index[valid]).year
    return sorted(pd.Index(years).unique().tolist())


def _history_entry_for_year(history, year):
    """Find the last instrument period that began by the end of a year.

    Parameters
    ----------
    history : list of dict
        Instrument periods in time order, each with a ``start`` timestamp.
    year : int
        Calendar year to label.

    Returns
    -------
    dict or None
        Last matching period, or ``None`` if none had begun.
    """
    year_end = pd.Timestamp(year=int(year), month=12, day=31, hour=23, minute=59)
    chosen = None
    for entry in history:
        if pd.Timestamp(entry["start"]) <= year_end:
            chosen = entry
    return chosen


def build_des_year_metadata(raw_files, caveat_text=DES_METADATA_CAVEAT):
    """Choose yearly shard metadata for a grouped DES logical series.

    The last raw file in sorted path order with valid data in a year supplies
    that year's metadata. If it carries ``agency_instrument_history``,
    ``unit`` and ``agency_unit`` describe the last instrument period that
    began by the end of the year.

    Parameters
    ----------
    raw_files : sequence of path-like
        Raw files for one DES series, with names that sort in effective order.
    caveat_text : str, optional
        Note included in each output header about metadata time precision.

    Returns
    -------
    dict
        Metadata dictionaries keyed by calendar year.

    Raises
    ------
    ValueError
        If no files are supplied or no yearly metadata can be derived.
    """
    if not raw_files:
        raise ValueError("raw_files may not be empty")

    year_meta = {}

    # lexical order is chronological after rename/rationalize
    for fpath in sorted(raw_files):
        meta = infer_internal_meta_for_file(fpath)
        ts = read_ts(fpath, force_regular=True)
        years = _years_covered_by_valid_data(ts)
        history = meta.get("agency_instrument_history")

        for yr in years:
            chosen = dict(meta)
            chosen["metadata_time_precision_caveat"] = caveat_text
            entry = _history_entry_for_year(history, yr) if history else None
            if entry is not None:
                chosen["unit"] = entry["unit"]
                chosen["agency_unit"] = entry["agency_unit"]
            year_meta[int(yr)] = chosen

    if not year_meta:
        raise ValueError("No yearly metadata could be derived from raw files")

    return year_meta
def merge_grouped_raw_des(raw_files):
    """Read, reconcile, and merge raw files for one DES logical series.

    Later files in sorted path order have priority in overlaps. Their
    frequencies are reconciled in that same order. This step merges files,
    not instruments.

    Parameters
    ----------
    raw_files : sequence of path-like
        Raw files for one DES series, with names that sort in effective order.

    Returns
    -------
    pandas.DataFrame or None
        Merged readings, or ``None`` if no file has sufficient valid data.
    """
    if not raw_files:
        raise ValueError("raw_files may not be empty")

    items = []

    for fpath in sorted(raw_files):
        ts = read_ts(fpath, force_regular=True)
        ts.index.name = "datetime"
        ts.sort_index(inplace=True)

        ts = sufficient(ts, min_valid=15)
        if ts is None:
            continue

        if ts.shape[1] > 1:
            ts.columns = ["value"]
        else:
            ts = ts.copy()
            ts.columns = ["value"]

        items.append(
            {
                "path": fpath,
                "ts": ts,
                "freq_label": _series_freq_label(ts),
            }
        )

    if not items:
        return None

    resolver = reformat_freq_resolver(items)
    items, _ = _apply_freq_resolution(items, resolver)

    # later files win in overlaps
    merged = ts_merge(list(reversed([item["ts"] for item in items])))

    if merged.index.has_duplicates:
        raise ValueError("Merged DES series still has duplicate timestamps")

    return merged


def reformat_des_grouped(inpath, outpath, pattern):
    if isinstance(pattern, str):
        pattern = [pattern]

    if inpath not in (None, ""):
        pattern = [os.path.join(inpath, pat) for pat in pattern]

    allfiles = []
    for pat in pattern:
        allfiles.extend(glob.glob(pat))
    allfiles.sort()

    groups = defaultdict(list)
    for fpath in allfiles:
        raw_meta = interpret_fname(os.path.basename(fpath), repo="raw")
        key = raw_data_key_from_meta(raw_meta)
        groups[key].append(fpath)

    failures = []

    for gkey, raw_files in groups.items():
        try:
            merged = merge_grouped_raw_des(raw_files)
            if merged is None:
                continue

            year_meta = build_des_year_metadata(raw_files)

            # use one representative file to build formatted base name
            hdr_meta = infer_internal_meta_for_file(sorted(raw_files)[0])
            meta_for_name = dict(hdr_meta)

            FORMATTED_NAMING = naming_spec(repo="formatted")
            newfname = os.path.join(
                outpath,
                meta_to_filename(
                    meta_for_name,
                    naming=FORMATTED_NAMING,
                    include_shard=False,
                ),
            )
            
            write_ts_csv(
                merged,
                newfname,
                metadata=year_meta,
                chunk_years=True,
            )

        except Exception as exc:
            print(f"Failed on DES group {gkey}")
            print(f"Files: {raw_files}")
            print(f"Exception args:\n {exc.args}")
            failures.extend(raw_files)

    if failures:
        print("Reformatting failed on these files:")
        for srcfail in failures:
            print(srcfail)



def ncro_header(fname):
    header = []
    with open(fname, "r") as infile:
        for i, line in enumerate(infile):
            if i == 2:
                if len(line.split()) == 3:
                    return ""
                blanks_in_row = 0
            elif i > 2 and i < 100:
                item = line.split(",")[-1]
                blanks_in_row = blanks_in_row + 1 if len(item.strip()) == 0 else 0
                if blanks_in_row == 2:
                    return "\n".join(header)
                header.append(item.strip())


def cdec_unit(fname):
    unit_reformat = {
        "FEET": "feet",
        "MG/L": "mg/l",
        "CFS": "ft^3/s",
        "PH": "pH",
        "PSU": "psu",
        "DEG F": "deg_f",
        "DEG C": "deg_c",
        "FT/SEC": "ft/s",
        "uS/cm": "uS/cm",
        "NTU": "NTU",
        "FNU": "FNU",
    }
    ts = pd.read_csv(fname, header=0, nrows=1)
    agency_unit = ts.UNITS.iloc[0].strip()
    if agency_unit in unit_reformat:
        unit = unit_reformat[agency_unit]
    else:
        unit = "unmapped"
    return unit, agency_unit


def noaa_unit(fname):
    header = read_yaml_header(fname)
    return header["unit"]


def ncro_unit_json(header_text, param):
    """Use this if the file is translated from json and marked as format dwr-ncro-json"""
    unit_reformat = {
        "feet": "feet",
        "foot": "feet",
        "microsiemens/cm": "uS/cm",
        "mgl": "mg/l,",
        "ut": "ug/l",
        "mg/l": "mg/l",
        "milligrams/litre": "mg/l",
        "cfs": "ft^3/s",
        "cubic feet/second": "ft^3/s",
        "cfs": "ft^3/s",
        "fts": "ft/s",
        "ph": "pH",
        "PSU": "psu",
        "degf": "deg_f",
        "degrees farenheit": "deg_f",
        "degc": "deg_c",
        "degrees celsius": "deg_c",
        "feet/second": "ft/s",
        "us/cm": "uS/cm",
        "ntu": "NTU",
        "fnu": "FNU",
        "degrees c": "deg_c",
        "micrograms/litre": "ug/l",
        "pss-15": "psu",
        "quinine sulfate unit": "ug/l",  # for fdom
    }
    var_to_unit = {
        "pH": "pH",
        "Flow": "ft^3/s",
        "Conductivity": "uS/cm",
    }
    param_defaults = {
        "ec": "uS/cm",
        "turbidity": "NTU",
        "elev": "feet",
        "temp": "deg_c",
        "velocity": "ft/s",
        "flow": "ft^3/s",
        "fdom": "ug/l",
        "do": "mg/l",
    }

    yml = parse_yaml_header(header_text)
    unit = None
    if "agency_unit" in yml:
        agency_unit = yml["agency_unit"]
        if agency_unit.lower() == "misc":
            unit = param_defaults[param] if param in param_defaults else "unknown"
        else:
            unit = (
                unit_reformat[agency_unit.lower()]
                if agency_unit.lower() in unit_reformat
                else "unknown"
            )
    else:
        unit = param_defaults[param] if param in param_defaults else "unknown"
    if unit is not None and unit != "unknown": 
        return unit


    if agency_unit.lower() in unit_reformat:
        return unit_reformat[agency_unit.lower()]
    elif agency_variable in var_to_unit:
        return var_to_unit[agency_variable]
    else:
        print(f"Unrecognized variable/unit {agency_variable}, {agency_unit}")
        raise ValueError(f"unrecognized variable/unit {agency_variable}, {agency_unit}")
    return "unknown"


def ncro_unit(header_text, param):
    if len(header_text) > 15 and "format: dwr-ncro-json" in header_text:
        return ncro_unit_json(header_text, param)

    unit_reformat = {
        "feet": "feet",
        "foot": "feet",
        "microsiemens/cm": "uS/cm",
        "mgl": "mg/l,",
        "ut": "ug/l",
        "mg/l": "mg/l",
        "milligrams/litre": "mg/l",
        "cfs": "ft^3/s",
        "cfs": "ft^3/s",
        "cubic feet/second": "ft^3/s",
        "fts": "ft/s",
        "ph": "pH",
        "PSU": "psu",
        "degrees farenheit": "deg_f",
        "degrees celsius": "deg_c",
        "feet/second": "ft/s",
        "us/cm": "uS/cm",
        "ntu": "NTU",
        "fnu": "FNU",
        "degrees c": "deg_c",
        "micrograms/litre": "ug/l",
        "pss-15": "psu",
        "quinine sulfate unit": "ug/l",  # for fdom
    }
    var_to_unit = {
        "pH": "pH",
        "Flow": "ft^3/s",
        "Conductivity": "uS/cm",
    }
    param_defaults = {
        "ec": "uS/cm",
        "turbidity": "NTU",
        "elev": "feet",
        "temp": "deg_c",
        "velocity": "ft/s",
        "flow": "ft^3/s",
        "fdom": "ug/l",
        "do": "mg/l",
    }
    # 860.00 - pH () " header_text comes in without comments \s\((\.?)\)
    var = re.compile(r"[0-9\.]+\s-\s(.+)\((.*)\)")
    parsing = False
    if header_text is None:
        # No choice but to guess based on probable units for the parameter
        return param_defaults[param]  # No guarantee this will work
    for line in header_text.split("\n"):
        line = line.strip()
        if "Variables:" in line:
            parsing = True
        if "Qualities" in line:
            parsing = False
            raise ValueError("Unit line not found")
        elif parsing:
            varmatch = var.match(line.strip())
            if varmatch is None:
                continue
            agency_variable = varmatch.group(1).strip()
            agency_unit = varmatch.group(2).strip()
            parsing = False
            if agency_unit.lower() in unit_reformat:
                return unit_reformat[agency_unit.lower()]
            elif agency_variable in var_to_unit:
                return var_to_unit[agency_variable]
            else:
                print(f"Unrecognized variable/unit {agency_variable}, {agency_unit}")
                raise ValueError(
                    f"unrecognized variable/unit {agency_variable}, {agency_unit}"
                )


usgs_params = pd.read_csv(
    os.path.join(os.path.split(__file__)[0], "usgs_parameter_cd_query.txt"),
    sep="\t",
    dtype={"parm_cd": str},
    comment="#",
    index_col="parm_cd",
)


def usgs_unit(header_text):

    unit_remap = {
        "ft": "feet",
        "ft3/s": "ft^3/s",
        "uS/cm @25C": "uS/cm",
        "ft": "feet",
        "ft/sec": "ft/s",
        "m/sec": "m/s",
        "ng/m3": "ng/m^3",
        "deg C": "deg_c",
    }
    parsing = False
    is_json = False
    first_cut = None
    second_cut = None
    for line in header_text.split("\n"):
        line = line.strip()
        if "parse-usgs-json" in line:
            is_json = True
        if is_json and "variable_code" in line:
            paramcode = line.split(":")[1].strip().strip("'")
            first_cut = usgs_params.loc[paramcode, "parm_unit"]
            break
        if "Parameter" in line and "Description" in line:
            parsing = True
        elif parsing:
            parts = line.split()
            paramcode = parts[2]
            first_cut = usgs_params.loc[paramcode, "parm_unit"]
    if first_cut is None:
        out = second_cut if second_cut is not None else "unknown"
    out = unit_remap[first_cut] if first_cut in unit_remap else first_cut
    return out


def infer_internal_meta_for_file(fpath):
    slookup = station_dbase()
    fname = os.path.split(fpath)[1]
    meta = interpret_fname(fname, repo="raw")
    station_id = meta["station_id"]
    source = meta["source"]

    meta_out = {}
    meta_out["param"] = meta["param"]
    meta_out["agency"] = slookup.loc[station_id, "agency"]
    meta_out["source"] = source
    meta_out["station_id"] = station_id
    meta_out["subloc"] = meta.get("subloc")
    meta_out["agency_id"] = meta["agency_id"]
    meta_out["station_name"] = slookup.loc[station_id, "name"]
    meta_out["latitude"] = slookup.loc[station_id, "agency_lat"]
    meta_out["longitude"] = slookup.loc[station_id, "agency_lon"]
    meta_out["projection_x_coordinate"] = slookup.loc[station_id, "x"]
    meta_out["projection_y_coordinate"] = slookup.loc[station_id, "y"]
    meta_out["projection_authority_id"] = "epsg:26910"
    meta_out["crs_note"] = (
        "Reported lat-lon are agency provided. Projected coordinates may have been revised based on additional information."
    )

    original_hdr = extract_commented_header(fpath, "#")
    if meta_out["source"] == "ncro" and len(original_hdr) == 0:
        original_hdr = ncro_header(fpath)

    if source == "cdec":
        unit, agency_unit = cdec_unit(fpath)
        meta_out["unit"] = unit
        meta_out["agency_unit"] = agency_unit
    elif source == "ncro":
        try:
            unit = ncro_unit(original_hdr, meta["param"])
        except Exception:
            unit = "Unknown"
        meta_out["unit"] = unit
    elif source == "usgs":
        meta_out["unit"] = usgs_unit(original_hdr)
    elif source == "des":
        yml = read_yaml_header(fpath)
        try:
            meta_out["agency_unit"] = yml["agency_unit_name"]
            meta_out["unit"] = yml["unit"]
        except Exception:
            raise ValueError(
                f"yaml could not be read for agency_unit and unit:\n{yml}\nFile:{fpath}"
            )
        if "sampling_caveat" in yml:
            meta_out["sampling_caveat"] = yml["sampling_caveat"]
        if "agency_instrument_history" in yml:
            meta_out["agency_instrument_history"] = yml["agency_instrument_history"]
    elif source == "noaa":
        meta_out["unit"] = read_yaml_header(fpath)["unit"]

    meta_out["original_header"] = original_hdr
    return meta_out


def ensure_indent(txt):
    lines = txt.split("\n")
    if txt.startswith(" "):
        # assume we are good to go
        return txt
    else:
        indented = ["  " + line for line in lines]
        out = "\n".join(indented)
        return out


def test_ncro_header(fname):
    print(ncro_header(fname))
    print(infer_internal_meta_for_file(fname))
    print(cdec_unit(fname))


def test_cdec_units(fname):
    import cfunits

    fname = "raw/ncro_tpi_b9542100_temp_2014_2021.csv"
    fname = "raw/cdec_oad_b95366_ec_2021_9999.csv"
    # test_ncro_header(fname)
    all_files = glob.glob("raw/cdec*9999.csv")
    for fname in all_files:
        cdu = cdec_unit(fname)
        x = cfunits.Units(cdu)


def sufficient(ts, min_valid=8):
    """Decide if the unformatted file is too incomplete to format"""
    first = ts.first_valid_index()
    if first is None:
        return None
    ts2 = ts.loc[first : ts.last_valid_index()]
    try:
        ngood = ts2.notnull().sum(axis=0).sum(axis=1).values[0]
    except:
        ngood = ts2.notnull().sum(axis=0).values[0]  # todo: coordinate with write_ts
    return None if ngood < min_valid else ts


def reformat(inpath, outpath, pattern):
    """Reformat file to standard csv format

    Parameters
    ----------
    inpath : str
        Directory with source files.

    outpath : str
        Directory receiving output files

    pattern : str
        Pattern (filename with wildcards in accordance with globbing) to choose files

    """
    if isinstance(pattern, str):
        label = pattern
    else:
        label = pattern[0]

    if (inpath is not None) and (inpath != ""):
        pattern = [os.path.join(inpath, pat) for pat in pattern]

    allfiles = []
    for pat in pattern:
        allfiles = allfiles + glob.glob(pat)
    allfiles.sort()

    failures = []
    block_size = 1
    startupstr = None  # file name fragment for resuming or None if start from beginning
    # below doesn't have to be the case, but hard wire
    single_year_label = block_size == 1

    if startupstr is None:
        at_start = True
        startupstr = ""
    else:
        at_start = False

    nfile = len(allfiles)
    report_interval = 10 if nfile < 100 else 100
    for ifile, fpath in enumerate(allfiles):
        if (ifile % report_interval) == 0:
            print(f"{ifile}/{nfile} input files processed for {label}")

        if startupstr in fpath:
            at_start = True
        if not at_start:
            continue

        df = None
        try:
            hdr_meta = infer_internal_meta_for_file(fpath)
            try:
                df = read_ts(fpath, force_regular=True)
                logger.debug(
                  "single-file reformat freq=%s for %s",
                  _series_freq_label(df),
                  fpath,
                )  # Argument?
            except:
                print(f"Could not read file: {fpath}")
                raise

            df.index.name = "datetime"
            df.sort_index(inplace=True)  # possibly non-monotonic
            # test that there are enough good values and trim to good indices
            df = sufficient(df, min_valid=15)
            if df is None:
                print(f"Skipping {fpath} because insufficient valid data found")
                continue

            # This names things uniformally
            if not ("usgs_" in fpath and df.shape[1] > 1):
                df.columns = ["value"]

            meta_for_name = dict(hdr_meta)
            FORMATTED_NAMING = naming_spec(repo="formatted")
            newfname = os.path.join(
                outpath,
                meta_to_filename(
                    meta_for_name,
                    naming=FORMATTED_NAMING,
                    include_shard=False,
                ),
            )

            content = ""
            for item in hdr_meta:
                if item == "original_header":
                    if (hdr_meta[item] is None) or (len(hdr_meta[item]) <= 1):
                        content = content + "original_header: None"
                    else:
                        content = content + "original_header: |\n"
                        content = content + ensure_indent(hdr_meta[item])
                else:
                    content = content + f"{item}: {hdr_meta[item]}\n"
            write_ts_csv(df, newfname, content, chunk_years=True)
        except Exception as exc:
            print(f"Failed on file/pattern: {fpath}")
            print(f"Exception args: \n {exc.args}")
            failures.append(fpath)
            continue

    print(f"Reformatting complete for {label}. Reformatting failed on these files:")
    for srcfail in failures:
        print(srcfail)

def reformat_provider(inpath, outpath, agency, patterns):
    """
    Dispatch provider-specific reformat behavior.

    `patterns` may be either wildcard patterns or concrete file paths.
    """
    if agency == "des":
        logger.info("Using DES grouped reformat")
        return reformat_des_grouped(inpath, outpath, patterns)

    logger.info("Using standard per-file reformat path")
    return reformat(inpath, outpath, patterns)




# ... keep existing imports ...


def _group_patterns_by_provider(inpath, patterns):
    """
    Infer raw provider/source from matched filenames using the raw repo naming
    and return provider -> list of concrete file paths.

    This is the key bridge that makes pattern-mode behave the same way as
    agency-mode dispatch.
    """
    if patterns is None:
        raise ValueError("patterns may not be None")

    if isinstance(patterns, str):
        patterns = [patterns]

    expanded = []
    for pat in patterns:
        full_pat = os.path.join(inpath, pat) if inpath not in (None, "") else pat
        expanded.extend(glob.glob(full_pat))

    expanded = sorted(set(expanded))
    if not expanded:
        return {}

    grouped = defaultdict(list)
    failures = []

    for fpath in expanded:
        base = os.path.basename(fpath)
        try:
            meta = interpret_fname(base, repo="raw")
        except Exception as exc:
            failures.append((fpath, exc))
            continue

        provider = meta["source"]
        grouped[provider].append(fpath)

    if failures:
        msg = "\n".join(f"{f}: {e}" for f, e in failures[:10])
        more = "" if len(failures) <= 10 else f"\n... and {len(failures) - 10} more"
        raise ValueError(
            "Some input files could not be parsed with the raw repo naming:\n"
            f"{msg}{more}"
        )

    return {provider: sorted(files) for provider, files in grouped.items()}


def reformat_selected(inpath, outpath, patterns):
    """
    Reformat arbitrary matched files, but dispatch provider-specific behavior
    based on parsed raw filename metadata rather than CLI mode.
    """
    grouped = _group_patterns_by_provider(inpath, patterns)
    if not grouped:
        print("No input files matched the requested pattern(s)")
        return

    for provider, files in grouped.items():
        print(f"Dispatching {len(files)} file(s) for provider {provider}")
        reformat_provider(
            inpath=None,          # files are already concrete paths
            outpath=outpath,
            agency=provider,
            patterns=files,
        )


def reformat_main(
    inpath="raw", outpath="formatted", agencies=["usgs", "des", "cdec", "noaa", "ncro"]
):
    if not os.path.exists(outpath):
        raise ValueError(
            f"Destination directory {os.path.abspath(outpath)} does not exist. Please create it before running reformat."
        )

    if not isinstance(agencies, list):
        agencies = [agencies]

    all_agencies = agencies
    known_ext = {"usgs": [".csv", ".rdb"]}
    pattern = {}

    for agency in agencies:
        exts = known_ext[agency] if agency in known_ext else [".csv"]
        pattern[agency] = [f"{agency}*{ext}" for ext in exts]

    with concurrent.futures.ProcessPoolExecutor(max_workers=5) as executor:
        future_to_agency = {
            executor.submit(reformat_provider, inpath, outpath, agency, pattern[agency]): agency
            for agency in all_agencies
        }

        for future in concurrent.futures.as_completed(future_to_agency):
            agency = future_to_agency[future]
            try:
                future.result()
                print(f"Completed reformat for {agency}")
            except Exception as exc:
                trace = traceback.format_exc()
                print(
                    f"{agency} generated an exception: {exc} with traceback:\n{trace}"
                )
                sys.stdout.flush()

    print("Exiting reformat_main")



@click.command()
@click.option(
    "--inpath",
    required=True,
    help="Input directory where files are stored.",
)
@click.option(
    "--outpath",
    required=True,
    help="Output directory where files will be stored.",
)
@click.option(
    "--pattern",
    multiple=True,
    default=None,
    help="File name or pattern to reformat. If omitted, uses agencies to form patterns",
)
@click.option(
    "--agencies",
    multiple=True,
    default=None,
    help='Agencies to process, in which case pattern should be omitted. If not specified, does ["usgs","des","cdec","noaa","ncro"].',
)
@click.option("--logdir", type=click.Path(path_type=Path), default="logs")
@click.option("--debug", is_flag=True)
@click.option("--quiet", is_flag=True)
@click.help_option("-h", "--help")
def reformat_cli(inpath, outpath, pattern, agencies, logdir=None, debug=False, quiet=False):
    """Reformat files from raw to standard format and add metadata."""
    in_dir = inpath
    out_dir = outpath
    agencies_list = list(agencies) if agencies else []
    pattern_list = list(pattern) if pattern else None

    level, console = resolve_loglevel(
        debug=debug,
        quiet=quiet,
    )
    configure_logging(
          package_name="dms_datastore",
          level=level,
          console=console,
          logdir=logdir,
          logfile_prefix="reformat"
    ) 

    logger.info(
        f"in_dir={in_dir},out_dir={out_dir},agencies={agencies_list},pattern={pattern_list}"
    )

    if (pattern_list is not None) and (len(agencies_list) > 0):
        raise ValueError(f"File pattern and list of agencies cannot both be specified")

    if (pattern_list is None) and (len(agencies_list) == 0):
        agencies_list = ["usgs", "des", "cdec", "noaa", "ncro"]

    if pattern_list is None:
        reformat_main(inpath=in_dir, outpath=out_dir, agencies=agencies_list)
    else:
        # NEW: route through filename-based provider dispatch
        reformat_selected(inpath=in_dir, outpath=out_dir, patterns=pattern_list)


if __name__ == "__main__":
    reformat_cli()
