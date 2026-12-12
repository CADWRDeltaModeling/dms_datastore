"""Instrument priority planning for DES (DWR Environmental Services) downloads.

DES publishes a station's record as several datastreams (``result_id``), one per
instrument deployment, and these can overlap in time. ``download_des`` emits one
file per (station, subloc, param) that uses one instrument at a time. The choice
of instrument at any time is a *plan* worked out here from the full DES inventory
and reading dates, independent of ``--start`` and ``--end``.

Default rules
-------------
Only eligible instruments of DES rank ``Main`` are considered by default.
Other ranks, such as ``Evaluation`` and ``Replicate``, require an override.

1. An instrument whose reading span, in years, lies within another instrument's
   span is engulfed and dropped (a trial or side deployment, not the record).
   Identical year spans keep the later instrument.
2. The survivors hand over monotonically: each takes over at the start of its
   validated span.
   After rule 1 no hand-back is ever needed.

An instrument's span is the intersection of its inventory and ``ReadingDates``
bounds (see :func:`reading_span`).

Overrides
---------
An override in ``des_priority.yaml`` (config label ``des_priority_spec``) replaces
the default plan for one series. Instruments are named durably by
``(program_id, equipment)``; ``result_id`` is optional, is checked against the
inventory when given, and disambiguates when two instruments share a name. An
instrument may appear more than once (hand-back).

This module does no I/O except reading the override file; the plot is drawn
only on request.
"""

from dataclasses import dataclass
import logging
import os

import pandas as pd
import yaml

from dms_datastore import dstore_config

logger = logging.getLogger(__name__)

__all__ = [
    "Instrument",
    "Segment",
    "interval_freq",
    "reading_span",
    "build_instruments",
    "default_plan",
    "override_plan",
    "load_overrides",
    "plan_frequency",
    "clip_plan",
    "plot_priorities",
]

# DES interval names that denote a sampling time step.
INTERVAL_FREQ = {"1 hour": "h", "15 min": "15min", "10 min": "10min"}
# DES interval names that are not continuous series.
NON_CONTINUOUS_INTERVALS = {"Visit", "Post-deployment check", "Pre-measurement calibration"}

READING_DATE_FLOOR = pd.Timestamp("1960-01-01")
FUTURE_TOLERANCE = pd.Timedelta(days=2)
INVENTORY_TOLERANCE = pd.Timedelta(days=365)

START_TOKEN = "${START}"

# DES flags accepted by read_des_std; other readings are treated as rejected.
ACCEPTED_FLAGS = ("U", "G", "A")

SAMPLING_CAVEAT = (
    "Mixed sampling rates may have been interpolated to a common frequency ({freq}). "
    "Values already at that frequency are unchanged; converted values are interpolated "
    "only between consecutive valid readings."
)


@dataclass(frozen=True)
class Instrument:
    """One DES datastream (result_id) eligible for a series.

    Attributes
    ----------
    program_id : int
        DES program (100 = EMP, 200 = Suisun Marsh).
    equipment : str
        DES ``equipment_name``.
    result_id : int
        DES datastream id.
    freq : str
        Sampling interval as a pandas frequency label (e.g. ``"15min"``).
    first, last : pandas.Timestamp
        Bounds of the intersection of the reported reading and inventory
        windows (see :func:`reading_span`).
    rank : str
        DES ``rank_name``. Only ``"Main"`` instruments enter the default plan;
        others (e.g. ``"Evaluation"``) are used only when an override names them.
    """

    program_id: int
    equipment: str
    result_id: int
    freq: str
    first: pd.Timestamp
    last: pd.Timestamp
    rank: str = "Main"

    @property
    def label(self):
        """Identification usable in an override: ``program / equipment / result_id``."""
        return f"{self.program_id} / {self.equipment} / {self.result_id}"


@dataclass(frozen=True)
class Segment:
    """The part of a plan to fetch from one instrument for a requested window.

    Attributes
    ----------
    instrument : Instrument
        Instrument supplying the segment.
    start : pandas.Timestamp
        First time included.
    end : pandas.Timestamp
        Last time included (bounded by the instrument's last reading and the
        requested end).
    stop : pandas.Timestamp or None
        Exclusive hand-over time to the next instrument, or ``None``.
    """

    instrument: Instrument
    start: pd.Timestamp
    end: pd.Timestamp
    stop: object = None

    def contains(self, index):
        """Test which timestamps belong to this segment.

        Parameters
        ----------
        index : pandas.DatetimeIndex
            Timestamps to test.

        Returns
        -------
        numpy.ndarray
            Boolean mask including both segment bounds but excluding the
            next instrument's hand-over time.
        """
        mask = (index >= self.start) & (index <= self.end)
        if self.stop is not None:
            mask &= index < self.stop
        return mask


def interval_freq(interval_name):
    """Map a DES ``interval_name`` to a pandas frequency label.

    Parameters
    ----------
    interval_name : str
        DES inventory sampling interval name.

    Returns
    -------
    str
        Pandas frequency label.

    Raises
    ------
    ValueError
        If the interval name is not a known sampling interval.
    """
    try:
        return INTERVAL_FREQ[interval_name]
    except KeyError:
        raise ValueError(
            f"Unrecognized DES interval_name {interval_name!r}. Known sampling intervals: "
            f"{sorted(INTERVAL_FREQ)}; non-continuous: {sorted(NON_CONTINUOUS_INTERVALS)}"
        ) from None


def reading_span(label, first, last, inv_start=None, inv_end=None, now=None):
    """Span of one instrument: its inventory window trimmed to its readings.

    DES ``ReadingDates`` can include stray records far outside an instrument's
    deployment (e.g. a first reading in year 18), while the inventory
    ``start_date``/``end_date`` is the declared deployment but need not match
    the data. The span is their intersection. Disagreement of more than a year
    between the two is logged as a warning.

    Parameters
    ----------
    label : str
        Instrument identification used in messages.
    first, last : pandas.Timestamp
        First and last reading reported by ``ReadingDates``.
    inv_start, inv_end : pandas.Timestamp, optional
        Inventory ``start_date``/``end_date``; missing ``inv_end`` means active.
    now : pandas.Timestamp, optional
        Reference time for the future check; defaults to the current time.

    Returns
    -------
    tuple of pandas.Timestamp or None
        ``(first, last)`` of the span, or ``None`` if no readings fall inside
        the inventory window (an inconsistency in DES metadata; the instrument
        has nothing to contribute and is skipped by :func:`build_instruments`).

    Raises
    ------
    ValueError
        If reading dates are missing or reversed, or the span starts before
        1960 or ends more than two days after ``now``.
    """
    now = pd.Timestamp.now() if now is None else pd.Timestamp(now)
    if pd.isnull(first) or pd.isnull(last):
        raise ValueError(f"DES reading dates for {label} are missing: first={first}, last={last}")
    if first > last:
        raise ValueError(f"DES reading dates for {label} are reversed: first={first}, last={last}")
    for name, rd, inv in (("first", first, inv_start), ("last", last, inv_end)):
        if not pd.isnull(inv) and abs(rd - inv) > INVENTORY_TOLERANCE:
            logger.warning(
                f"{label}: {name} reading {rd} differs from inventory {inv.date()} by more than a year"
            )
    lo = first if pd.isnull(inv_start) else max(first, pd.Timestamp(inv_start))
    hi = last if pd.isnull(inv_end) else min(last, pd.Timestamp(inv_end))
    if lo > hi:
        return None
    if lo < READING_DATE_FLOOR:
        raise ValueError(f"{label} starts at {lo}, before {READING_DATE_FLOOR.date()}")
    if hi > now + FUTURE_TOLERANCE:
        raise ValueError(f"{label} has readings in the future ({hi})")
    return lo, hi


def build_instruments(rows, reading_dates, now=None):
    """Build instruments for one series.

    Parameters
    ----------
    rows : pandas.DataFrame
        Inventory rows for the series with columns ``program_id``,
        ``equipment_name``, ``result_id``, ``interval_name``, ``rank_name``,
        ``start_date`` and ``end_date``.
    reading_dates : dict
        ``result_id -> (first, last, records)`` from the DES ``ReadingDates``
        service.
    now : pandas.Timestamp, optional
        Reference time for the future check.

    Returns
    -------
    instruments : list of Instrument
        Sorted by span start, then span end and result ID.
    skipped : dict
        ``(program_id, equipment) -> reason`` for instruments skipped with a
        warning: instruments of any rank with no readings or a reading span
        outside their inventory window, and non-``Main`` instruments with
        implausible reading dates.

    Raises
    ------
    ValueError
        If reading dates were not supplied for a result ID, a ``Main``
        instrument has implausible reading dates, or an instrument retained
        in the series has an unrecognized sampling interval.
    """
    out = []
    skipped = {}

    def skip(row, reason):
        logger.warning(f"Skipping {reason}")
        skipped[(int(row.program_id), str(row.equipment_name).strip())] = reason
    for _, row in rows.iterrows():
        rid = int(row.result_id)
        label = f"{int(row.program_id)} / {row.equipment_name} / {rid}"
        if rid not in reading_dates:
            raise ValueError(f"No reading dates supplied for {label}")
        first, last, records = reading_dates[rid]
        if records == 0:
            skip(row, f"{label}: DES reports no readings")
            continue
        try:
            span = reading_span(label, first, last, row.start_date, row.end_date, now=now)
        except ValueError as exc:
            if row.rank_name == "Main":
                raise
            skip(row, f"{row.rank_name} instrument {exc}")
            continue
        if span is None:
            skip(
                row,
                f"{label}: no readings inside its inventory window (readings {first} to {last}, "
                f"inventory {row.start_date} to {row.end_date})",
            )
            continue
        first, last = span
        out.append(
            Instrument(
                program_id=int(row.program_id),
                equipment=str(row.equipment_name).strip(),
                result_id=rid,
                freq=interval_freq(row.interval_name),
                first=first,
                last=last,
                rank=str(row.rank_name),
            )
        )
    return sorted(out, key=lambda i: (i.first, i.last, i.result_id)), skipped


def _engulfed(instruments):
    """Find instruments whose calendar-year span lies within another's.

    Parameters
    ----------
    instruments : list of Instrument
        Candidates in plan order. For identical year spans, keep the later
        instrument in this order.

    Returns
    -------
    set of Instrument
        Instruments to drop.
    """
    order = {inst: k for k, inst in enumerate(instruments)}
    out = set()
    for a in instruments:
        for b in instruments:
            if a is b:
                continue
            within = b.first.year <= a.first.year and b.last.year >= a.last.year
            same = b.first.year == a.first.year and b.last.year == a.last.year
            if within and (not same or order[b] > order[a]):
                out.add(a)
                break
    return out


def default_plan(instruments):
    """Default priority plan.

    Parameters
    ----------
    instruments : list of Instrument
        Sorted by first reading, as returned by :func:`build_instruments`.
        Instruments not of rank ``Main`` are ignored.

    Returns
    -------
    list of tuple
        ``(instrument, start)`` in time order; ``start`` is ``None`` for the
        first entry (unbounded below) and the start of the instrument's span
        otherwise.

    Raises
    ------
    ValueError
        If there are no ``Main`` instruments.
    """
    main = [i for i in instruments if i.rank == "Main"]
    if not main:
        ranks = sorted({i.rank for i in instruments})
        raise ValueError(f"No Main-rank instruments to plan (ranks present: {ranks}); add an override")
    dropped = _engulfed(main)
    survivors = [i for i in main if i not in dropped]
    return [(inst, None if k == 0 else inst.first) for k, inst in enumerate(survivors)]


def _match_entry(entry, instruments, series, skipped):
    """Resolve an override entry to one eligible datastream.

    Parameters
    ----------
    entry : dict
        Override entry with program and equipment, and optionally a result ID.
    instruments : list of Instrument
        Eligible datastreams for the series.
    series : str
        Series identification for error messages.
    skipped : dict
        Skip reasons keyed by ``(program_id, equipment)``.

    Returns
    -------
    Instrument
        The unique matching instrument.

    Raises
    ------
    ValueError
        If the entry names no eligible instrument or is ambiguous.
    """
    matches = [
        i
        for i in instruments
        if i.program_id == entry["program_id"] and i.equipment == entry["equipment"]
    ]
    name = f"{entry['program_id']} / {entry['equipment']}"
    if not matches:
        reason = skipped.get((entry["program_id"], entry["equipment"]))
        if reason is not None:
            raise ValueError(f"Override for {series}: {name} was skipped: {reason}")
        known = "; ".join(i.label for i in instruments)
        raise ValueError(f"Override for {series}: no instrument {name}. Inventory has: {known}")
    rid = entry.get("result_id")
    if rid is None:
        if len(matches) > 1:
            ids = [i.result_id for i in matches]
            raise ValueError(
                f"Override for {series}: {name} matches result_ids {ids}; add result_id"
            )
        return matches[0]
    for i in matches:
        if i.result_id == rid:
            return i
    ids = [i.result_id for i in matches]
    raise ValueError(
        f"Override for {series}: {name} has result_id {ids} in the inventory, "
        f"override says {rid}"
    )


def override_plan(instruments, entries, series, skipped=None):
    """Priority plan from explicit override entries.

    Parameters
    ----------
    instruments : list of Instrument
        Eligible instruments for the series.
    entries : list of dict
        Ordered entries with ``program_id``, ``equipment``, ``start`` and
        optional ``result_id``. ``start`` is an ISO date, or ``${START}`` on the
        first entry for no lower bound. An instrument may appear more than once.
    series : str
        Series identification for error messages.
    skipped : dict, optional
        Skip reasons from :func:`build_instruments`, reported if an entry
        names a skipped instrument.

    Returns
    -------
    list of tuple
        ``(instrument, start)`` as for :func:`default_plan`.

    Raises
    ------
    ValueError
        If an entry does not resolve to one eligible instrument or the starts
        are invalid or not strictly increasing.
    """
    skipped = skipped or {}
    plan = []
    previous = None
    for k, entry in enumerate(entries):
        inst = _match_entry(entry, instruments, series, skipped)
        raw = entry["start"]
        if raw == START_TOKEN:
            if k != 0:
                raise ValueError(f"Override for {series}: {START_TOKEN} is only allowed first")
            start = None
        else:
            start = pd.Timestamp(raw)
            if previous is not None and start <= previous:
                raise ValueError(
                    f"Override for {series}: start {raw} does not follow {previous.date()}"
                )
            previous = start
        plan.append((inst, start))
    return plan


_ENTRY_KEYS = {"program_id", "equipment", "result_id", "start"}
_OVERRIDE_KEYS = {"station", "subloc", "param", "plan"}


def load_overrides(spec="des_priority_spec"):
    """Read override plans.

    Parameters
    ----------
    spec : str, optional
        Path to a YAML file, or a config label resolved by
        :func:`dms_datastore.dstore_config.config_file`.

    Returns
    -------
    dict
        ``(station, subloc, param) -> list of entry dicts``. ``subloc`` is
        ``"default"`` when omitted.

    Raises
    ------
    ValueError
        If override keys, plan entries, or IDs are invalid, or the same series
        has more than one override.
    """
    path = spec if os.path.exists(spec) else dstore_config.config_file(spec)
    with open(path, "r") as f:
        cfg = yaml.safe_load(f) or {}
    items = cfg.get("overrides") or []
    if not isinstance(items, list):
        raise ValueError(f"{path}: 'overrides' must be a list")
    out = {}
    for item in items:
        if not isinstance(item, dict) or set(item) - _OVERRIDE_KEYS:
            raise ValueError(f"{path}: override keys must be among {sorted(_OVERRIDE_KEYS)}: {item}")
        try:
            key = (str(item["station"]).lower(), str(item.get("subloc", "default")).lower(),
                   str(item["param"]))
            plan = item["plan"]
        except KeyError as e:
            raise ValueError(f"{path}: override missing {e}: {item}") from None
        if key in out:
            raise ValueError(f"{path}: duplicate override for {key}")
        if not isinstance(plan, list) or not plan:
            raise ValueError(f"{path}: override {key} needs a non-empty plan list")
        entries = []
        for e in plan:
            if not isinstance(e, dict) or set(e) - _ENTRY_KEYS or not {"program_id", "equipment", "start"} <= set(e):
                raise ValueError(
                    f"{path}: plan entry for {key} needs program_id, equipment, start "
                    f"(and optional result_id): {e}"
                )
            entry = {
                "program_id": int(e["program_id"]),
                "equipment": str(e["equipment"]).strip(),
                "start": str(e["start"]),
            }
            if e.get("result_id") is not None:
                entry["result_id"] = int(e["result_id"])
            entries.append(entry)
        out[key] = entries
    return out


def plan_frequency(plan):
    """Common frequency for a series, fixed by the full plan.

    The ordered instrument frequencies of the plan are reconciled with the
    reformat policy (:func:`dms_datastore.reformat.reformat_freq_resolver_from_labels`).

    Parameters
    ----------
    plan : list of tuple
        Non-empty full plan of ``(instrument, start)`` entries in time order.

    Returns
    -------
    target : str
        Target frequency label.
    transform : callable or None
        ``f(DataFrame, offset) -> DataFrame`` for segments not at the target, or
        ``None`` if all instruments share one frequency.
    mixed : bool
        Whether the plan has more than one sampling rate.

    Raises
    ------
    ValueError
        If the sequence of frequencies has no configured reconciliation rule.
    """
    from dms_datastore.reformat import reformat_freq_resolver_from_labels
    from dms_datastore.read_multi import _freq_to_label, _resolve_frequency_transition

    labels = [inst.freq for inst, _ in plan]
    resolver = reformat_freq_resolver_from_labels(labels)
    target, transform = _resolve_frequency_transition(
        [{"freq_label": f} for f in labels], resolver
    )
    return _freq_to_label(target), transform, len(set(labels)) > 1


def clip_plan(plan, start, end):
    """Restrict a plan to a requested window.

    Parameters
    ----------
    plan : list of tuple
        ``(instrument, start)`` from :func:`default_plan` or :func:`override_plan`.
    start, end : pandas.Timestamp
        Requested window, both inclusive.

    Returns
    -------
    list of Segment
        Segments whose instrument spans intersect the window, in time order.
        At each hand-over the outgoing instrument excludes the next start.
    """
    start, end = pd.Timestamp(start), pd.Timestamp(end)
    segments = []
    for k, (inst, plan_start) in enumerate(plan):
        stop = plan[k + 1][1] if k + 1 < len(plan) else None
        lo = max(t for t in (start, plan_start, inst.first) if t is not None)
        hi = min(end, inst.last)
        if lo > hi or (stop is not None and lo >= stop):
            continue
        segments.append(Segment(inst, lo, hi, stop if stop is not None and stop <= hi else None))
    return segments


def _on_grid(series, freq):
    """Place readings on a regular grid so gaps break plotted lines.

    Parameters
    ----------
    series : pandas.Series
        Readings indexed by time.
    freq : str
        Instrument frequency label.

    Returns
    -------
    pandas.Series
        Gridded readings, using the first non-null value at each rounded time.
    """
    if series.empty:
        return series
    snapped = series.groupby(series.index.round(freq)).first()
    return snapped.asfreq(freq)


def plot_priorities(title, panels, window=None):
    """Plot each instrument's readings and the planned selection, one panel per sublocation.

    Every instrument is drawn in its own color: solid where the plan selects it,
    faint elsewhere. Readings the provider rejected (flags other than
    :data:`ACCEPTED_FLAGS`) are drawn as grey points. Dashed lines mark
    hand-overs.

    Parameters
    ----------
    title : str
        Figure title.
    panels : list of tuple
        ``(subloc, instruments, plan, data)`` per panel; ``data`` maps
        ``result_id`` to a frame with ``value`` and ``qaqc_flag_id`` columns.
    window : tuple of pandas.Timestamp, optional
        Time limits of the plot.

    Returns
    -------
    matplotlib.figure.Figure
    """
    import matplotlib.pyplot as plt

    fig, axes = plt.subplots(len(panels), 1, sharex=True, squeeze=False, figsize=(12, 1.5 + 3.2 * len(panels)))
    for ax, (subloc, instruments, plan, data) in zip(axes[:, 0], panels):
        full = clip_plan(plan, READING_DATE_FLOOR, pd.Timestamp.max)
        rejected_labelled = False
        accepted_values = []
        for k, inst in enumerate(instruments):
            color = f"C{k % 10}"
            label = inst.label if inst.rank == "Main" else f"{inst.label} [{inst.rank}]"
            df = data.get(inst.result_id)
            used = any(seg.instrument == inst for seg in full)
            if not used:
                label = f"{label} (unused)"
            if df is None or df.empty:
                ax.plot([], [], color=color, label=f"{label} (no data in window)")
                continue
            accepted = df["qaqc_flag_id"].isin(ACCEPTED_FLAGS)
            selected = pd.Series(False, index=df.index)
            for seg in full:
                if seg.instrument == inst:
                    selected |= seg.contains(df.index)
            value = df["value"]
            accepted_values.append(value[accepted])
            ax.plot(_on_grid(value.where(accepted & ~selected), inst.freq), color=color, lw=0.6,
                    alpha=0.3, zorder=1, label=label if not used else None)
            if used:
                ax.plot(_on_grid(value.where(accepted & selected), inst.freq), color=color, lw=0.9,
                        zorder=2, label=label)
            bad = value[~accepted]
            if not bad.empty:
                ax.plot(bad.index, bad, ".", color="grey", ms=2, zorder=3,
                        label=None if rejected_labelled else "rejected by provider")
                rejected_labelled = True
        good = pd.concat(accepted_values) if accepted_values else pd.Series(dtype=float)
        if good.notna().any():
            # scale to accepted readings; wild rejected values fall off the axis
            lo, hi = good.min(), good.max()
            pad = 0.05 * (hi - lo) if hi > lo else 1.0
            ax.set_ylim(lo - pad, hi + pad)
        for inst, start in plan:
            if start is None or (window is not None and not window[0] <= start <= window[1]):
                continue
            ax.axvline(start, color="k", ls="--", lw=0.8)
            ax.annotate(str(inst.result_id), (start, 1.0), xycoords=("data", "axes fraction"),
                        xytext=(2, -10), textcoords="offset points", fontsize=8)
        if window is not None:
            ax.set_xlim(*window)
        ax.set_title(f"subloc: {subloc}", loc="left", fontsize=10)
        ax.legend(loc="upper left", bbox_to_anchor=(1.01, 1.0), fontsize=8,
                  title="program / equipment / result_id", title_fontsize=8)
    fig.suptitle(title)
    fig.tight_layout()
    return fig
