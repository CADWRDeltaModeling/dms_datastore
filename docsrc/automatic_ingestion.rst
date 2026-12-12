
#######################
Automatic Ingestion
#######################

The automatic route refreshes the continuous family from providers with web services
(USGS, NOAA, CDEC, DWR, USBR, and others) for the stations in the registry.
``populate_repo`` drives the source downloaders. Tiers are built in a staging tree
(``repo_staging_auto``) that alternates with the shared repository: each tier is
validated in staging and promoted before the next tier is built from it. Sources that
are not covered by web services enter through the :doc:`dropbox` instead.


Pipeline
========

.. mermaid::

   sequenceDiagram
       participant AWS as Agency Web Services
       participant SR as Staging Raw
       participant SF as Staging Formatted
       participant RF as Repo Formatted
       participant SS as Staging Screened
       participant RS as Repo Screened

       AWS->>SR: populate_repo / download_*
       SR->>SF: reformat
       SF->>SF: usgs_multi
       Note over SF,RF: spot_check --group continuous_formatted
       SF->>RF: update_repo
       RF->>SS: auto_screen
       Note over SS,RS: spot_check --group continuous_screened
       SS->>RS: update_flagged_data

1. **Download.** ``populate_repo`` or an individual downloader writes provider files to
   staging ``raw``. DES files arrive with one instrument at a time already chosen by
   ``download_des`` (see :ref:`des-instrument-priority`).
2. **Format.** ``reformat`` converts staging ``raw`` into staging ``formatted``;
   ``usgs_multi`` then splits or consolidates USGS multi-sensor files in place.
3. **Gate and promote formatted.** ``spot_check`` compares the staged formatted set
   against the repository baseline (expected streams, file counts, and filename/registry
   integrity) and fails if the build collapsed or regressed. ``update_repo`` then
   reconciles the accepted staged files into repository ``formatted``.
4. **Screen from the repository.** ``auto_screen`` reads repository ``formatted`` (its
   default ``--repo``), not staging, so screening sees the full promoted history rather
   than only the recent download. Output goes to staging ``screened`` with screened
   naming (``--output-naming screened``) and results recorded in ``user_flag``.
5. **Gate and promote screened.** ``spot_check`` checks staging ``screened``, and
   ``update_flagged_data`` merges it into repository ``screened``. Because the repository
   copy carries user flag edits, explicit flag conflicts default to the repository side
   (``--flag-conflict prefer_repo``), so a rebuild does not erase manual QA/QC.

Both promotion commands support ``--plan`` (with ``--out-actions``) for a dry run before
``--apply``. ``compare_directories`` and ``inventory`` can be used to review remaining
differences between staging and repository. When a gate fails, the staged data or its
upstream cause is corrected and the step rerun; drift is not accepted into the
repository silently. Gate definitions live in ``spot_check_spec.yaml``. Command
examples are in :doc:`commands`.


.. _des-instrument-priority:

DES instrument priority
=======================

DES publishes a station's record as several datastreams (``result_id``), one per
instrument or deployment, and these can overlap in time. The formatted series must use
one instrument at any given time: values from different instruments are never mixed,
and one instrument's gaps (including values the provider flagged as bad) are never
filled from another.

Planning from the inventory
---------------------------

For each (station, sublocation, parameter), ``download_des`` builds a plan from
the full inventory and reading dates before looking at ``--start`` or ``--end``.
The same instrument is selected at a given time regardless of the request window.

1. **Eligibility.** Match the station and analyte; exclude non-continuous
   intervals (visits, post-deployment checks, and pre-measurement calibration)
   and saturation or NFU units. Probe depths map to sublocations; an
   ``all`` or ``default`` request with one depth category is labeled
   ``default``.
2. **Spans.** Intersect the inventory deployment dates with the first and last
   reading from the DES ``ReadingDates`` service. A difference of more than a
   year between corresponding bounds is logged. An instrument with zero
   readings or no overlap with its deployment is skipped. Missing or reversed
   reading dates, or a resulting span starting before 1960 or ending more
   than two days in the future, fail the series for a ``Main`` instrument;
   other ranks are skipped.
3. **Default selection.** Consider only ``Main`` instruments. Drop an
   instrument if another covers its entire range of calendar years; for
   identical year ranges, keep the later instrument in plan order. Each
   remaining instrument takes over at the start of its validated span.
   If usable instruments exist but none is ``Main``, an override is required.

Overriding and inspecting a plan
--------------------------------

An entry in ``des_priority.yaml`` replaces the default plan for one series.
The ``des_priority_spec`` config label locates the file. The following
example switches MRZ upper electrical conductivity to an alternate instrument
and then back during the record:

.. code-block:: yaml

   overrides:
     - station: mrz
       subloc: upper
       param: ec
       plan:
         - {program_id: 100, equipment: "Schneider", result_id: 912, start: "${START}"}
         - {program_id: 100, equipment: "YSI Sonde", result_id: 1323, start: "2004-09-21"}
         - {program_id: 100, equipment: "YSI Sonde (In Situ)", result_id: 1577, start: "2007-10-01"}
         - {program_id: 100, equipment: "YSI Sonde", result_id: 1323, start: "2008-08-20"}

The ``start`` entries must increase; ``${START}``, allowed only on the first
entry, leaves that entry unbounded below. The optional ``result_id`` must
match the inventory and is required when the program and equipment name match
more than one eligible datastream. An override may name non-``Main``
instruments and may name the same instrument more than once.

``download_des --stations <id> --param <param> --show-priorities`` fetches the readings
of every eligible instrument within ``--start``/``--end`` (by default each instrument's
full record) and plots them, writing no files. There is one panel per sublocation. Each
instrument is drawn solid where the plan selects it and faint elsewhere, readings the
provider rejected appear as grey points, dashed lines mark hand-overs, and the legend
gives the ``program / equipment / result_id`` labels used in overrides. A full record
can be large; narrow the window to look closely at a hand-over.

Fetching and metadata
----------------------

Each assignment is clipped to the instrument's span and to the requested
window. The new instrument owns the hand-over timestamp. A gap in the new
instrument's readings does not extend the preceding assignment. The downloader
checks the timestamps against the declared sampling interval before conversion.
A clock offset that preserves the spacing is allowed.

One raw file is written per series, with the years of the requested segments
in its name. If a segment request fails or returns no readings within its
bounds, the series is not written. The downloader logs the failure, continues
with the other series, and returns a list of failures. No eligible data or no
segments in the window is a no-data outcome, not a failed request. Setup
failures, such as inventory access, stop the download.

The raw header's instrument fields describe the last instrument downloaded.
``priority_source`` records ``default`` or ``override``;
``agency_instrument_history`` records the full plan's instrument periods
independently of the request window. Each period includes its program,
equipment, result ID, interval, units, and time bounds. The final period has a
null end if its inventory deployment has no end date. ``reformat`` preserves
the history and sets each shard's ``unit`` and ``agency_unit`` from the last
period that began by the end of that year. A hand-over can change units
(for example, turbidity from NTU to FNU); the shard label does not convert
earlier readings in that year.

Frequency resolution
====================

A DES series is written at a **single frequency** fixed by its whole plan, not by the
window downloaded. When the plan's instruments differ (for example an hourly early
record and a 15-minute later one), ``reformat_freq_resolver_from_labels`` selects
the policy from the distinct intervals in order of first appearance. For DES,
hourly then 15-minute resolves to 15-minute, while 10-minute then 15-minute
resolves to the last entry's interval. Other mixed sequences fail the series.
``download_des`` applies the selected policy separately to each segment:

- Segments already at the target frequency are written unchanged; native values are
  never interpolated.
- A converted segment is interpolated only between **consecutive valid readings**. A
  target slot next to a missing or provider-rejected reading stays empty, so
  interpolation never bridges a gap or replaces a flagged value. For example, 10-minute
  readings at 00:10 and 00:20 fill the 15-minute slot at 00:15; if 00:20 is missing,
  00:15 stays empty. The same applies at a hand-over or download boundary if
  one bracketing reading is outside the segment. Converted values carry the
  DES flag ``A`` and the description ``Interpolated to common frequency``.
- Converted values are rounded to the source's typical precision.

Even a window containing only the earlier instrument uses the plan's target
frequency. Files from a mixed-rate plan carry a
``sampling_caveat`` header that ``reformat`` passes on to the formatted series.
``reformat`` applies the same rules when it combines several raw files of one DES
series. Readers that span repository files of differing frequency (``read_ts_repo``)
raise an error unless a ``freq_resolver`` is supplied; the same interpolation rules
apply there.


How promotion reconciles staged and repository files
====================================================

``update_repo`` compares staged files with repository files **year shard by year
shard**. It is designed for nightly use: it rewrites only what changed and samples older
history rather than re-reading all of it.

**Which shards are compared.** Shards from the last ``--recent-years`` (default 3) are
always compared. Older shards are sampled: ``--p3`` (default 0.15) of shards 3 to 10
years old and ``--p10`` (default 0.05) of older ones. The sample is deterministic, so
the same old shards are chosen on every run with the same settings. A shard whose data
section is byte-identical to the repository's is skipped.

**What happens to a compared shard.**

========================================  =========================================
Comparison                                Action
========================================  =========================================
Missing in repository                     write the staged shard
Same frequency, data differ               splice: staged values win where present
Different frequency                       replace (default) or quarantine
Repository shard irregular                replace
Staged shard irregular                    quarantine the staged file, skip
========================================  =========================================

- *Splice* merges with staged priority. Where the staged shard has values, they win;
  where it has interior gaps, the gaps are kept. Repository values **before the first
  or after the last** staged value in the shard are kept.
- *Replace* writes the staged shard over the repository shard as a whole, keeping the
  repository file's header. ``--freq-mismatch replace`` is the default because a series
  has a single resolved frequency, so a staged shard at a new frequency supersedes the
  old one. ``--freq-mismatch quarantine`` leaves the repository shard unchanged instead.
- *Quarantine* copies the staged file to a ``quarantine`` directory under the current
  working directory and logs it.

**Escalation.** Two findings mean the sample is not enough and the whole series is
reconciled: a data change in a shard older than the recent window (the provider revised
history), or a frequency mismatch in any compared shard (the series' frequency
changed). Every other shard of the series is then processed, each with the same
frequency check and rules as above. A frequency change normally appears in the recent
years first, so it propagates through the whole series in one run.

**Screened tier.** ``update_flagged_data`` follows the same shard logic but merges
``user_flag`` values so that manual QA/QC decisions survive. Its ``--freq-mismatch``
default remains ``quarantine``, because replacing a screened shard discards the
repository's flags for that shard.

When to rebuild instead
-----------------------

Nightly reconciliation converges slowly for changes that affect old history broadly,
such as a change in instrument selection or formatting rules. Most old shards are not
sampled, and a splice keeps repository values at the edges of a shard. After such a
change, rebuild the affected provider instead:

1. Rebuild staging (download and reformat) with the new code.
2. Check that staging covers every series and year the repository holds for that
   provider, so nothing the provider no longer serves is lost.
3. Remove that provider's files from repository ``formatted`` (and ``screened``, if it
   carries no manual flags you need), then promote and screen again. Every shard is
   then written fresh.

Alternatively, ``update_repo --p3 1 --p10 1`` compares every shard once, but edge values
kept by splicing may remain.


Data Screening Methods
======================

The :mod:`~dms_datastore.auto_screen` module performs YAML-specified screening
protocols on time series data.

Built-in screening functions
----------------------------

``dip_test(ts, low, dip)``
   Checks for anomalies based on dips below a threshold.

``repeat_test(ts, max_repeat, lower_limit=None, upper_limit=None)``
   Identifies anomalies due to values repeating more than a specified number of times.

``short_run_test(ts, small_gap_len, min_run_len)``
   Flags small clusters of valid data points surrounded by larger gaps.

Additional methods from ``vtools3``
-----------------------------------

``nrepeat(ts)``
   Returns the length of consecutive runs of repeated values.

``threshold(ts, bounds, copy=True)``
   Masks values outside specified bounds.

``bounds_test(ts, bounds)``
   Detects anomalies based on specified bounds.

``median_test(ts, ...) / med_outliers(ts, ...)``
   Detects outliers using a median filter.

``median_test_oneside(ts, ...)``
   Uses a one-sided median filter for outlier detection.

``median_test_twoside(ts, ...)``
   Similar to ``med_outliers`` but uses a two-sided median filter.

``gapdist_test_series(ts, smallgaplen=0)``
   Fills small gaps to facilitate gap analysis.

``steep_then_nan(ts, ...)``
   Identifies outliers near large data gaps.

``despike(arr, n1=2, n2=20, block=10)``
   Implements an algorithm to remove spikes from data.
