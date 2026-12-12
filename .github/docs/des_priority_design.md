# DES instrument priority in download_des

A DES series (station, subloc, param) is often recorded by several instruments
over its life, sometimes concurrently. `download_des` assigns each time to at
most one instrument. It derives both the assignment and the target frequency
from the full plan, before applying `--start` and `--end`. A hole in the
selected instrument's record is not filled from another instrument. Interpolated
values near a request boundary can still depend on whether both bracketing
readings were fetched.

`populate_repo` and `populate_core_series` delegate the selection to
`download_des`. `reformat` groups raw files by logical series, reconciles file
frequencies, and gives later files priority in overlaps; it does not select
instruments. Neither standard nor core DES ingestion runs
the [generic partition maintenance command](../../dms_datastore/rationalize_time_partitions.py).
See [Automatic Ingestion](../../docsrc/automatic_ingestion.rst) for the published
user guide.

## Code layout

- `dms_datastore/des_priority.py`: planning (no I/O except reading the override
  file) and the `--show-priorities` plot.
- `dms_datastore/download_des.py`: inventory, `ReadingDates`, data requests,
  writing, CLI.
- `dms_datastore/config_data/des_priority.yaml`: overrides, located through the
  `des_priority_spec` label in `dstore_config.yaml`.

## DES services used

- Inventory: `Results` for programs 100 (EMP) and 200 (Suisun Marsh). The
  combined inventory is refreshed and saved to `inventory_full.csv` on each
  run.
- `ReadingDates`: first and last reading and record count per result_id. A
  datastream with zero records returns blank dates.
- Result data: one request per instrument segment.

## Planning, per series

1. **Eligible inventory rows.** Analyte match for the station, with the
   CDEC code prefix used to disambiguate known station IDs shared across
   programs. Rows with non-continuous intervals (Visit, Post-deployment check,
   Pre-measurement calibration) and rows in % saturation or NFU units are
   excluded. An unknown interval on a retained instrument fails the series.
   Probe depth maps to `air` (< 0 m), `upper` (0–1 m), or `lower` (> 1 m).
   For an `all` or `default` request, candidates in a single depth category
   are labeled `default`; an explicit named sublocation filters by category.
2. **Instruments.** Each `result_id` identifies a datastream. Overrides use
   `(program_id, equipment)`, with `result_id` to distinguish identical names.
   Units belong to the datastream: a hand-over can change the unit, but does
   not convert the readings.
3. **Span of each instrument** = inventory `start_date..end_date` (missing
   `end_date` means active) intersected with `ReadingDates` first..last.
   - Disagreement of more than a year between the two is logged as a warning.
     DES has stray first readings (year 0018 for some active instruments) and
     inventory windows that do not match the data. The bounds are an intersection
     of reported ranges, not a check that a sample exists at either bound.
   - Skipped with a warning, any rank: zero records, or no readings inside the
     inventory window.
   - Missing or reversed dates, a span starting before 1960, or one ending more
     than 2 days in the future fail the series for a Main instrument; other
     ranks are skipped.
   - If no instrument remains, the series has no data. That is not a failure.
4. **Default plan.** Only instruments with rank `Main` are used; Evaluation,
   Replicate and similar ranks need an override. An instrument whose year span
   lies within another's is dropped (ties keep the later one). The remaining
   instruments hand over in order, each at the start of its validated span.
   If eligible instruments remain but none is `Main`, an override is required.
5. **Override plan.** An entry in `des_priority.yaml` replaces the default for
   one series. Entries are ordered `{program_id, equipment, result_id?, start}`.
   `"${START}"` is allowed only on the first entry and means no lower bound.
   Starts must increase. An instrument may appear more than once (hand-back),
   and any rank may be named. When `result_id` is given it must match the
   inventory; it also chooses between instruments sharing
   `(program_id, equipment)`. Naming an instrument that step 3 skipped fails
   with the skip reason.
6. **Common frequency.** `plan_frequency` passes the ordered interval sequence
   of the full plan to `reformat_freq_resolver_from_labels` and the transition
   resolver in `read_multi`. The resolver matches the distinct intervals in
   order of first appearance. For DES, hourly then 15-minute resolves to
   15-minute; 10-minute then 15-minute resolves to the last plan entry's
   interval. Other mixed sequences fail.
7. **Clipping.** `clip_plan` intersects each assignment with the instrument's
   span and the inclusive request window. The next assignment's start is an
   exclusive boundary for the previous instrument. The response is filtered
   against those bounds before validation and conversion.

## Fetching and writing

- Each series is all-or-nothing. Every segment is requested; a request failure
  or empty response fails the series and nothing is written for it.
- Per-series failures are logged as warnings and the run continues. At the end
  a warning summary lists failed series, and `des_download` returns their
  `(station, subloc, param, message)` tuples. Setup failures, such as invalid
  request bounds, override configuration, or inventory access, propagate.
- Interval check: `infer_freq_robust` is used with at least eight rows; the
  median step on the rounded grid is checked with at least three distinct
  grid times. Each applicable check must match the inventory interval.
  Clock-offset stretches (readings at :03/:18/:33/:48) can pass.
- Segments already at the target frequency are written unchanged. Others have
  rejected values masked (flags other than U, G, A), are interpolated only
  between consecutive valid readings, and are flagged A with description
  "Interpolated to common frequency".
- One file per series, named by the standard raw grammar with the years of the
  first and last requested segments' bounds. An existing file is skipped
  unless overwrite is enabled.
- Header:
  - instrument fields of the last instrument downloaded;
  - `priority_source`: `default` or `override`;
  - `agency_instrument_history`: the full plan as JSON (program_id, equipment,
    result_id, interval, agency_unit, unit, start, end; the final period has a
    null `end` if its inventory deployment has no end date);
  - `sampling_caveat` when the plan mixes sampling rates.
- `reformat` carries `sampling_caveat` and `agency_instrument_history` into the
  formatted headers and sets each year's `unit`/`agency_unit` from the
  last instrument period that began by the end of that year. This labels the
  shard; it does not make units uniform within a transition year.

## CLI

- `download_des --stations <id> --param <param> --show-priorities
  [--start ... --end ...]` fetches every eligible instrument's readings in the
  window (default: full record) and writes no files. It draws one panel per
  subloc:
  - readings on each instrument's own grid, so gaps break the lines;
  - solid where the instrument is selected, faint elsewhere;
  - rejected readings as grey points; y range scaled to accepted readings;
  - dashed lines at hand-overs;
  - legend `program / equipment / result_id`, with non-Main rank and, where
    applicable, `(unused)` or
    `(no data in window)`, giving the ids used in overrides.
- INFO messages distinguish "No data in inventory ..." (no eligible inventory
  rows; no request made) from "No readings in window per inventory ..." (the
  plan has nothing inside the window).

## Dependencies

Access to the DES services from DWR machines requires
`requests-negotiate-sspi`, which is not in `environment.yml` (a comment there
notes it).

## Review findings

| Severity | Risk | Recommended action |
| --- | --- | --- |
| High | [DES transport](../../dms_datastore/download_des.py) disables TLS certificate verification while using Windows integrated authentication. An intercepted or redirected request could return forged readings or reading dates, changing the instrument plan. | Require certificate and hostname validation, and configure the runner to trust the DWR certificate authority. |
| High | [Core-series dispatch](../../dms_datastore/populate_core_series.py) discards DES's per-series failures. If no usable file is present, a failed critical query can be reported as `no_data` and bypass `--fail-on critical`. | Carry DES failure keys into the status report and distinguish failed queries from genuine absence of data. |
| High | [Yearly formatting](../../dms_datastore/reformat.py) can label a shard with one unit even when a midyear hand-over leaves readings in two units, such as NTU and FNU. The instrument history does not protect readers that use only the shard's `unit`. | Keep incompatible units in separate series unless a scientifically justified conversion is available. |
| Medium | [Grouped formatting](../../dms_datastore/reformat.py) can fill gaps in a newer raw file from older overlapping files. If the files were produced under different plans, this can reintroduce observations from an instrument the newer plan did not select. | Define which file owns each overlap and test that an intentional gap is not filled from a superseded plan. |
| Medium | [Raw file writing](../../dms_datastore/download_des.py) opens the destination directly. An interrupted write can truncate an existing file or leave a partial file that a later run skips. | Write to a temporary sibling and replace the destination only after the write succeeds. |

## Known limitations

- The Main-only default drops instruments ranked Evaluation that continue after
  the last Main instrument. In the current inventory this affects pH at MRZ
  upper (YSI Sonde 1326, Main ends 2007-10-30) and RVB (YSI Sonde 1303, Main
  ends 2009-01-01); these need overrides.
- MRZ upper turbidity has a gap 2007-09 to 2009-01 between SCUFA 936 and YSI
  1325. In Situ 1579 (not Main) could fill it by override, as 1577 does for EC.
- Different probe depths mapped to one subloc (e.g. 3 m and 6 m as `lower`) are
  planned as rivals rather than as separate series.
- The NFU unit filter currently matches no inventory rows.

## Tests

- `tests/test_des_priority.py`: planner.
- `tests/test_download_des.py`: downloader against fake DES services, plus one
  live MRZ test (marked `integration`) checking known points.
