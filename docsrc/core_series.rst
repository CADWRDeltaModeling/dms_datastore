.. _core_series:

###################################
Core series: frequent acquisition
###################################

Some series are needed several times a day: boundary conditions, nudging, and other
analyses. ``populate_core_series`` downloads a short, rolling window of those series
from a manifest, and two Jenkins jobs carry the files through reformatting, screening,
and into the repository. This path is separate from the bulk repository build
described in :doc:`automatic_ingestion`. Core data are staged in their own directory,
``repo_staging_auto/core``, and never in ``repo_staging_auto/continuous``, which the bulk
pipelines rebuild and promote.

Overview
========

.. code-block:: text

   core_data_manifest.csv
        |
        v
   populate_core_series  -> repo_staging_auto/core/raw
        |
        v   reformat, usgs_multi
   repo_staging_auto/core/formatted
        |
        v   update_repo           (practice repo, then repo)
   <target>/formatted
        |
        v   auto_screen           (staged window only)
   repo_staging_auto/core/screened
        |
        v   update_flagged_data   (practice repo, then repo)
   <target>/screened

``<target>`` is a practice repository under ``repo_staging_auto/core/practice`` until the
results have been checked, and the real repository afterwards.

The manifest
============

``core_data_manifest.csv`` is in the package ``config_data`` directory and is also
resolvable by the label ``core_data_manifest``. Lines starting with ``#`` are comments.

.. list-table::
   :header-rows: 1
   :widths: 15 85

   * - Column
     - Meaning
   * - ``station_id``
     - Station in the station registry.
   * - ``param``
     - Standard parameter name (``flow``, ``elev``, ``ec``, ``temp``).
   * - ``subloc``
     - Sublocation. Use ``default`` unless the series is distinguished, for example
       ``upper`` for a station with ``upper`` and ``lower`` sensors.
   * - ``priority``
     - ``critical`` (boundary conditions and other required series) or ``important``
       (nudging and other analyses).

The agency and the download sequence are **not** in the manifest; they come from the
station registry (see :doc:`station_info`). Rows must be unique, and every station
must be registered, otherwise the command raises ``ValueError``.

Download sequence
-----------------

========================  =========================================
Registry agency           Sources tried
========================  =========================================
``usgs``                  NWIS
``usbr``, ``dwr``,        CDEC
``dwr_om``, ``usace``
``dwr_des``               DES
``dwr_ncro``              NCRO, with CDEC as the backup
========================  =========================================

For NCRO stations the CDEC request keeps the NCRO ``agency_id`` in the file name so the
backup file names the same series. Stations without a ``cdec_id`` have no backup and are
skipped with a warning. Dates before a source becomes preferred follow
``source_availability.csv``.

NWIS requests run one at a time, critical series first, in batches of 8 series. The agent's
network resets connections when NWIS is queried in a burst, so a run stops asking NWIS after
two consecutive batches with no answer. Rows still missing are requested again
(``--retries``, default 2).

Priority and failure
--------------------

The downloaders log failures for individual stations rather than raising, so
``populate_core_series`` checks the files it actually wrote. A row has a usable file
when a file from any source in its sequence has at least 15 valid values on or after
the start time, the same threshold ``reformat`` applies before it drops a file. Each
row ends with one status:

* ``ok``: a usable file was written.
* ``failed``: no usable file, and a query for the row failed or was skipped because
  NWIS stopped answering.
* ``no_data``: no usable file, and no failure was reported. The station simply has no
  data in the window.

Only ``failed`` rows can fail the run:

* ``--fail-on critical`` (default): the command raises ``RuntimeError`` if a critical
  row's query failed. Failed ``important`` rows are logged as warnings and the run
  continues.
* ``--fail-on any``: any failed row fails the run.

A failure can only be detected where the downloader reports one: NWIS, NCRO (which
reports failures by station, so every row of that station is marked), and any source
that raises. CDEC and DES do not separate a failed query from an absence of data, so
their missing rows are reported as ``no_data``.

Missing data is a warning, not a failure, even for critical stations. A station that
was down from March to June still gives a good download in December. Two reports are
logged at the end of the run:

* Coverage: rows with fewer than ``--min-coverage`` (default 0.5) of the values expected
  from the start time to now, at the file's median spacing.
* Gap report: each stretch longer than a day without valid values, including any
  stretch between the start time and the first value and between the last value and now.

A source that raises is logged and the remaining sources still run. The Jenkins download
job marks the build failed on a critical failure and does not trigger ingestion.

Command
=======

.. click:: dms_datastore.populate_core_series:populate_core_series_cli
    :prog: populate_core_series

Programmatic use goes through ``dms_datastore.populate_core_series.populate_core_series``.
Its steps are: read and validate the manifest, group rows by source from the registry,
download from Jan 1 of the current year (the recommended default; ``start`` or
``lookback_days`` may be given instead, but not both, and a later start can leave a
gap at the beginning of the year that causes downstream steps to overwrite 
a repo with NaN, depending on settings) with
overwrite on,
retry NWIS rows, rationalize DES instrument files
with the generic rule (the explicit rules in ``des_rationalize_cfg.yaml`` name historical
files that a short window does not contain), clip file names to the data extent with
``revise_filename_syear_eyear``, and report each row's status, coverage and gaps. It
returns one row per manifest row with ``status``, ``n_valid``, ``coverage``,
``longest_gap`` and ``gaps``. The command writes any failure to its log file as well as the
console.

.. code-block:: bash

   mkdir raw
   populate_core_series core_data_manifest --dest raw

Updating the repository
=======================

After ``reformat`` and ``usgs_multi`` the formatted files are reconciled with
``update_repo`` using ``--freq-mismatch quarantine``. A window of a few days must never
replace a whole repository shard because its frequency differs. The staged formatted
files are then screened and promoted with ``update_flagged_data``. Only the downloaded
window is screened, and ``update_flagged_data`` keeps flags already in the repository
for earlier times.

The dropbox is not used for this path. A dropbox recipe states one ``unit`` per entry,
but formatted files carry their own unit: after ``reformat``, CDEC temperature is
``deg_f`` and USGS temperature is ``deg_c``. ``update_repo`` preserves each file header.

Practice repository
-------------------

``update_repo`` and ``update_flagged_data`` accept any directory as the repository, so a
practice repository is an ordinary directory tree
(``repo_staging_auto/core/practice/formatted`` and ``.../screened``). Before each practice run,
the Jenkins job copies the repository's current files for the staged series into it, so
the splice is exercised and not only the creation of new files. Compare the practice
result with the originals, then switch the ingest job to ``production``.

Jenkins
=======

Two pipelines in the ``dms_datastore_pipelines`` repository:

``dms_datastore.core_series_download.pipeline.groovy``
   Every six hours. Rebuilds ``repo_staging_auto/core/raw`` and ``formatted``, runs
   ``populate_core_series``, ``reformat`` and ``usgs_multi``. Parameters:
   ``LOOKBACK_DAYS`` and ``FAIL_ON``.

``dms_datastore.core_series_ingest.pipeline.groovy``
   Triggered by a successful download build. Plans and applies the formatted update,
   screens the staged window, and applies the screened update. Parameter ``TARGET`` is
   ``practice`` (default) or ``production``.

Both jobs use ``disableConcurrentBuilds`` because they share ``repo_staging_auto/core``.

Known limits
============

* Stations with sublocations in the registry that are not distinguished in the manifest
  (``benbr``, ``c24``, ``carqb``, ``sdi``, ``rri2``) are commented out until the intended
  sublocation is chosen.
* A manifest row whose series the provider never publishes (for example a station with
  no temperature sensor) logs a warning on every run if it is ``important``.
* ``von`` temperature has no data at USGS or CDEC and ``sjw`` flow has none at CDEC, so
  both are ``important`` until a source is confirmed.
* The completeness check uses the start time as the freshness threshold, so a series that
  is only stale by a few hours passes.
