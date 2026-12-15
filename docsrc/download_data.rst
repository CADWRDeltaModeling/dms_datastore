
######################
Downloading Utilities
######################



CDEC
====
.. click:: dms_datastore.download_cdec:download_cdec_cli
    :prog: download_cdec



USGS (Water Data OGC API)
=========================

Continuous (15-minute) sensor data from the ``continuous`` collection of the
`USGS Water Data OGC APIs <https://api.waterdata.usgs.gov/docs/ogcapi/>`_.
This is the downloader used by ``populate_repo`` for USGS stations. Output file
names and layout match the legacy NWIS downloader.

.. click:: dms_datastore.download_usgs:download_usgs_cli
    :prog: download_usgs

USGS (NWIS, legacy)
===================

The NWIS instantaneous-values service is deprecated by USGS. Use ``download_usgs``.

.. click:: dms_datastore.download_nwis:download_nwis_cli
    :prog: download_nwis

NOAA
====

.. click:: dms_datastore.download_noaa:download_noaa_cli
    :prog: download_noaa

DWR-NCRO
========

This utility allows downloading data from the DWR-NCRO web services. They have expressed a concern about overuse during peak hours when the services are used by staff to work on data.

.. click:: dms_datastore.download_ncro:download_ncro_cli
    :prog: download_ncro

DWR-DES (DISE)
==============

These web services are internal to DWR and require Windows integrated
authentication via ``requests-negotiate-sspi``. External users can obtain
formatted or screened data from the repository maintainers or contact the DWR
liaison listed for the station in CDEC.

See :ref:`des-instrument-priority` for how the downloader selects instruments,
applies overrides, and handles sampling-rate changes.

.. click:: dms_datastore.download_des:download_des_cli
    :prog: download_des

Python API
----------

.. autofunction:: dms_datastore.download_des.des_download

.. autofunction:: dms_datastore.download_des.des_show_priorities

