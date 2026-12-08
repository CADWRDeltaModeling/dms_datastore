import logging

import pandas as pd
import requests

from dms_datastore import download_nwis


def test_timed_out_request_is_reported_with_reason_in_failed_station_log(
    tmp_path, monkeypatch, caplog
):
    def fake_get(self, url, headers=None, timeout=None):
        raise requests.exceptions.ReadTimeout("read timed out")

    monkeypatch.setattr(requests.Session, "get", fake_get)
    stations = pd.DataFrame(
        [
            {
                "station_id": "fpt",
                "agency_id": "11447650",
                "src_var_id": "00010",
                "param": "temp",
            }
        ]
    )

    with caplog.at_level(logging.INFO, logger=download_nwis.logger.name):
        results = download_nwis.nwis_download(
            stations,
            str(tmp_path),
            pd.Timestamp("2020-01-01").to_pydatetime(),
            max_workers=1,
        )

    assert results[0]["reason"] == "request_failed"
    assert "ReadTimeout" in results[0]["error"]
    assert "('fpt', 'temp') 00010: request_failed (ReadTimeout: read timed out)" in caplog.text
