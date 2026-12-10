import pandas as pd

from dms_datastore import download_cdec
from dms_datastore.download_cdec import filter_sublocation_sensor_codes
from dms_datastore.process_station_variable import attach_subloc


HEADER = "STATION_ID,DURATION,SENSOR_NUMBER,SENSOR_TYPE,DATE TIME,OBS DATE,VALUE,DATA_FLAG,UNITS\n"


def _response(sensor, value, unit, n=4):
    rows = "".join(
        f"GSS,E,{sensor},TEMP,20261203 {i:02d}00,20261203 {i:02d}00,{value}, ,{unit}\n"
        for i in range(n)
    )
    return HEADER + rows


class _Resp:
    def __init__(self, text):
        self.text = text


def _two_sensor_request():
    return pd.DataFrame(
        {
            "station_id": ["gss", "gss"],
            "param": ["temp", "temp"],
            "subloc": ["default", "default"],
            "agency_id": ["gss", "gss"],
            "src_site_id": ["GSS", "GSS"],
            "src_var_id": ["25", "146"],
        }
    )


def test_sensors_sharing_a_file_keep_the_one_with_data(tmp_path, monkeypatch):
    responses = {
        "SensorNums=25": _response(25, "---", "DEG F"),
        "SensorNums=146": _response(146, "11.4", "DEG C"),
    }

    def fake_get(url, *args, **kwargs):
        return _Resp(next(v for k, v in responses.items() if k in url))

    monkeypatch.setattr(download_cdec.requests, "get", fake_get)
    download_cdec.cdec_download(
        _two_sensor_request(), str(tmp_path), pd.Timestamp("2026-12-03"), overwrite=True
    )

    files = sorted(p.name for p in tmp_path.iterdir())
    assert files == ["cdec_gss_gss_temp_2026_9999.csv"]
    text = (tmp_path / files[0]).read_text()
    assert text == responses["SensorNums=146"]


def test_count_valid_values_ignores_missing_markers():
    text = _response(25, "---", "DEG F") + _response(146, "11.4", "DEG C", n=3).split("\n", 1)[1]
    assert download_cdec._count_valid_values(text) == 3


def test_filter_sublocation_sensor_codes_keeps_global_lower_sensor_codes():
    stations = pd.DataFrame(
        {
            "subloc": [
                "default",
                "default",
                "default",
                "lower",
                "lower",
                "lower",
                "lower",
            ],
            "src_var_id": ["100", "296", "25", "100", "295", "296", "297"],
        }
    )

    actual = filter_sublocation_sensor_codes(stations)

    assert actual[["subloc", "src_var_id"]].to_dict("records") == [
        {"subloc": "default", "src_var_id": "100"},
        {"subloc": "default", "src_var_id": "25"},
        {"subloc": "lower", "src_var_id": "295"},
        {"subloc": "lower", "src_var_id": "296"},
        {"subloc": "lower", "src_var_id": "297"},
    ]


def test_attach_subloc_expands_explicit_default_and_lower_entries():
    request = pd.DataFrame({"station_id": ["c31"], "param": ["ec"]})
    lookup = pd.DataFrame(
        {
            "station_id": ["c31", "c31"],
            "subloc": ["default", "lower"],
        }
    )

    actual = attach_subloc(request, subloc_lookup=lookup)

    assert actual.to_dict("records") == [
        {"station_id": "c31", "param": "ec", "subloc": "default"},
        {"station_id": "c31", "param": "ec", "subloc": "lower"},
    ]