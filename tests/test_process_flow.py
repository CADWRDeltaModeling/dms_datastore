import numpy as np
import pandas as pd

from dms_datastore.processed import process_flow as pf


def test_process_cvp_flow_preserves_constant_daily_flow(tmp_path, monkeypatch):
    """A constant daily export must come out at the same constant at 15 minutes.

    Guards against a mismatched shift around rhistinterp biasing the result.
    """
    index = pd.date_range("2024-01-01", "2024-01-31", freq="D")
    daily = pd.DataFrame({"value": 1500.0}, index=index)
    monkeypatch.setattr(pf, "read_ts_repo", lambda **kwargs: daily.copy())

    pf.process_cvp_flow(
        pd.Timestamp("2024-01-05"), pd.Timestamp("2024-01-25"), str(tmp_path)
    )

    out = pd.read_csv(tmp_path / "cvp_flow.csv", index_col=0)
    assert np.allclose(out.to_numpy(), 1500.0, atol=0.5)
