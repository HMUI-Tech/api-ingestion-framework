import datetime as dt

import duckdb
import pytest

from ingest.config import load_sources
from ingest.engine import init_db, run_source
from ingest.fetching import FetchError, fetch
from ingest.mock_api import MockApi
from ingest.parsers import ecb_sdmx_csv, open_meteo_daily

NO_SLEEP = lambda _: None
SOURCES = {s.name: s for s in load_sources("sources.yml")}


@pytest.fixture
def con():
    c = duckdb.connect(":memory:")
    init_db(c)
    return c


def run(con, api, name, until):
    return run_source(con, SOURCES[name], api, until, sleep=NO_SLEEP)


def count(con, table):
    return con.execute(f"select count(*) from curated.{table}").fetchone()[0]


def watermark(con, name):
    row = con.execute("select value from control.watermarks where source = ?", [name]).fetchone()
    return row[0] if row else None


@pytest.mark.parametrize("name,table", [("ecb_fx_rates", "fx_rates"), ("weather_daily", "weather_daily"),
                                        ("crm_deals", "crm_deals")])
def test_rerun_is_idempotent(con, name, table):
    api = MockApi("2024-03-31")
    first = run(con, api, name, "2024-03-31")
    rows = count(con, table)
    second = run(con, api, name, "2024-03-31")
    assert first["status"] == second["status"] == "success"
    assert second["rows_inserted"] == second["rows_changed"] == 0
    assert count(con, table) == rows


def test_no_duplicate_keys_after_many_runs(con):
    api = MockApi("2024-02-01")
    for day in ["2024-02-01", "2024-02-15", "2024-02-15", "2024-03-01"]:
        api.today = dt.date.fromisoformat(day)
        run(con, api, "ecb_fx_rates", day)
    dupes = con.execute("""select count(*) from (select rate_date, currency from curated.fx_rates
                           group by all having count(*) > 1)""").fetchone()[0]
    assert dupes == 0


def test_transient_errors_are_retried(con):
    api = MockApi("2024-01-31")
    api.fail_next = 2
    assert run(con, api, "weather_daily", "2024-01-31")["status"] == "success"
    assert api.calls == 3


def test_outage_fails_cleanly_and_keeps_watermark(con):
    api = MockApi("2024-01-31")
    run(con, api, "weather_daily", "2024-01-31")
    before_rows, before_wm = count(con, "weather_daily"), watermark(con, "weather_daily")
    api.today, api.fail_next = dt.date(2024, 2, 29), 99
    log = run(con, api, "weather_daily", "2024-02-29")
    assert log["status"] == "failed" and "FetchError" in log["error"]
    assert count(con, "weather_daily") == before_rows
    assert watermark(con, "weather_daily") == before_wm


def test_client_errors_are_not_retried():
    calls = []
    def transport(url, params):
        calls.append(1)
        return 404, "not found"
    with pytest.raises(FetchError):
        fetch("https://x", {}, transport, max_retries=4, sleep=NO_SLEEP)
    assert len(calls) == 1


def test_missing_required_field_rejects_batch_but_lands_raw(con):
    api = MockApi("2024-01-31")
    run(con, api, "weather_daily", "2024-01-31")
    before = count(con, "weather_daily")
    api.today, api.drop_column = dt.date(2024, 2, 10), "temperature_2m_min"
    log = run(con, api, "weather_daily", "2024-02-10")
    assert log["status"] == "failed" and "SchemaError" in log["error"]
    assert count(con, "weather_daily") == before
    raw = con.execute("select count(*) from raw.weather_daily where run_id = ?", [log["run_id"]]).fetchone()[0]
    assert raw == log["rows_fetched"] > 0


def test_new_field_is_reported_as_drift_and_load_continues(con):
    api = MockApi("2024-01-31")
    api.add_column = "wind_speed_10m_max"
    log = run(con, api, "weather_daily", "2024-01-31")
    assert log["status"] == "success"
    assert log["schema_drift"] == "wind_speed_10m_max"


def test_cursor_pagination_reads_every_page(con):
    api = MockApi("2024-04-30")
    log = run(con, api, "crm_deals", "2024-04-30")
    assert log["rows_fetched"] > 50            # more than one page of 50
    assert api.calls == -(-log["rows_fetched"] // 50)
    assert count(con, "crm_deals") == log["rows_fetched"]


def test_lookback_picks_up_recent_correction_but_not_old_one(con):
    api = MockApi("2024-03-31")
    run(con, api, "ecb_fx_rates", "2024-03-31")          # watermark: Fri 2024-03-29
    api.revisions[("2024-03-28", "USD")] = (1.2345, dt.date(2024, 4, 2))   # inside lookback
    api.revisions[("2024-03-01", "USD")] = (1.2345, dt.date(2024, 4, 2))   # far outside
    api.today = dt.date(2024, 4, 5)
    run(con, api, "ecb_fx_rates", "2024-04-05")
    rate = lambda d: float(con.execute("select rate from curated.fx_rates where rate_date = ? and currency = 'USD'",
                                       [d]).fetchone()[0])
    assert rate("2024-03-28") == 1.2345
    assert rate("2024-03-01") != 1.2345          # known limitation, documented


def test_ecb_parser_reads_sdmx_csv():
    body = ("KEY,FREQ,CURRENCY,CURRENCY_DENOM,EXR_TYPE,EXR_SUFFIX,TIME_PERIOD,OBS_VALUE\n"
            "EXR.D.USD.EUR.SP00.A,D,USD,EUR,SP00,A,2024-01-02,1.0956\n")
    rows, cursor = ecb_sdmx_csv(body)
    assert rows == [{"rate_date": "2024-01-02", "currency": "USD", "rate": "1.0956"}] and cursor is None


def test_open_meteo_parser_zips_daily_arrays():
    body = '{"daily": {"time": ["2024-01-01"], "temperature_2m_max": [3.1], "precipitation_sum": [0.4]}}'
    rows, _ = open_meteo_daily(body)
    assert rows == [{"weather_date": "2024-01-01", "temperature_2m_max": 3.1, "precipitation_sum": 0.4}]


def test_every_primary_key_is_a_declared_required_column():
    for s in SOURCES.values():
        for k in s.primary_key:
            assert k in s.columns and s.columns[k].required, (s.name, k)
