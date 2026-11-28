"""CLI.  python -m ingest run [--source NAME] [--until YYYY-MM-DD] [--live]
         python -m ingest demo      (scripted walkthrough of incremental loads, outages, drift)"""
import argparse
import datetime as dt
import sys
from pathlib import Path

import duckdb

from .config import load_sources
from .engine import init_db, run_source
from .fetching import requests_transport
from .mock_api import MockApi


def show_log(con, last=None):
    q = """select source, window_start, window_end, status, rows_fetched, rows_inserted, rows_changed,
                  coalesce(schema_drift, '') as drift, coalesce(error, '') as error
           from control.load_log order by started_at"""
    rows = con.execute(q).fetchall()[-last:] if last else con.execute(q).fetchall()
    print(f"{'source':<13} {'window':<23} {'status':<8} {'fetched':>7} {'new':>5} {'changed':>7}  drift / error")
    for s, a, b, st, f, i, u, drift, err in rows:
        print(f"{s:<13} {a} → {b} {st:<8} {f:>7} {i:>5} {u:>7}  {drift or err}")


def run(con, sources, transport, until, only=None):
    import time
    sleep = (lambda _: None) if isinstance(transport, MockApi) else time.sleep   # no real waiting against the mock
    results = [run_source(con, s, transport, until, sleep=sleep) for s in sources if only in (None, s.name)]
    return all(r["status"] == "success" for r in results)


def demo(con, sources):
    api = MockApi(today="2024-03-31")
    step = lambda title: print(f"\n=== {title} ===")
    step("1. Initial backfill up to 2024-03-31")
    run(con, sources, api, "2024-03-31"); show_log(con, 3)

    step("2. Re-run the same day: rows are re-read but nothing is new or changed (idempotent)")
    run(con, sources, api, "2024-03-31"); show_log(con, 3)

    step("3. Two weeks later: API returns 503 twice (retried), ECB has corrected the 03-28 USD rate")
    api.today, api.fail_next = dt.date(2024, 4, 14), 2
    api.revisions[("2024-03-28", "USD")] = (1.0999, dt.date(2024, 4, 2))
    run(con, sources, api, "2024-04-14"); show_log(con, 3)
    rate = con.execute("select rate from curated.fx_rates where rate_date = '2024-03-28' and currency = 'USD'").fetchone()[0]
    print(f"USD rate for 2024-03-28 is now {rate}: the correction was inside the 3-day lookback window")
    print("(1 changed ECB row). Corrections older than the lookback are not seen -> docs/design.md")

    step("4. Weather API adds a new field (kept in raw, reported as drift, load continues)")
    api.today, api.fail_next, api.add_column = dt.date(2024, 4, 20), 0, "wind_speed_10m_max"
    run(con, sources, api, "2024-04-20", only="weather_daily"); show_log(con, 1)

    step("5. Weather API drops a required field (batch rejected, table and watermark unchanged)")
    api.today, api.add_column, api.drop_column = dt.date(2024, 4, 25), None, "temperature_2m_min"
    run(con, sources, api, "2024-04-25", only="weather_daily"); show_log(con, 1)

    step("Watermarks")
    for name, value in con.execute("select source, value from control.watermarks order by 1").fetchall():
        print(f"{name:<13} {value}")
    print(f"\nmock API calls: {api.calls}")


def main():
    ap = argparse.ArgumentParser(prog="ingest")
    ap.add_argument("command", choices=["run", "demo"])
    ap.add_argument("--source")
    ap.add_argument("--until", default=dt.date.today().isoformat())
    ap.add_argument("--live", action="store_true", help="call the real APIs instead of the mock")
    ap.add_argument("--db", default="data/lake.duckdb")
    ap.add_argument("--config", default="sources.yml")
    a = ap.parse_args()

    if a.command == "demo":
        a.db = ":memory:"
    else:
        Path(a.db).parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(a.db)
    init_db(con)
    sources = load_sources(a.config)

    if a.command == "demo":
        demo(con, sources)
        return
    transport = requests_transport if a.live else MockApi(today=a.until)
    if a.live:
        sources = [s for s in sources if not s.url.startswith("mock://")]
    ok = run(con, sources, transport, a.until, a.source)
    show_log(con, len(sources))
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
