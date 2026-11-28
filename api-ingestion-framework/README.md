# Metadata-driven API ingestion

![CI](https://github.com/HMUI-Tech/api-ingestion-framework/actions/workflows/ci.yml/badge.svg)

A small ingestion framework that loads REST APIs incrementally into a lakehouse layout (raw → curated) with **watermarks, lookback, retries, schema-drift checks, idempotent merges and a load log**. Adding a source means adding an entry to `sources.yml`, not writing new code.

It ships with three sources:

| Source | API | What it shows |
|---|---|---|
| `ecb_fx_rates` | European Central Bank SDMX (CSV) | Late corrections caught by the lookback window |
| `weather_daily` | Open-Meteo archive (JSON arrays) | Schema drift: new fields reported, missing fields rejected |
| `crm_deals` | Simulated HubSpot-style CRM | Cursor pagination, `updated_at` incremental loads, records that change over time |

Everything runs offline against a built-in mock that speaks the same formats and can simulate outages, corrections and schema changes. `--live` calls the real ECB and Open-Meteo APIs.

## The walkthrough

```
$ python -m ingest demo

=== 1. Initial backfill up to 2024-03-31 ===
source        window                  status   fetched   new changed  drift / error
ecb_fx_rates  2024-01-01 → 2024-03-31 success      260   260       0
weather_daily 2024-01-01 → 2024-03-31 success       91    91       0
crm_deals     2024-01-01 → 2024-03-31 success       90    90       0

=== 2. Re-run the same day: rows are re-read but nothing is new or changed (idempotent) ===
ecb_fx_rates  2024-03-26 → 2024-03-31 success       16     0       0
...
=== 3. Two weeks later: API returns 503 twice (retried), ECB has corrected the 03-28 USD rate ===
ecb_fx_rates  2024-03-26 → 2024-04-14 success       56    40       1
...
=== 5. Weather API drops a required field (batch rejected, table and watermark unchanged) ===
weather_daily 2024-04-17 → 2024-04-25 failed         9     0       0  SchemaError: required field 'temperature_2m_min' missing or null
```

## How a run works

```mermaid
flowchart LR
    C[sources.yml] --> W[window = watermark − lookback]
    W --> F[fetch all pages<br/>retry 429/5xx]
    F --> R[(raw: every record as JSON)]
    R --> S{schema check}
    S -- missing required --> X[fail: nothing merged,<br/>watermark unchanged]
    S -- ok / new fields reported --> M[typed, de-duplicated<br/>delete + insert in one transaction]
    M --> WM[advance watermark]
    X & WM --> L[(control.load_log)]
```

Each design decision and its trade-offs, including the one known limitation, are explained in **[docs/design.md](docs/design.md)**, which also maps every part onto **Microsoft Fabric** (Lookup → ForEach → Copy, control tables, Key Vault).

## Tests

14 tests (`pytest`) cover idempotent re-runs per source, no duplicate keys across many runs, retries vs. immediate failure on 4xx, an outage leaving data and watermark untouched, schema rejection with raw still landed, drift reporting, multi-page cursor pagination, lookback behaviour (including the limitation), and parsers for the real ECB and Open-Meteo formats.

## Run it

```bash
pip install -r requirements.txt
python -m pytest            # tests
python -m ingest demo       # scripted walkthrough (in memory)
python -m ingest run --until 2024-06-30          # all sources against the mock, into data/lake.duckdb
python -m ingest run --live --source ecb_fx_rates # real ECB API
```

CI runs only against the mock, so the result never depends on a third-party API being up. Live mode is for manual runs.

## Layout

```
sources.yml          source definitions (endpoint, params, format, keys, columns)
ingest/config.py     loads sources.yml
ingest/fetching.py   HTTP with retry/backoff; injectable transport
ingest/parsers.py    ECB CSV, Open-Meteo JSON, paginated JSON records
ingest/engine.py     window → fetch → raw → schema check → merge → watermark → log
ingest/mock_api.py   offline stand-in for all three APIs, with failure injection
tests/               pytest suite
docs/design.md       design decisions, limitations, Fabric mapping
```
