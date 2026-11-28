# Design notes

## Load contract per run

1. **Window.** `start = watermark − lookback_days` (or `initial_start` on the first run), `end = --until`.
2. **Fetch.** Fetch every page. Retry 429/5xx and connection errors with exponential backoff. Fail immediately on other 4xx, because retrying a bad request never helps.
3. **Land raw.** Store every record as JSON in `raw.<target>` with the `run_id`, *before* any checks. A rejected batch can then be inspected and replayed.
4. **Schema check.** A missing or null required field rejects the batch. An unexpected new field is reported in `load_log.schema_drift` and kept in raw, and the load continues. New fields should not stop production, but someone needs to know about them.
5. **Merge (one transaction).** Cast to the declared types (a bad cast fails the batch), de-duplicate the batch by primary key (the last record wins), delete matching keys from the target, then insert. Re-running the same window changes nothing.
6. **Watermark.** It only ever moves forward (`greatest(old, new)`) and only moves when the merge commits.
7. **Log.** Write one `control.load_log` row per source and run, whether it succeeded or failed.

## Why a lookback window

Sources correct recent data (exchange-rate revisions, CRM records edited after the fact). Re-reading the last *n* days on every run catches these corrections at a small cost. Because the merge is idempotent, re-reading is safe.

**Known limitation:** a correction older than the lookback is not seen. `tests/test_engine.py::test_lookback_picks_up_recent_correction_but_not_old_one` documents this on purpose. In production, fix it with a periodic full reload of a longer window (for example weekly, 90 days) or by using the source's change feed when it has one.

## Why delete + insert instead of MERGE

The same pattern works unchanged on DuckDB, Fabric Warehouse and most other engines, and it stays correct when the batch contains a key more than once (after de-duplication). The cost is rewriting matched rows, which is fine at these volumes.

## Mapping to Microsoft Fabric

| Here | Fabric |
|---|---|
| `sources.yml` | Control table in the Warehouse (one row per source) |
| `for s in sources` | Pipeline **Lookup** on the control table → **ForEach** |
| `fetch_all` | **Copy activity** (REST source, pagination rules) or a notebook for complex APIs |
| `raw.<target>` | Lakehouse `Files/raw/<source>/<run_id>.json` |
| `merge` | Stored procedure or notebook writing to the Warehouse / Delta table |
| `control.watermarks`, `control.load_log` | Warehouse tables, updated by **Script** activities on success and failure paths |
| Secrets | Azure Key Vault reference in the connection; never in config |
