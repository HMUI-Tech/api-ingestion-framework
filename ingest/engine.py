"""Run one source: work out the window, fetch all pages, check the schema, land raw, merge, log."""
import datetime as dt
import json
import time
import uuid

from .fetching import fetch
from .parsers import PARSERS


class SchemaError(Exception):
    pass


CONTROL_DDL = """
create schema if not exists raw;
create schema if not exists curated;
create schema if not exists control;
create table if not exists control.watermarks (source varchar primary key, value date, updated_at timestamp);
create table if not exists control.load_log (
    run_id varchar, source varchar, window_start date, window_end date, status varchar,
    rows_fetched integer, rows_inserted integer, rows_changed integer,
    schema_drift varchar, error varchar, started_at timestamp, finished_at timestamp);
"""


def init_db(con):
    con.execute(CONTROL_DDL)


def get_window(con, src, until):
    row = con.execute("select value from control.watermarks where source = ?", [src.name]).fetchone()
    if row is None:
        start = dt.date.fromisoformat(src.initial_start)
    else:
        start = row[0] - dt.timedelta(days=src.lookback_days)
    return start, dt.date.fromisoformat(until)


def check_schema(src, records):
    """Fail on missing required fields; report (but keep in raw) unexpected new fields."""
    expected = set(src.columns)
    seen = set().union(*(r.keys() for r in records)) if records else set()
    extra = sorted(seen - expected)
    for name, col in src.columns.items():
        if col.required and any(r.get(name) is None for r in records):
            raise SchemaError(f"required field '{name}' missing or null")
    return extra


def fetch_all(src, start, end, transport, sleep):
    params = {k: (v.format(start=start, end=end) if isinstance(v, str) else v) for k, v in src.params.items()}
    records, cursor = [], None
    while True:
        page_params = {**params, **({"after": cursor} if cursor else {})}
        body = fetch(src.url, page_params, transport, src.max_retries, src.backoff_seconds, sleep)
        rows, cursor = PARSERS[src.format](body)
        records.extend(rows)
        if src.pagination != "cursor" or not cursor:
            return records


def land_raw(con, src, records, run_id):
    """Keep every fetched record as JSON, even if the batch later fails, for debugging and replay."""
    con.execute(f"create table if not exists raw.{src.target} (run_id varchar, loaded_at timestamp, payload json)")
    con.executemany(f"insert into raw.{src.target} values (?, now(), ?)", [[run_id, json.dumps(r)] for r in records])


def merge(con, src, records):
    """Idempotent upsert: re-running the same window gives the same table."""
    cols = list(src.columns)
    typed = ", ".join(f"cast(j->>'{c}' as {src.columns[c].type}) as {c}" for c in cols)
    key = src.primary_key
    target = f"curated.{src.target}"
    con.execute(f"create table if not exists {target} as select {typed} from (select null::json as j) where false")
    con.execute("create or replace temp table _incoming (payload json)")
    con.executemany("insert into _incoming values (?)", [[json.dumps(r)] for r in records])

    # Typed, de-duplicated batch (last record per key wins). A failed cast raises here.
    con.execute(f"""
        create or replace temp table _batch as
        select * exclude (rn) from (
            select {typed}, row_number() over (partition by {', '.join(f"j->>'{k}'" for k in key)}
                                               order by rowid desc) as rn
            from (select payload as j, rowid from _incoming)
        ) where rn = 1""")
    join = " and ".join(f"t.{k} = b.{k}" for k in key)
    existing = con.execute(f"select count(*) from _batch b join {target} t on {join}").fetchone()[0]
    same = " and ".join(f"b.{c} is not distinct from t.{c}" for c in cols)
    changed = con.execute(f"select count(*) from _batch b join {target} t on {join} where not ({same})").fetchone()[0]
    total = con.execute("select count(*) from _batch").fetchone()[0]
    con.execute(f"delete from {target} t using _batch b where {join}")
    con.execute(f"insert into {target} select {', '.join(cols)} from _batch")
    return total - existing, changed


def run_source(con, src, transport, until, sleep=time.sleep):
    run_id, started = uuid.uuid4().hex[:12], dt.datetime.now()
    start, end = get_window(con, src, until)
    log = dict(run_id=run_id, source=src.name, window_start=start, window_end=end, status="failed",
               rows_fetched=0, rows_inserted=0, rows_changed=0, schema_drift=None, error=None)
    try:
        records = fetch_all(src, start, end, transport, sleep)
        log["rows_fetched"] = len(records)
        land_raw(con, src, records, run_id)
        extra = check_schema(src, records)
        log["schema_drift"] = ", ".join(extra) or None
        con.execute("begin transaction")
        try:
            ins, chg = merge(con, src, records)
            if records:
                new_wm = max(dt.date.fromisoformat(str(r[src.incremental_key])[:10]) for r in records)
                con.execute("""insert into control.watermarks values (?, ?, now())
                               on conflict (source) do update set
                               value = greatest(control.watermarks.value, excluded.value),
                               updated_at = excluded.updated_at""", [src.name, new_wm])
            con.execute("commit")
        except Exception:
            con.execute("rollback")
            raise
        log.update(status="success", rows_inserted=ins, rows_changed=chg)
    except Exception as exc:          # every failure is logged, nothing half-written is kept
        log["error"] = f"{type(exc).__name__}: {exc}"[:500]
    finally:
        con.execute("insert into control.load_log values (?,?,?,?,?,?,?,?,?,?,?,now())",
                    [*log.values(), started])
    return log
