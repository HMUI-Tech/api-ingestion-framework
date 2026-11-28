"""Turn each API's response format into a list of flat records plus an optional next-page cursor."""
import csv
import io
import json


def ecb_sdmx_csv(body):
    rows = csv.DictReader(io.StringIO(body))
    return [{"rate_date": r["TIME_PERIOD"], "currency": r["CURRENCY"], "rate": r["OBS_VALUE"]}
            for r in rows if r.get("OBS_VALUE")], None


def open_meteo_daily(body):
    daily = json.loads(body)["daily"]
    keys = [k for k in daily if k != "time"]
    return [{"weather_date": day, **{k: daily[k][i] for k in keys}}
            for i, day in enumerate(daily["time"])], None


def json_records(body):
    doc = json.loads(body)
    nxt = doc.get("paging", {}).get("next", {}).get("after")
    return doc["results"], nxt


PARSERS = {"ecb_sdmx_csv": ecb_sdmx_csv, "open_meteo_daily": open_meteo_daily, "json_records": json_records}
