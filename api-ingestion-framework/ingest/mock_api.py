"""A local stand-in for the three APIs, so the demo and CI run without network access.

It returns the same formats as the real APIs and can simulate the things that go wrong
in production: outages, late corrections to old data, and schema changes.
"""
import datetime as dt
import json
import math

CURRENCIES = {"USD": 1.09, "GBP": 0.86, "CHF": 0.95, "PLN": 4.33}


class MockApi:
    def __init__(self, today="2024-03-31"):
        self.today = dt.date.fromisoformat(today)
        self.fail_next = 0            # number of upcoming calls that return 503
        self.add_column = None        # name of an unexpected extra field
        self.drop_column = None       # name of a required field to leave out
        self.revisions = {}           # (date, currency) -> corrected rate, visible from revision date
        self.calls = 0

    # --- transport interface used by ingest.fetching.fetch ---
    def __call__(self, url, params):
        self.calls += 1
        if self.fail_next:
            self.fail_next -= 1
            return 503, "Service Unavailable"
        if "ecb.europa.eu" in url:
            return 200, self._ecb(params)
        if "open-meteo.com" in url:
            return 200, self._weather(params)
        if url == "mock://crm/deals":
            return 200, self._deals(params)
        return 404, "not found"

    def _days(self, start, end):
        d, end = dt.date.fromisoformat(start), min(dt.date.fromisoformat(end), self.today)
        while d <= end:
            yield d
            d += dt.timedelta(days=1)

    def _ecb(self, p):
        lines = ["KEY,FREQ,CURRENCY,CURRENCY_DENOM,EXR_TYPE,EXR_SUFFIX,TIME_PERIOD,OBS_VALUE"]
        for d in self._days(p["startPeriod"], p["endPeriod"]):
            if d.weekday() >= 5:      # no reference rates at weekends
                continue
            for cur, base in CURRENCIES.items():
                rate = round(base * (1 + 0.01 * math.sin(d.toordinal() / 7 + len(cur))), 4)
                fix = self.revisions.get((d.isoformat(), cur))
                if fix and self.today >= fix[1]:
                    rate = fix[0]
                lines.append(f"EXR.D.{cur}.EUR.SP00.A,D,{cur},EUR,SP00,A,{d.isoformat()},{rate}")
        return "\n".join(lines)

    def _weather(self, p):
        days = list(self._days(p["start_date"], p["end_date"]))
        daily = {
            "time": [d.isoformat() for d in days],
            "temperature_2m_max": [round(8 + 10 * math.sin(d.toordinal() / 58), 1) for d in days],
            "temperature_2m_min": [round(1 + 8 * math.sin(d.toordinal() / 58), 1) for d in days],
            "precipitation_sum": [round(max(0.0, 6 * math.sin(d.toordinal() / 3)), 1) for d in days],
        }
        if self.add_column:
            daily[self.add_column] = [0.0 for _ in days]
        if self.drop_column:
            daily.pop(self.drop_column, None)
        return json.dumps({"latitude": float(p["latitude"]), "longitude": float(p["longitude"]),
                           "daily_units": {"temperature_2m_max": "°C", "precipitation_sum": "mm"},
                           "daily": daily})

    def _all_deals(self):
        stages = ["lead", "qualified", "proposal", "won", "lost"]
        deals = []
        for i in range(1, 121):
            created = dt.date(2024, 1, 1) + dt.timedelta(days=i)
            for step, stage in enumerate(stages[: 1 + i % 4]):     # each stage change = new version
                updated = created + dt.timedelta(days=9 * step)
                deals.append({"deal_id": i, "deal_name": f"Site project {i:03d}", "stage": stage,
                              "amount_eur": 5000 + 750 * (i % 17), "updated_at": updated.isoformat()})
        return deals

    def _deals(self, p):
        after_date = dt.date.fromisoformat(p["updated_after"])
        latest = {}
        for d in self._all_deals():                      # the API shows only each deal's current version
            if dt.date.fromisoformat(d["updated_at"]) <= self.today:
                latest[d["deal_id"]] = d
        rows = sorted((d for d in latest.values() if dt.date.fromisoformat(d["updated_at"]) >= after_date),
                      key=lambda d: d["deal_id"])
        start = int(p.get("after", 0))
        page = rows[start: start + int(p["limit"])]
        doc = {"results": page}
        if start + len(page) < len(rows):
            doc["paging"] = {"next": {"after": str(start + len(page))}}
        return json.dumps(doc)
