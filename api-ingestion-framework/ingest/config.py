from dataclasses import dataclass, field
from pathlib import Path

import yaml


@dataclass
class Column:
    type: str
    required: bool = True


@dataclass
class Source:
    name: str
    url: str
    params: dict
    format: str
    pagination: str
    incremental_key: str
    initial_start: str
    target: str
    primary_key: list
    columns: dict
    description: str = ""
    max_retries: int = 4
    backoff_seconds: float = 1.0
    lookback_days: int = 3


def load_sources(path="sources.yml") -> list[Source]:
    cfg = yaml.safe_load(Path(path).read_text())
    defaults = cfg.get("defaults", {})
    sources = []
    for raw in cfg["sources"]:
        merged = {**defaults, **raw}
        merged["columns"] = {k: Column(**v) for k, v in merged["columns"].items()}
        sources.append(Source(**merged))
    return sources
