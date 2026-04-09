"""
Config loader — reads pipeline_config.yaml and resolves env vars.
"""

import os
import re
import yaml
from pathlib import Path
from dataclasses import dataclass
from typing import Any


CONFIG_PATH = Path(__file__).parent / "pipeline_config.yaml"


def _resolve_env_vars(value: Any) -> Any:
    """Substitute ${VAR:-default} patterns with environment values."""
    if isinstance(value, str):
        pattern = re.compile(r'\$\{(\w+)(?::-([^}]*))?\}')
        def replacer(m):
            var, default = m.group(1), m.group(2) or ""
            return os.environ.get(var, default)
        return pattern.sub(replacer, value)
    if isinstance(value, dict):
        return {k: _resolve_env_vars(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_resolve_env_vars(i) for i in value]
    return value


def load_config(path: Path = CONFIG_PATH) -> dict:
    with open(path) as f:
        raw = yaml.safe_load(f)
    return _resolve_env_vars(raw)


@dataclass
class TableConfig:
    name: str
    primary_key: str
    partition_column: str
    partition_lower_bound: int
    partition_upper_bound: int
    tracked_columns: list
    scd_type: int


def get_table_configs(cfg: dict) -> list[TableConfig]:
    return [TableConfig(**t) for t in cfg["tables"]]
