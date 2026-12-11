"""Gold's marts as Parquet: one file per mart, read from the DuckDB file dbt builds.

For readers that can't share the DuckDB file with the `gold` task (DuckDB lets one process
write it), such as a dashboard in the compose stack, or Athena. Each file is written next to
its final name and then renamed over it, so a reader never sees a half-written one.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

import duckdb

# The tables in transform/models/marts/ (a test keeps the two in step).
MARTS = (
    "dim_province",
    "fct_earthquakes",
    "agg_daily_activity",
    "agg_daily_activity_local",
    "agg_province_magnitude",
)


@dataclass(frozen=True)
class Exported:
    table: str
    rows: int
    path: Path


def export_gold(gold: Path, out: Path) -> list[Exported]:
    """Write every mart in `gold` to `out/<mart>.parquet`."""
    if not gold.is_file():
        raise FileNotFoundError(f"no gold at {gold}: run `make gold` first")
    out.mkdir(parents=True, exist_ok=True)
    done = []
    with duckdb.connect(str(gold), read_only=True) as con:
        for table in MARTS:
            final = out / f"{table}.parquet"
            tmp = out / f".{table}.parquet.tmp"
            # Table names are the constants above, and the path is bound as a parameter.
            con.execute(f"COPY (SELECT * FROM {table}) TO $p (FORMAT parquet)", {"p": str(tmp)})
            os.replace(tmp, final)
            rows = con.execute("SELECT count(*) FROM read_parquet($p)", {"p": str(final)})
            done.append(Exported(table, rows.fetchone()[0], final))  # type: ignore[index]
    return done
