from pathlib import Path

import duckdb
import pytest

from quake_lake.cli import main
from quake_lake.export import MARTS, export_gold

ROOT = Path(__file__).resolve().parents[1]


def make_gold(path: Path) -> None:
    with duckdb.connect(str(path)) as con:
        for i, table in enumerate(MARTS):
            con.execute(f"CREATE TABLE {table} AS SELECT range AS n FROM range({i + 1})")
        con.execute("CREATE VIEW stg_not_a_mart AS SELECT 1 AS n")


def test_the_list_is_every_mart_dbt_builds():
    built = {p.stem for p in (ROOT / "transform" / "models" / "marts").glob("*.sql")}
    assert set(MARTS) == built


def test_every_mart_is_written_whole(tmp_path):
    gold = tmp_path / "gold.duckdb"
    make_gold(gold)
    done = export_gold(gold, tmp_path / "out")
    assert [e.table for e in done] == list(MARTS)
    assert [e.rows for e in done] == [1, 2, 3, 4, 5]
    assert sorted(p.name for p in (tmp_path / "out").iterdir()) == sorted(
        f"{t}.parquet" for t in MARTS
    )  # no temporary files left, no view exported
    with duckdb.connect() as con:
        got = con.execute(
            "SELECT sum(n) FROM read_parquet($p)", {"p": str(done[-1].path)}
        ).fetchone()
    assert got == (10,)


def test_a_rerun_replaces_the_files(tmp_path):
    gold = tmp_path / "gold.duckdb"
    make_gold(gold)
    export_gold(gold, tmp_path / "out")
    with duckdb.connect(str(gold)) as con:
        con.execute("INSERT INTO dim_province SELECT 99")
    [first, *_] = export_gold(gold, tmp_path / "out")
    assert first.rows == 2


def test_cli_prints_each_mart(tmp_path, capsys):
    gold = tmp_path / "gold.duckdb"
    make_gold(gold)
    assert main(["export-gold", "--gold", str(gold), "--out", str(tmp_path / "pq")]) == 0
    out = capsys.readouterr().out
    assert "dim_province.parquet  1 row\n" in out
    assert "wrote 5 marts in" in out


def test_cli_without_gold_is_a_message_not_a_traceback(tmp_path, capsys):
    assert main(["export-gold", "--gold", str(tmp_path / "none.duckdb")]) == 1
    assert "no gold at" in capsys.readouterr().err


def test_a_failed_rename_keeps_the_old_file_and_cleans_up(tmp_path, monkeypatch):
    gold = tmp_path / "gold.duckdb"
    make_gold(gold)
    out = tmp_path / "out"
    export_gold(gold, out)
    before = (out / "dim_province.parquet").read_bytes()

    def refuse(src, dst):
        raise PermissionError("held open by a reader")

    monkeypatch.setattr("quake_lake.export.os.replace", refuse)
    with pytest.raises(PermissionError):
        export_gold(gold, out)
    assert (out / "dim_province.parquet").read_bytes() == before
    assert not list(out.glob("*.tmp"))


def test_cli_refuses_an_s3_out(tmp_path, capsys):
    gold = tmp_path / "gold.duckdb"
    make_gold(gold)
    assert main(["export-gold", "--gold", str(gold), "--out", "s3://lake/gold"]) == 1
    assert "--out is a local folder" in capsys.readouterr().err
