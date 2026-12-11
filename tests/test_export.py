import io
import json
import os
import uuid
from pathlib import Path

import boto3
import duckdb
import pyarrow.parquet as pq
import pytest
from botocore.exceptions import ClientError
from moto import mock_aws

from quake_lake.cli import main
from quake_lake.export import MARTS, export_gold
from quake_lake.storage import S3Storage, open_storage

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


def test_cli_puts_every_mart_on_s3(tmp_path, capsys):
    gold = tmp_path / "gold.duckdb"
    make_gold(gold)
    with mock_aws():
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.create_bucket(Bucket="lake")
        s3.put_object(Bucket="lake", Key="gold/dim_province/part-0.parquet", Body=b"last build")
        assert main(["export-gold", "--gold", str(gold), "--out", "s3://lake/gold/"]) == 0
        keys = [o["Key"] for o in s3.list_objects_v2(Bucket="lake")["Contents"]]
        assert sorted(keys) == sorted(
            f"gold/{t}/part-0.parquet" for t in MARTS
        )  # nothing else left
        for i, table in enumerate(MARTS):
            body = s3.get_object(Bucket="lake", Key=f"gold/{table}/part-0.parquet")["Body"].read()
            got = tmp_path / f"{table}.parquet"
            got.write_bytes(body)
            assert duckdb.sql(
                f"SELECT count(*) FROM read_parquet('{got.as_posix()}')"
            ).fetchall() == [(i + 1,)]
    out = capsys.readouterr().out
    assert "s3://lake/gold/fct_earthquakes/part-0.parquet  2 rows" in out
    assert "wrote 5 marts" in out


def test_cli_reports_a_missing_bucket(tmp_path, capsys):
    gold = tmp_path / "gold.duckdb"
    make_gold(gold)
    with mock_aws():
        assert main(["export-gold", "--gold", str(gold), "--out", "s3://no-such-bucket/gold"]) == 1
    assert "NoSuchBucket" in capsys.readouterr().err


def test_cli_refuses_another_scheme(tmp_path, capsys):
    gold = tmp_path / "gold.duckdb"
    make_gold(gold)
    assert main(["export-gold", "--gold", str(gold), "--out", "gs://lake/gold"]) == 1
    assert "unsupported storage URI" in capsys.readouterr().err
    assert not (tmp_path / "gs:").exists()


@pytest.mark.minio
@pytest.mark.skipif(
    not os.environ.get("QUAKE_LAKE_MINIO"), reason="set QUAKE_LAKE_MINIO=1 with MinIO up"
)
def test_minio_export(tmp_path):
    """The marts on a real MinIO (``make minio``), read back with pyarrow."""
    gold = tmp_path / "gold.duckdb"
    make_gold(gold)
    root = f"s3://lake/test-{uuid.uuid4().hex}/gold"
    assert main(["export-gold", "--gold", str(gold), "--out", root]) == 0
    store = open_storage(root)
    assert store.list() == sorted(f"{t}/part-0.parquet" for t in MARTS)
    for i, table in enumerate(MARTS):
        assert pq.read_table(io.BytesIO(store.get(f"{table}/part-0.parquet"))).num_rows == i + 1


def test_cli_refuses_an_empty_out(tmp_path, capsys, monkeypatch):
    gold = tmp_path / "gold.duckdb"
    make_gold(gold)
    monkeypatch.chdir(tmp_path)
    assert main(["export-gold", "--gold", str(gold), "--out", ""]) == 1
    assert "empty storage URI" in capsys.readouterr().err
    assert not list(tmp_path.glob("*.parquet"))


def test_cli_names_the_marts_that_reached_s3_before_a_failure(tmp_path, capsys, monkeypatch):
    gold = tmp_path / "gold.duckdb"
    make_gold(gold)
    real = S3Storage.put

    def put(self, key, data):
        if key == f"{MARTS[2]}/part-0.parquet":
            raise ClientError({"Error": {"Code": "ExpiredToken"}}, "PutObject")
        real(self, key, data)

    monkeypatch.setattr(S3Storage, "put", put)
    with mock_aws():
        boto3.client("s3", region_name="us-east-1").create_bucket(Bucket="lake")
        assert main(["export-gold", "--gold", str(gold), "--out", "s3://lake/gold"]) == 1
    out, err = capsys.readouterr()
    assert [line.split()[0] for line in out.splitlines()] == [
        f"s3://lake/gold/{t}/part-0.parquet" for t in MARTS[:2]
    ]
    assert "ExpiredToken" in err


def test_an_export_to_a_bucket_root_is_where_the_glue_tables_read(tmp_path):
    # The CLI side; infra/tests/modules.tftest.hcl pins the Glue side (s3://<gold>/<mart>/).
    glue = json.loads((ROOT / "infra/modules/catalog/gold_columns.json").read_text("utf-8"))
    gold = tmp_path / "gold.duckdb"
    make_gold(gold)
    with mock_aws():
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.create_bucket(Bucket="gold")
        assert main(["export-gold", "--gold", str(gold), "--out", "s3://gold"]) == 0
        keys = [o["Key"] for o in s3.list_objects_v2(Bucket="gold")["Contents"]]
    assert sorted(k.rsplit("/", 1)[0] + "/" for k in keys) == sorted(f"{t}/" for t in glue)
