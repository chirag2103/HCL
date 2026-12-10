import csv
import json
from decimal import Decimal

import duckdb
import pytest

from chronosledger.batches import csv_line, prepare
from chronosledger.contracts import ENTITIES, InvalidInput, manifest_files, sha256
from chronosledger.fixture import fixture, write_fixture
from chronosledger.sql import FACT, KPI, PERIOD, bootstrap, make_query
from chronosledger.validation import classify_csv


def csv_bytes(entity, rows):
    keys = ENTITIES[entity].columns
    return csv_line(keys) + b"".join(csv_line([row[key] for key in keys]) for row in rows)


def parse_lines(data):
    return [json.loads(line) for line in data.splitlines()]


def create_table(db, name, columns):
    db.execute(f"CREATE TABLE {name} ({', '.join(f'{key} {kind}' for key, kind in columns.items())})")


def create_lake(db):
    for entity, schema in ENTITIES.items():
        create_table(db, f"stage_{entity}", {
            **dict.fromkeys(schema.columns, "string"), "source_key": "string",
            "record_number": "bigint", "run_id": "string", "file_id": "string",
        })
        create_table(db, f"silver_{entity}", {**schema.columns, **PERIOD})
    create_table(db, "fact_order_reconciliation", FACT)
    create_table(db, "agg_state_monthly_kpis", KPI)
    for statement in bootstrap("test-lake"):
        if statement.startswith((
            "CREATE OR REPLACE VIEW vw_affected_orders",
            "CREATE OR REPLACE VIEW vw_payment_method_breakdown",
        )):
            db.execute(statement)


def stage(db, identifier, batch):
    errors = {}
    for entity, rows in batch.items():
        key = f"bronze/{identifier}/{entity}/part-0001.csv"
        valid, quarantined, counts = classify_csv(csv_bytes(entity, rows), entity, key)
        assert counts["accepted"] + counts["quarantined"] == counts["rows"]
        errors[entity] = [row["error_reason"] for row in parse_lines(quarantined)]
        columns = [*ENTITIES[entity].columns, "source_key", "record_number", "run_id", "file_id"]
        values = [
            [*([row[column] for column in columns[:-2]]), identifier, "part-0001"]
            for row in parse_lines(valid)
        ]
        if values:
            db.executemany(
                f"INSERT INTO stage_{entity} VALUES ({', '.join('?' for _ in columns)})", values,
            )
    return errors


def execute_sql(db, identifier):
    steps = [
        *(f"silver:{entity}" for entity in ENTITIES),
        *(f"backfill:{entity}" for entity in ("items", "payments", "customers")), "fact", "kpi",
    ]
    for step in steps:
        db.execute(make_query(step, identifier, "test-lake", []))


def snapshot(db):
    return [
        db.execute(query).fetchall()
        for query in (
            "SELECT * FROM fact_order_reconciliation ORDER BY order_id",
            "SELECT * FROM agg_state_monthly_kpis ORDER BY purchase_year, purchase_month, customer_state",
            "SELECT * FROM vw_payment_method_breakdown ORDER BY payment_type",
        )
    ]


def test_reconciliation_and_replay():
    first, second, _, _ = fixture()
    with duckdb.connect() as db:
        create_lake(db)
        stage(db, "batch-1", first)
        execute_sql(db, "batch-1")
        st = dict(db.execute("SELECT order_id, reconciliation_status FROM fact_order_reconciliation").fetchall())
        assert st["late-a"] == "UNPAID_PENDING"
        assert st["late-b"] == "UNPAID_PENDING"
        assert st["parent-later"] == "ORPHAN_PAYMENT"
        assert db.execute("""
            SELECT expected_total, paid_total, is_late_delivery, delivery_delay_days
            FROM fact_order_reconciliation WHERE order_id = 'matched-a'
        """).fetchone() == (Decimal("30.00"), Decimal("30.00"), False, -1)

        errors = stage(db, "batch-2", second)
        assert errors["items"] == ["NEGATIVE_AMOUNT:price"]
        assert errors["payments"] == ["NONPOSITIVE_PAYMENT:payment_value"]
        counts = dict(
            (entity, (repeated, conflicts))
            for entity, repeated, conflicts in db.execute(
                make_query("duplicate_audit", "batch-2", "test-lake", []),
            ).fetchall()
        )
        assert counts["items"] == (2, 1)
        execute_sql(db, "batch-2")
        rows = db.execute("""
            SELECT order_id, reconciliation_status, is_late_delivery, delivery_delay_days
            FROM fact_order_reconciliation ORDER BY order_id
        """).fetchall()
        assert rows == [
            ("late-a", "MATCHED", True, 2),
            ("late-b", "AMOUNT_MISMATCH", None, None),
            ("matched-a", "MATCHED", False, -1),
            ("never", "UNPAID_PENDING", None, None),
            ("orphan", "ORPHAN_PAYMENT", None, None),
            ("parent-later", "MATCHED", None, None),
        ]
        assert db.execute("""
            SELECT purchase_year, purchase_month FROM silver_payments WHERE order_id = 'parent-later'
        """).fetchone() == (2018, 1)
        assert db.execute("""
            SELECT total_orders, gmv, paid_total, unique_customers, mismatch_rate_pct, late_delivery_rate_pct
            FROM agg_state_monthly_kpis
        """).fetchone() == (5, Decimal("171.00"), Decimal("161.00"), 4, 20.0, 50.0)
        original = snapshot(db)
        execute_sql(db, "batch-2")
        stage(db, "batch-2-replayed", second)
        execute_sql(db, "batch-2-replayed")
        assert snapshot(db) == original


def test_malformed_csv_and_invalid_keys_have_distinct_paths():
    key = "bronze/test/orders/part-0001.csv"
    with pytest.raises(InvalidInput, match="CSV header"):
        classify_csv(b"bad_header\n", "orders", key)
    first, _, _, _ = fixture()
    data = csv_bytes("orders", [dict(first["orders"][0], order_id="")])
    valid, rejected, counts = classify_csv(data, "orders", key)
    assert not valid
    assert counts == {"rows": 1, "accepted": 0, "quarantined": 1}
    assert parse_lines(rejected)[0]["error_reason"] == "MISSING_KEY:order_id"
    with pytest.raises(InvalidInput, match="Unreadable"):
        classify_csv(data + b'"unfinished\n', "orders", key)


def test_manifest_rejects_duplicate_parts_and_cross_run_paths():
    row = {
        "key": "bronze/run/payments/part-0001.csv", "entity": "payments",
        "file_id": "part-0001", "sha256": sha256(b"data"), "rows": 1,
    }
    manifest = {"schema_version": 1, "run_id": "run", "batch": 1, "files": [row]}
    assert manifest_files(manifest, "run") == [row]
    with pytest.raises(InvalidInput, match="once"):
        manifest_files({**manifest, "files": [row, row]}, "run")
    with pytest.raises(InvalidInput, match="must agree"):
        manifest_files({**manifest, "files": [dict(row, key=row["key"].replace("/run/", "/other/"))]}, "run")


def test_generator_is_seeded_and_does_not_release_holdbacks_twice(tmp_path):
    source = tmp_path / "olist"
    source.mkdir()
    first, _, _, _ = fixture()
    for entity, schema in ENTITIES.items():
        rows = first[entity] * 30 if entity != "payments" else [
            dict(row, payment_sequential=str(i * 3 + j + 1))
            for i in range(30) for j, row in enumerate(first[entity])
        ]
        (source / schema.source).write_bytes(csv_bytes(entity, rows))
    a = prepare(source, tmp_path / "a", 42)
    b = prepare(source, tmp_path / "b", 42)
    assert a == b
    assert a["held_back_payments"] + a["batch1_rows"]["payments"] == a["source_rows"]["payments"]
    for batch in ("batch1", "batch2"):
        assert (tmp_path / "a" / batch / "batch.json").read_bytes() == (
            tmp_path / "b" / batch / "batch.json"
        ).read_bytes()


def test_live_fixtures_isolate_sessions_and_preserve_delayed_payment_keys(tmp_path):
    first = write_fixture(tmp_path / "first", prefix="live-a-")
    second = write_fixture(tmp_path / "second", prefix="live-b-")
    assert set(first["order_ids"]).isdisjoint(second["order_ids"])
    directory = tmp_path / "first"

    def rows(batch, entity):
        with (directory / batch / entity / "part-0001.csv").open(encoding="utf-8", newline="") as file:
            return list(csv.DictReader(file))

    orders = {row["order_id"] for row in rows("batch1", "orders")}
    payments = {row["order_id"] for row in rows("batch2", "payments")}
    pending = set(first["pending_demo_orders"])
    assert pending == {"live-a-late-a", "live-a-late-b"}
    assert pending <= orders & payments
    assert first["order_ids"] == sorted(orders | {"live-a-parent-later", "live-a-orphan"})
