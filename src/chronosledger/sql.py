from .contracts import ENTITIES, file_prefix, run_id


PERIOD = {"purchase_year": "int", "purchase_month": "int"}
FACT = {
    "order_id": "string", "has_order": "boolean", "customer_id": "string",
    "customer_unique_id": "string", "customer_state": "string", "order_status": "string",
    "order_purchase_timestamp": "timestamp", "order_delivered_customer_date": "timestamp",
    "order_estimated_delivery_date": "timestamp", "expected_total": "decimal(24,2)",
    "paid_total": "decimal(24,2)", "reconciliation_status": "string",
    "is_late_delivery": "boolean", "delivery_delay_days": "bigint", **PERIOD,
}
KPI = {
    "customer_state": "string", "total_orders": "bigint", "gmv": "decimal(30,2)",
    "paid_total": "decimal(30,2)", "unique_customers": "bigint",
    "mismatch_rate_pct": "double", "late_delivery_rate_pct": "double", **PERIOD,
}
KPI_KEY = ("purchase_year", "purchase_month", "customer_state")
QUARANTINE = {
    "source_key": "string", "record_number": "bigint", "error_reason": "string", "raw_json": "string",
}


def literal(value):
    return "'" + value.replace("'", "''") + "'"


def external_table(table, columns, location):
    definitions = ", ".join(f"{name} {kind}" for name, kind in columns.items())
    return f"""CREATE EXTERNAL TABLE IF NOT EXISTS {table} ({definitions})
PARTITIONED BY (run_id string, file_id string)
ROW FORMAT SERDE 'org.apache.hive.hcatalog.data.JsonSerDe'
STORED AS TEXTFILE
LOCATION {literal(location)}"""


def iceberg_table(table, columns, location):
    definitions = ", ".join(f"{name} {kind}" for name, kind in columns.items())
    return f"""CREATE TABLE IF NOT EXISTS {table} ({definitions})
PARTITIONED BY (purchase_year, purchase_month)
LOCATION {literal(location)}
TBLPROPERTIES ('table_type'='ICEBERG', 'format'='parquet', 'write_compression'='snappy')"""


def bootstrap(bucket):
    root = f"s3://{bucket}"
    for entity, schema in ENTITIES.items():
        columns = dict.fromkeys(schema.columns, "string")
        columns.update(source_key="string", record_number="bigint")
        yield external_table(f"stage_{entity}", columns, f"{root}/staging/{entity}/")
        yield external_table(f"quarantine_{entity}", QUARANTINE, f"{root}/quarantine/{entity}/")
        yield iceberg_table(
            f"silver_{entity}", {**schema.columns, **PERIOD}, f"{root}/silver/{entity}/",
        )
    yield iceberg_table("fact_order_reconciliation", FACT, f"{root}/gold/fact_order_reconciliation/")
    yield iceberg_table("agg_state_monthly_kpis", KPI, f"{root}/gold/agg_state_monthly_kpis/")
    yield """CREATE OR REPLACE VIEW vw_payment_method_breakdown AS
SELECT coalesce(payment_type, 'UNKNOWN') AS payment_type, count(*) AS transaction_count,
       sum(payment_value) AS total_payment_value
FROM silver_payments GROUP BY 1"""
    yield """CREATE OR REPLACE VIEW vw_quarantine AS
""" + "\nUNION ALL\n".join(
        f"SELECT '{entity}' AS entity, q.* FROM quarantine_{entity} q" for entity in ENTITIES
    )
    yield """CREATE OR REPLACE VIEW vw_affected_orders AS
SELECT run_id, order_id FROM stage_orders
UNION
SELECT run_id, order_id FROM stage_items
UNION
SELECT run_id, order_id FROM stage_payments
UNION
SELECT c.run_id, o.order_id FROM stage_customers c
JOIN silver_orders o ON c.customer_id = o.customer_id"""


def register(zone, entity, identifier, files, bucket):
    base = "stage" if zone == "staging" else zone
    partitions = []
    for file in files:
        file_id = file["file_id"]
        path = file_prefix(zone, entity, identifier, file_id)
        partitions.append(
            f"PARTITION (run_id={literal(identifier)}, file_id={literal(file_id)}) "
            f"LOCATION {literal(f's3://{bucket}/{path}')}"
        )
    return f"ALTER TABLE {base}_{entity} ADD IF NOT EXISTS\n" + "\n".join(partitions)


def match(keys, left="target", right="incoming"):
    return " AND ".join(f"{left}.{name} = {right}.{name}" for name in keys)


def fields(columns, alias):
    return ", ".join(f"{alias}.{name}" for name in columns)


def differences(columns, left, right):
    return " OR ".join(f"{left}.{name} IS DISTINCT FROM {right}.{name}" for name in columns)


def insert_clause(columns):
    return (
        f"WHEN NOT MATCHED THEN INSERT ({', '.join(columns)}) "
        f"VALUES ({fields(columns, 'incoming')})"
    )


def ranked_stage(entity, identifier):
    schema = ENTITIES[entity]
    projected = [
        column if kind == "string" else f"CAST({column} AS {kind}) AS {column}"
        for column, kind in schema.columns.items()
    ]
    return f"""SELECT typed.*, row_number() OVER (
    PARTITION BY {', '.join(schema.key)} ORDER BY file_id, record_number
) AS row_rank
FROM (
    SELECT {', '.join(projected)}, file_id, record_number
    FROM stage_{entity} WHERE run_id = {literal(identifier)}
) typed"""


def customer_period():
    return """SELECT customer_id, min(order_purchase_timestamp) AS purchased_at
FROM silver_orders WHERE customer_id IS NOT NULL GROUP BY customer_id"""


def merge_silver(entity, identifier):
    schema = ENTITIES[entity]
    if entity == "orders":
        purchased_at, join = "s.order_purchase_timestamp", ""
    elif entity == "customers":
        purchased_at = "o.purchased_at"
        join = f"LEFT JOIN ({customer_period()}) o ON s.customer_id = o.customer_id"
    else:
        purchased_at = "o.order_purchase_timestamp"
        join = "LEFT JOIN silver_orders o ON s.order_id = o.order_id"
    columns = {**schema.columns, **PERIOD}
    return f"""MERGE INTO silver_{entity} target
USING (
    SELECT {fields(schema.columns, 's')}, year({purchased_at}) AS purchase_year,
           month({purchased_at}) AS purchase_month
    FROM ({ranked_stage(entity, identifier)}) s
    {join}
    WHERE s.row_rank = 1
) incoming
ON {match(schema.key)}
{insert_clause(columns)}"""


def backfill_period(entity, identifier):
    schema = ENTITIES[entity]
    if entity == "customers":
        counterpart = f"""SELECT p.customer_id, p.purchased_at FROM ({customer_period()}) p
JOIN (SELECT DISTINCT customer_id FROM stage_orders WHERE run_id = {literal(identifier)}) s
ON p.customer_id = s.customer_id"""
        key = "customer_id"
    else:
        counterpart = f"""SELECT o.order_id, o.order_purchase_timestamp AS purchased_at
FROM silver_orders o
JOIN (SELECT DISTINCT order_id FROM stage_orders WHERE run_id = {literal(identifier)}) s
ON o.order_id = s.order_id"""
        key = "order_id"
    return f"""MERGE INTO silver_{entity} target
USING (
    SELECT {fields(schema.key, 'c')}, year(p.purchased_at) AS purchase_year,
           month(p.purchased_at) AS purchase_month
    FROM silver_{entity} c JOIN ({counterpart}) p ON c.{key} = p.{key}
    WHERE c.purchase_year IS DISTINCT FROM year(p.purchased_at)
       OR c.purchase_month IS DISTINCT FROM month(p.purchased_at)
) incoming
ON {match(schema.key)}
WHEN MATCHED THEN UPDATE SET purchase_year = incoming.purchase_year,
                             purchase_month = incoming.purchase_month"""


def duplicate_audit(identifier):
    queries = []
    for entity, schema in ENTITIES.items():
        differences_from_silver = differences(schema.columns, "s", "t")
        differences_from_winner = differences(schema.columns, "s", "w")
        key = schema.key[0]
        ranked = ranked_stage(entity, identifier)
        queries.append(f"""SELECT {literal(entity)} AS entity,
    count_if(t.{key} IS NOT NULL OR s.row_rank > 1) AS repeated_keys,
    count_if(CASE WHEN t.{key} IS NOT NULL THEN ({differences_from_silver})
                  ELSE ({differences_from_winner}) END) AS conflicting_rows
FROM ({ranked}) s
JOIN ({ranked}) w ON {match(schema.key, 's', 'w')} AND w.row_rank = 1
LEFT JOIN silver_{entity} t ON {match(schema.key, 's', 't')}""")
    return "\nUNION ALL\n".join(queries)


def fact_source(identifier):
    return f"""WITH affected AS (
    SELECT order_id FROM vw_affected_orders WHERE run_id = {literal(identifier)}
), items AS (
    SELECT i.order_id, CAST(sum(i.price + i.freight_value) AS decimal(24,2)) AS expected_total
    FROM silver_items i JOIN affected a ON a.order_id = i.order_id GROUP BY i.order_id
), payments AS (
    SELECT p.order_id, CAST(sum(p.payment_value) AS decimal(24,2)) AS paid_total
    FROM silver_payments p JOIN affected a ON a.order_id = p.order_id GROUP BY p.order_id
)
SELECT a.order_id, o.order_id IS NOT NULL AS has_order, o.customer_id,
       c.customer_unique_id, c.customer_state, o.order_status, o.order_purchase_timestamp,
       o.order_delivered_customer_date, o.order_estimated_delivery_date,
       coalesce(i.expected_total, CAST(0 AS decimal(24,2))) AS expected_total,
       coalesce(p.paid_total, CAST(0 AS decimal(24,2))) AS paid_total,
       CASE WHEN o.order_id IS NULL THEN 'ORPHAN_PAYMENT'
            WHEN p.paid_total IS NULL OR p.paid_total = 0 THEN 'UNPAID_PENDING'
            WHEN abs(coalesce(i.expected_total, 0) - p.paid_total) <= decimal '0.01' THEN 'MATCHED'
            ELSE 'AMOUNT_MISMATCH' END AS reconciliation_status,
       o.order_delivered_customer_date > o.order_estimated_delivery_date AS is_late_delivery,
       date_diff('day', CAST(o.order_estimated_delivery_date AS date),
                        CAST(o.order_delivered_customer_date AS date)) AS delivery_delay_days,
       o.purchase_year, o.purchase_month
FROM affected a
LEFT JOIN silver_orders o ON a.order_id = o.order_id
LEFT JOIN items i ON a.order_id = i.order_id
LEFT JOIN payments p ON a.order_id = p.order_id
LEFT JOIN silver_customers c ON o.customer_id = c.customer_id
WHERE o.order_id IS NOT NULL OR p.order_id IS NOT NULL"""


def merge_fact(identifier):
    changed = [name for name in FACT if name != "order_id"]
    updates = ", ".join(f"{name} = incoming.{name}" for name in changed)
    return f"""MERGE INTO fact_order_reconciliation target
USING ({fact_source(identifier)}) incoming
ON target.order_id = incoming.order_id
WHEN MATCHED AND ({differences(changed, 'target', 'incoming')})
    THEN UPDATE SET {updates}
{insert_clause(FACT)}"""


def kpi_source(identifier):
    return f"""WITH months AS (
    SELECT DISTINCT f.purchase_year, f.purchase_month
    FROM fact_order_reconciliation f
    JOIN vw_affected_orders a ON f.order_id = a.order_id
    WHERE a.run_id = {literal(identifier)} AND f.has_order
), recomputed AS (
    SELECT coalesce(f.customer_state, 'UNKNOWN') AS customer_state,
           count(*) AS total_orders, CAST(sum(f.expected_total) AS decimal(30,2)) AS gmv,
           CAST(sum(f.paid_total) AS decimal(30,2)) AS paid_total,
           count(DISTINCT f.customer_unique_id) AS unique_customers,
           100e0 * count_if(f.reconciliation_status = 'AMOUNT_MISMATCH') / count(*) AS mismatch_rate_pct,
           100e0 * count_if(f.is_late_delivery) / nullif(count(f.is_late_delivery), 0)
               AS late_delivery_rate_pct,
           f.purchase_year, f.purchase_month
    FROM fact_order_reconciliation f JOIN months m ON {match(PERIOD, 'f', 'm')}
    WHERE f.has_order
    GROUP BY 1, f.purchase_year, f.purchase_month
), prior AS (
    SELECT k.purchase_year, k.purchase_month, k.customer_state
    FROM agg_state_monthly_kpis k JOIN months m ON {match(PERIOD, 'k', 'm')}
)
SELECT coalesce(r.customer_state, p.customer_state) AS customer_state,
       r.total_orders, r.gmv, r.paid_total, r.unique_customers,
       CAST(r.mismatch_rate_pct AS double) AS mismatch_rate_pct,
       CAST(r.late_delivery_rate_pct AS double) AS late_delivery_rate_pct,
       coalesce(r.purchase_year, p.purchase_year) AS purchase_year,
       coalesce(r.purchase_month, p.purchase_month) AS purchase_month,
       r.total_orders IS NULL AS remove_group
FROM recomputed r FULL JOIN prior p ON {match(KPI_KEY, 'r', 'p')}"""


def merge_kpi(identifier):
    changed = [name for name in KPI if name not in KPI_KEY]
    updates = ", ".join(f"{name} = incoming.{name}" for name in changed)
    return f"""MERGE INTO agg_state_monthly_kpis target
USING ({kpi_source(identifier)}) incoming
ON {match(KPI_KEY)}
WHEN MATCHED AND incoming.remove_group THEN DELETE
WHEN MATCHED AND ({differences(changed, 'target', 'incoming')}) THEN UPDATE SET {updates}
{insert_clause(KPI)}"""


def make_query(step, identifier, bucket, files):
    run_id(identifier)
    action, _, entity = step.partition(":")
    if action in {"staging", "quarantine"} and entity in ENTITIES:
        count = "accepted" if action == "staging" else "quarantined"
        selected = [file for file in files if file["entity"] == entity and file[count] > 0]
        return register(action, entity, identifier, selected, bucket)
    if action == "silver" and entity in ENTITIES:
        return merge_silver(entity, identifier)
    if action == "backfill" and entity in {"items", "payments", "customers"}:
        return backfill_period(entity, identifier)
    if step == "duplicate_audit":
        return duplicate_audit(identifier)
    if step == "fact":
        return merge_fact(identifier)
    if step == "kpi":
        return merge_kpi(identifier)
    raise ValueError(f"Unknown SQL step: {step}")


def planned_steps(files):
    for zone, count in (("staging", "accepted"), ("quarantine", "quarantined")):
        for entity in ENTITIES:
            if any(file["entity"] == entity and file[count] > 0 for file in files):
                yield f"{zone}:{entity}"
    yield "duplicate_audit"
    for entity in ENTITIES:
        yield f"silver:{entity}"
    if any(file["entity"] == "orders" and file["accepted"] > 0 for file in files):
        for entity in ("items", "payments", "customers"):
            yield f"backfill:{entity}"
    yield "fact"
    yield "kpi"
