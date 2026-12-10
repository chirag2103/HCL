import csv
import io
import random
from collections import defaultdict
from decimal import Decimal
from pathlib import Path

from .contracts import ENTITIES, MAX_FILES, MAX_SHARD_BYTES, InvalidInput, json_bytes, sha256


def read_source(directory):
    result = {}
    for entity, schema in ENTITIES.items():
        with (directory / schema.source).open(encoding="utf-8-sig", newline="") as source:
            reader = csv.DictReader(source)
            if not set(schema.columns).issubset(reader.fieldnames or []):
                raise InvalidInput(f"{schema.source} is missing columns from the brief")
            result[entity] = [
                {column: row[column] or "" for column in schema.columns} for row in reader
            ]
    return result


def holdback_payments(data, rng):
    items_total = defaultdict(Decimal)
    for row in data["items"]:
        items_total[row["order_id"]] += Decimal(row["price"]) + Decimal(row["freight_value"])
    payments = data["payments"]
    by_order = defaultdict(list)
    for index, row in enumerate(payments):
        by_order[row["order_id"]].append(index)
    order_ids = {row["order_id"] for row in data["orders"]}
    target = round(len(payments) * 0.10)
    chosen = set()
    cohort = {}
    cohort_counts = defaultdict(int)
    order_candidates = list(by_order)
    rng.shuffle(order_candidates)
    for order_id in order_candidates:
        indices = by_order[order_id]
        amounts = [Decimal(payments[i]["payment_value"]) for i in indices]
        if order_id not in order_ids or any(amount <= 0 for amount in amounts):
            continue
        difference = abs(items_total[order_id] - sum(amounts, Decimal(0)))
        status = "MATCHED" if difference <= Decimal("0.01") else "AMOUNT_MISMATCH"
        if cohort_counts[status] >= (5 if status == "MATCHED" else 2):
            continue
        if len(chosen) + len(indices) <= target:
            chosen.update(indices)
            cohort[order_id] = status
            cohort_counts[status] += 1
    remaining = [index for index in range(len(payments)) if index not in chosen]
    chosen.update(rng.sample(remaining, target - len(chosen)))
    return (
        [row for i, row in enumerate(payments) if i not in chosen],
        [row for i, row in enumerate(payments) if i in chosen],
        cohort,
    )


def csv_line(values):
    line = io.StringIO(newline="")
    csv.writer(line, lineterminator="\r\n").writerow(values)
    return line.getvalue().encode("utf-8")


def write_batch(directory, rows_by_entity, tags=None):
    directory.mkdir(parents=True, exist_ok=False)
    files, injected = [], []
    for entity, schema in ENTITIES.items():
        rows = rows_by_entity.get(entity, [])
        if not rows:
            continue
        (directory / entity).mkdir()
        header = csv_line(schema.columns)
        shard, number, count = bytearray(header), 1, 0

        def flush():
            file_id = f"part-{number:04}"
            path = directory / entity / f"{file_id}.csv"
            path.write_bytes(shard)
            files.append({
                "entity": entity, "file_id": file_id, "path": path.relative_to(directory).as_posix(),
                "sha256": sha256(shard), "rows": count,
            })

        for index, row in enumerate(rows):
            line = csv_line(row[column] for column in schema.columns)
            if len(header) + len(line) > MAX_SHARD_BYTES:
                raise InvalidInput(f"{entity} record {index + 1} is too large")
            if len(shard) + len(line) > MAX_SHARD_BYTES:
                flush()
                shard, number, count = bytearray(header), number + 1, 0
            shard.extend(line)
            count += 1
            tag = (tags or {}).get((entity, index))
            if tag:
                injected.append({
                    "entity": entity, "file_id": f"part-{number:04}",
                    "record_number": count, "error_reason": tag,
                })
        flush()
    if len(files) > MAX_FILES:
        raise InvalidInput(f"Batch has {len(files)} shards and the limit is {MAX_FILES}")
    return files, injected


def prepare(source, output, seed):
    data = read_source(source)
    if any(not rows for rows in data.values()):
        raise InvalidInput("All four Olist source CSVs must contain rows")
    rng = random.Random(seed)
    early, late, cohort = holdback_payments(data, rng)
    if not late:
        raise InvalidInput("Source must contain enough payments to generate a 10% holdback")
    batch1 = {**data, "payments": early}
    batch2 = {entity: [] for entity in ENTITIES}
    batch2["payments"].extend(late)
    final_target = len(late) / 0.92
    replay_count, orphan_count, invalid_count = (
        round(final_target * rate) for rate in (0.05, 0.01, 0.02)
    )
    replay_candidates = [
        (entity, index) for entity, rows in batch1.items() for index in range(len(rows))
    ]
    for entity, index in rng.sample(replay_candidates, replay_count):
        batch2[entity].append(batch1[entity][index])
    used_ids = {row["order_id"] for row in data["orders"] + data["payments"]}
    orphan_ids = []
    for index in range(orphan_count):
        identifier = f"chronos-orphan-{index:06}"
        while identifier in used_ids:
            identifier += "-x"
        used_ids.add(identifier)
        orphan_ids.append(identifier)
        batch2["payments"].append({
            "order_id": identifier, "payment_sequential": "1", "payment_type": "credit_card",
            "payment_installments": "1", "payment_value": "12.50",
        })
    mutations = (
        ("orders", "order_id", "", "MISSING_KEY:order_id"),
        ("items", "price", "-10.00", "NEGATIVE_AMOUNT:price"),
        ("payments", "payment_value", "0.00", "NONPOSITIVE_PAYMENT:payment_value"),
        ("orders", "order_purchase_timestamp", "not-a-timestamp", "INVALID_DATE:order_purchase_timestamp"),
        ("items", "freight_value", "-1.00", "NEGATIVE_AMOUNT:freight_value"),
    )
    tags = {}
    for index in range(invalid_count):
        entity, column, value, error = mutations[index % len(mutations)]
        row = dict(rng.choice(batch1[entity]), **{column: value})
        tags[entity, len(batch2[entity])] = error
        batch2[entity].append(row)
    output.mkdir(parents=True, exist_ok=False)
    files1, _ = write_batch(output / "batch1", batch1)
    files2, injected = write_batch(output / "batch2", batch2, tags)
    for batch, files in ((1, files1), (2, files2)):
        (output / f"batch{batch}" / "batch.json").write_bytes(json_bytes({
            "batch": batch, "files": files,
        }))
    summary = {
        "seed": seed,
        "source_rows": {entity: len(rows) for entity, rows in data.items()},
        "batch1_rows": {entity: len(rows) for entity, rows in batch1.items()},
        "batch2_rows": {entity: len(rows) for entity, rows in batch2.items()},
        "held_back_payments": len(late),
        "replayed_rows": replay_count,
        "orphan_order_ids": orphan_ids,
        "injected_invalid": injected,
        "pending_demo_orders": cohort,
    }
    (output / "audit.json").write_bytes(json_bytes(summary))
    return summary
