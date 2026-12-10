import csv
import io
import re
from datetime import datetime
from decimal import Decimal, InvalidOperation

from .contracts import ENTITIES, InvalidInput, json_bytes


INTEGER = re.compile(r"[0-9]{1,10}")
TIMESTAMP = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}")
MONEY = re.compile(r"[+-]?[0-9]{1,16}(?:\.[0-9]{1,2})?")
CENT = Decimal("0.01")


class InvalidRow(ValueError):
    pass


def canonical_row(schema, row):
    normalized = {}
    for column, kind in schema.columns.items():
        raw = row[column].strip()
        if not raw:
            if column in schema.key:
                raise InvalidRow(f"MISSING_KEY:{column}")
            if column in schema.required_values:
                raise InvalidRow(f"MISSING_VALUE:{column}")
            normalized[column] = None
            continue
        if kind == "timestamp":
            try:
                if not TIMESTAMP.fullmatch(raw):
                    raise ValueError
                datetime.strptime(raw, "%Y-%m-%d %H:%M:%S")
            except ValueError as error:
                raise InvalidRow(f"INVALID_DATE:{column}") from error
        elif kind == "int":
            if not INTEGER.fullmatch(raw) or int(raw) > 2_147_483_647:
                raise InvalidRow(f"INVALID_INTEGER:{column}")
            if column in schema.key and int(raw) == 0:
                raise InvalidRow(f"INVALID_INTEGER:{column}")
            raw = str(int(raw))
        elif kind.startswith("decimal"):
            try:
                if not MONEY.fullmatch(raw):
                    raise InvalidOperation
                amount = Decimal(raw)
            except InvalidOperation as error:
                raise InvalidRow(f"INVALID_AMOUNT:{column}") from error
            if column == "payment_value" and amount <= 0:
                raise InvalidRow(f"NONPOSITIVE_PAYMENT:{column}")
            if amount < 0:
                raise InvalidRow(f"NEGATIVE_AMOUNT:{column}")
            raw = format((amount or Decimal(0)).quantize(CENT), "f")
        normalized[column] = raw
    return normalized


def classify_csv(data, entity, source_key):
    schema = ENTITIES[entity]
    valid, quarantined = io.BytesIO(), io.BytesIO()
    counts = {"rows": 0, "accepted": 0, "quarantined": 0}
    try:
        reader = csv.reader(io.StringIO(data.decode("utf-8-sig"), newline=""), strict=True)
        header = next(reader, [])
        if len(set(header)) != len(header) or not set(schema.columns).issubset(header):
            raise InvalidInput(f"Invalid {entity} CSV header")
        for number, cells in enumerate(reader, 1):
            counts["rows"] += 1
            metadata = {"source_key": source_key, "record_number": number}
            try:
                if len(cells) != len(header):
                    raise InvalidRow("COLUMN_COUNT_MISMATCH")
                row = canonical_row(schema, dict(zip(header, cells, strict=True)))
            except InvalidRow as error:
                quarantined.write(json_bytes({
                    **metadata, "error_reason": str(error),
                    "raw_json": json_bytes({"header": header, "values": cells}).decode("utf-8"),
                }) + b"\n")
                counts["quarantined"] += 1
            else:
                valid.write(json_bytes({**row, **metadata}) + b"\n")
                counts["accepted"] += 1
    except (UnicodeDecodeError, csv.Error) as error:
        raise InvalidInput(f"Unreadable {entity} CSV") from error
    return valid.getvalue(), quarantined.getvalue(), counts

