from .batches import write_batch
from .contracts import json_bytes


def order(identifier, customer, delivered):
    return {
        "order_id": identifier, "customer_id": customer, "order_status": "delivered" if delivered else "shipped",
        "order_purchase_timestamp": "2018-01-01 12:00:00", "order_approved_at": "",
        "order_delivered_customer_date": delivered, "order_estimated_delivery_date": "2018-01-05 00:00:00",
    }


def item(identifier, sequence, price, freight="0.00"):
    return {
        "order_id": identifier, "order_item_id": sequence, "product_id": "product",
        "seller_id": "seller", "price": price, "freight_value": freight,
    }


def payment(identifier, sequence, value):
    return {
        "order_id": identifier, "payment_sequential": sequence, "payment_type": "credit_card",
        "payment_installments": "1", "payment_value": value,
    }


def customer(identifier, buyer):
    return {
        "customer_id": identifier, "customer_unique_id": buyer, "customer_city": "sao paulo",
        "customer_state": "SP",
    }


def fixture():
    first = {
        "orders": [
            order("matched-a", "customer-a", "2018-01-04 00:00:00"),
            order("late-a", "customer-b", "2018-01-07 00:00:00"),
            order("late-b", "customer-c", ""),
            order("never", "customer-d", ""),
        ],
        "items": [
            item("matched-a", "1", "20.00", "2.00"), item("matched-a", "2", "8.00"),
            item("late-a", "1", "50.00"), item("late-b", "1", "80.00"),
            item("parent-later", "1", "11.00"),
        ],
        "payments": [
            payment("matched-a", "1", "10.00"), payment("matched-a", "2", "20.00"),
            payment("parent-later", "1", "11.00"),
        ],
        "customers": [
            customer("customer-a", "buyer-a"), customer("customer-b", "buyer-a"),
            customer("customer-c", "buyer-b"), customer("customer-d", "buyer-c"),
            customer("customer-e", "buyer-d"),
        ],
    }
    second = {
        "orders": [order("parent-later", "customer-e", ""), first["orders"][0]],
        "items": [
            first["items"][0], item("matched-a", "1", "99.00"), item("late-a", "9", "-1.00"),
        ],
        "payments": [
            payment("late-a", "1", "25.00"), payment("late-a", "2", "25.00"),
            payment("late-b", "1", "70.00"), payment("orphan", "1", "13.00"),
            payment("late-b", "9", "0.00"),
        ],
        "customers": [first["customers"][0]],
    }
    tags = {("items", 2): "NEGATIVE_AMOUNT:price", ("payments", 4): "NONPOSITIVE_PAYMENT:payment_value"}
    pending = {"late-a": "MATCHED", "late-b": "AMOUNT_MISMATCH"}
    return first, second, tags, pending


def write_fixture(directory, prefix=""):
    first, second, tags, pending = fixture()
    order_ids = {row["order_id"] for batch in (first, second) for row in batch["orders"]}
    order_ids.add("orphan")
    if prefix:
        for batch in (first, second):
            for entity, rows in batch.items():
                batch[entity] = [
                    {
                        key: prefix + value if value and key in {
                            "order_id", "customer_id", "customer_unique_id",
                        } else value
                        for key, value in row.items()
                    }
                    for row in rows
                ]
    directory.mkdir(parents=True, exist_ok=False)
    for batch, data, anomalies in ((1, first, {}), (2, second, tags)):
        path = directory / f"batch{batch}"
        files, injected = write_batch(path, data, anomalies)
        (path / "batch.json").write_bytes(json_bytes({"batch": batch, "files": files}))
    audit = {
        "pending_demo_orders": {prefix + key: value for key, value in pending.items()},
        "injected_invalid": injected,
        "orphan_order_ids": [prefix + "orphan"],
        "order_ids": sorted(prefix + key for key in order_ids),
    }
    (directory / "audit.json").write_bytes(json_bytes(audit))
    return audit
