"""Generate fictional Kitebridge Payments activity."""

import csv
from datetime import datetime, timedelta, timezone
from os import link
from pathlib import Path
from tempfile import NamedTemporaryFile

from faker import Faker

BATCH_SIZE = 500
COLUMNS = (
    "transaction_id",
    "account_id",
    "customer_name",
    "transaction_type",
    "category",
    "merchant",
    "amount",
    "currency",
    "status",
    "transaction_ts",
    "batch_id",
)
# Amount bounds are in whole units of the selected currency.
TYPE_RANGES = {
    "deposit": (500, 50000),
    "withdrawal": (50, 20000),
    "transfer": (100, 30000),
    "card_payment": (5, 5000),
    "bill_payment": (20, 8000),
    "fee": (1, 150),
}
CATEGORIES = (
    "groceries", "salary", "rent", "utilities", "transport", "entertainment",
    "health", "education", "restaurants", "online_shopping", "airtime", "other",
)
CURRENCIES = ("ZAR", "NGN", "USD")
STATUSES = ("completed", "pending", "failed")
STATUS_WEIGHTS = (92, 5, 3)


def generate_rows(count: int, batch_id: str, interval_end: datetime | None = None) -> list[dict]:
    if count < 1:
        raise ValueError("ROWS_PER_BATCH must be a positive integer")

    # Airflow supplies a fixed batch time so retries reproduce the same rows.
    batch_time = interval_end or datetime.now(timezone.utc)
    if batch_time.tzinfo is not None:
        batch_time = batch_time.astimezone(timezone.utc)

    fake = Faker()
    fake.seed_instance(batch_id)
    random = fake.random
    rows = []
    for _ in range(count):
        kind = random.choice(tuple(TYPE_RANGES))
        low, high = TYPE_RANGES[kind]
        cents = random.randint(low * 100, high * 100)
        transaction_ts = batch_time - timedelta(seconds=random.randint(0, 3599))
        rows.append({
            "transaction_id": fake.uuid4(),
            "account_id": f"ACC{random.randint(100000, 999999)}",
            "customer_name": fake.name(),
            "transaction_type": kind,
            "category": random.choice(CATEGORIES),
            "merchant": fake.company(),
            "amount": f"{cents // 100}.{cents % 100:02d}",
            "currency": random.choice(CURRENCIES),
            "status": random.choices(STATUSES, weights=STATUS_WEIGHTS)[0],
            "transaction_ts": transaction_ts.strftime("%Y-%m-%d %H:%M:%S"),
            "batch_id": batch_id,
        })
    return rows


def write_csv(rows, path: str | Path) -> int:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    count = 0

    # Publish the CSV only after all rows have been written.
    with NamedTemporaryFile(
        mode="w", encoding="utf-8", newline="", dir=path.parent, delete=False
    ) as temporary:
        temporary_path = Path(temporary.name)
        try:
            writer = csv.DictWriter(temporary, fieldnames=COLUMNS)
            writer.writeheader()
            for count, row in enumerate(rows, start=1):
                writer.writerow(row)
            temporary.close()
            link(temporary_path, path)
        finally:
            temporary_path.unlink(missing_ok=True)
    return count
