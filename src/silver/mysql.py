"""Load and verify batches in MySQL and upgrade older schemas."""

import csv
import os
from contextlib import closing
from pathlib import Path

import pymysql

from include.generator import COLUMNS

# MySQL batches

INSERT_COLUMNS = ", ".join(COLUMNS)
INSERT_VALUES = ", ".join(["%s"] * len(COLUMNS))
INSERT_TRANSACTION = f"INSERT INTO transactions ({INSERT_COLUMNS}) VALUES ({INSERT_VALUES})"


def connect():
    """Open a MySQL connection with manual commits."""
    return pymysql.connect(
        host=os.environ.get("MYSQL_HOST", "mysql"),
        port=int(os.environ.get("MYSQL_PORT", "3306")),
        user=os.environ["MYSQL_USER"],
        password=os.environ["MYSQL_PASSWORD"],
        database=os.environ["MYSQL_DATABASE"],
        autocommit=False,
    )


def count_batch(cursor, batch_id: str) -> int:
    cursor.execute("SELECT COUNT(*) FROM transactions WHERE batch_id = %s", (batch_id,))
    return cursor.fetchone()[0]


def load_batch(path: Path, batch_id: str, expected_count: int) -> int:
    """Check the CSV and insert the batch only if it is new."""
    transactions = []
    with path.open(encoding="utf-8", newline="") as file:
        reader = csv.DictReader(file)
        if tuple(reader.fieldnames or ()) != COLUMNS:
            raise ValueError(f"Unexpected CSV columns in {path}")
        for row in reader:
            if row["batch_id"] != batch_id or None in row or None in row.values():
                raise ValueError(f"Invalid CSV row for batch {batch_id} on line {reader.line_num}")
            # MySQL uses NULL for empty fields.
            values = tuple(row[column] or None for column in COLUMNS)
            transactions.append(values)

    if len(transactions) != expected_count:
        raise ValueError(f"CSV has {len(transactions)} rows for batch {batch_id}, expected {expected_count}")

    with closing(connect()) as connection:
        try:
            with connection.cursor() as cursor:
                existing_count = count_batch(cursor, batch_id)
                if existing_count:
                    if existing_count != expected_count:
                        raise ValueError(f"Existing batch {batch_id} has {existing_count} rows, expected {expected_count}")
                    return existing_count
                cursor.executemany(INSERT_TRANSACTION, transactions)
            connection.commit()
        except Exception:
            connection.rollback()
            raise
    return len(transactions)


def verify_batch(batch_id: str, expected_count: int) -> int:
    with closing(connect()) as connection, connection.cursor() as cursor:
        actual_count = count_batch(cursor, batch_id)

    if actual_count != expected_count:
        raise ValueError(f"Batch {batch_id} has {actual_count} rows, expected {expected_count}")
    return actual_count


# Airflow startup

def migrate_transactions() -> None:
    """Update an older MySQL schema while keeping its transaction history."""
    with closing(connect()) as connection, connection.cursor() as cursor:
        cursor.execute("SHOW COLUMNS FROM transactions")
        columns = []
        for column in cursor.fetchall():
            columns.append(column[0])
        if "occurred_at" in columns:
            # MySQL commits schema changes independently of batch transactions.
            cursor.execute("""
                ALTER TABLE transactions
                    MODIFY transaction_id VARCHAR(36) NOT NULL,
                    MODIFY customer_id INT UNSIGNED NULL,
                    MODIFY transaction_type VARCHAR(30) NOT NULL,
                    MODIFY amount DECIMAL(14, 2) NOT NULL,
                    MODIFY currency CHAR(3) NOT NULL,
                    MODIFY status VARCHAR(20) NOT NULL,
                    MODIFY batch_id VARCHAR(64) NOT NULL,
                    RENAME COLUMN occurred_at TO transaction_ts,
                    ADD COLUMN account_id VARCHAR(20),
                    ADD COLUMN customer_name VARCHAR(100),
                    ADD COLUMN category VARCHAR(30),
                    ADD COLUMN merchant VARCHAR(150),
                    RENAME INDEX transactions_batch_idx TO idx_batch,
                    ADD INDEX idx_account (account_id)
                """)
        if "customer_id" in columns:
            cursor.execute("""
                UPDATE transactions
                SET account_id = CONCAT('ACC-', LPAD(customer_id, 5, '0'))
                WHERE account_id IS NULL AND customer_id IS NOT NULL
                """)
            connection.commit()


if __name__ == "__main__":
    migrate_transactions()
