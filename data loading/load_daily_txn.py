"""Append synthetic daily transactions and loan payments to ``bfsi_practice``.

Install dependencies with: pip install -r requirements.txt
The base dataset must already exist; this script never creates or replaces tables.
"""

import os
import random
import uuid
from datetime import datetime, timedelta
from pathlib import Path

import psycopg2
from dotenv import load_dotenv


load_dotenv(Path(__file__).resolve().with_name(".env"))


DAILY_TRANSACTION_COUNT = 100
DAILY_LOAN_PAYMENT_COUNT = 20


def main():
	rng = random.Random()
	today = datetime.now()

	required_env = (
		"DB_HOST",
		"DB_PORT",
		"DB_NAME",
		"DB_USER",
		"DB_PASSWORD",
	)
	missing_env = [name for name in required_env if not os.getenv(name)]
	if missing_env:
		raise RuntimeError(
			"Missing required database environment variables: "
			+ ", ".join(missing_env)
		)

	try:
		db_config = {
			"host": os.environ["DB_HOST"],
			"port": int(os.environ["DB_PORT"]),
			"dbname": os.environ["DB_NAME"],
			"user": os.environ["DB_USER"],
			"password": os.environ["DB_PASSWORD"],
			"sslmode": os.getenv("DB_SSLMODE", "prefer"),
		}
	except ValueError as error:
		raise RuntimeError("DB_PORT must be a valid integer.") from error

	with psycopg2.connect(**db_config) as connection:
		with connection.cursor() as cursor:
			cursor.execute(
				"SELECT to_regclass('bfsi_practice.accounts'), "
				"to_regclass('bfsi_practice.transactions'), "
				"to_regclass('bfsi_practice.loans'), "
				"to_regclass('bfsi_practice.loan_payments')"
			)
			if any(table is None for table in cursor.fetchone()):
				raise RuntimeError(
					"Required bfsi_practice tables are missing. "
					"Run load_data_into_postgres.py first."
				)

			cursor.execute("SET search_path TO bfsi_practice")
			cursor.execute("SELECT pg_advisory_xact_lock(462731, 1)")

			cursor.execute(
				"SELECT a.account_id "
				"FROM accounts AS a "
				"JOIN customers AS c ON c.customer_id = a.customer_id "
				"WHERE a.status = 'Active'"
			)
			account_ids = [row[0] for row in cursor.fetchall()]
			if not account_ids:
				raise RuntimeError("No active customer accounts are available.")

			cursor.execute("SELECT channel_id FROM channels")
			channel_ids = [row[0] for row in cursor.fetchall()]
			if not channel_ids:
				raise RuntimeError("No transaction channels are available.")

			cursor.execute("SELECT merchant_id FROM merchants")
			merchant_ids = [row[0] for row in cursor.fetchall()]

			cursor.execute(
				"SELECT l.loan_id "
				"FROM loans AS l "
				"JOIN customers AS c ON c.customer_id = l.customer_id "
				"WHERE l.status = 'Active'"
			)
			active_loan_ids = [row[0] for row in cursor.fetchall()]

			cursor.execute("SELECT COALESCE(MAX(transaction_id), 0) + 1 FROM transactions")
			first_transaction_id = cursor.fetchone()[0]
			transaction_rows = []
			for transaction_id in range(
				first_transaction_id,
				first_transaction_id + DAILY_TRANSACTION_COUNT,
			):
				transaction_time = today.replace(
					hour=0, minute=0, second=0, microsecond=0
				) + timedelta(
					minutes=rng.randrange(24 * 60)
				)
				transaction_rows.append(
					(
						transaction_id,
						rng.choice(account_ids),
						transaction_time,
						rng.choice(["Credit", "Debit", "Transfer", "Fee"]),
						round(rng.uniform(10, 100_000), 2),
						rng.choice(channel_ids),
						rng.choice(merchant_ids) if merchant_ids else None,
						f"DTX{today:%Y%m%d}{uuid.uuid4().hex[:12].upper()}",
					)
				)

			cursor.executemany(
				"INSERT INTO transactions "
				"(transaction_id, account_id, transaction_time, transaction_type, "
				"amount, channel_id, merchant_id, reference_code) "
				"VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
				transaction_rows,
			)

			loan_payment_count = (
				DAILY_LOAN_PAYMENT_COUNT if active_loan_ids else 0
			)
			if loan_payment_count:
				cursor.execute(
					"SELECT COALESCE(MAX(payment_id), 0) + 1 FROM loan_payments"
				)
				first_payment_id = cursor.fetchone()[0]
				loan_payment_rows = [
					(
						first_payment_id + offset,
						rng.choice(active_loan_ids),
						today.date(),
						round(rng.uniform(1_000, 100_000), 2),
						rng.choice(["Paid", "Paid", "Pending", "Late"]),
					)
					for offset in range(loan_payment_count)
				]
				cursor.executemany(
					"INSERT INTO loan_payments "
					"(payment_id, loan_id, paid_on, amount, payment_status) "
					"VALUES (%s, %s, %s, %s, %s)",
					loan_payment_rows,
				)

	print(
		f"Added {DAILY_TRANSACTION_COUNT:,} transactions and "
		f"{loan_payment_count:,} loan payments to bfsi_practice."
	)
	print("Re-running this script appends another batch; it does not replace existing data.")


if __name__ == "__main__":
	main()