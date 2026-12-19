"""Generate fresh transactions for active customers and publish them to Event Hubs."""

import json
import os
import random
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from azure.eventhub import EventData, EventHubProducerClient
from dotenv import load_dotenv
import psycopg2


SCRIPT_DIR = Path(__file__).resolve().parent
load_dotenv(SCRIPT_DIR / ".env")
load_dotenv(SCRIPT_DIR.parent / ".env")


MAX_TRANSACTION_ID = 2_147_483_647
TRANSACTION_ID_SEQUENCE = "bfsi_practice.eventhub_transaction_id_seq"
TRANSACTION_TYPES = ("Credit", "Debit", "Transfer", "Fee")


class TransactionEventHubStream:
	"""Generate transactions matching ``bfsi_practice.transactions``."""

	def __init__(
		self,
		connection_string: str,
		eventhub_name: str,
		db_config: dict[str, Any],
	) -> None:
		if not connection_string:
			raise ValueError("An Event Hubs connection string is required.")
		if not eventhub_name:
			raise ValueError("An Event Hub name is required.")

		self._db_config = db_config
		self._rng = random.Random()
		self._producer = EventHubProducerClient.from_connection_string(
			conn_str=connection_string,
			eventhub_name=eventhub_name,
		)

	@classmethod
	def from_environment(cls) -> "TransactionEventHubStream":
		"""Create the stream from Event Hubs and PostgreSQL environment settings."""
		connection_string = os.getenv("EVENTHUB_CONNECTION_STRING")
		eventhub_name = os.getenv("EVENTHUB_NAME")
		required_env = (
			"DB_HOST",
			"DB_PORT",
			"DB_NAME",
			"DB_USER",
			"DB_PASSWORD",
		)
		missing = [name for name in required_env if not os.getenv(name)]
		if not connection_string:
			missing.insert(0, "EVENTHUB_CONNECTION_STRING")
		if not eventhub_name:
			missing.append("EVENTHUB_NAME")
		if missing:
			raise RuntimeError(
				"Missing required environment variables: "
				+ ", ".join(missing)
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

		return cls(connection_string, eventhub_name, db_config)

	def run(self, batch_size: int = 3) -> int:
		"""Generate and publish one finite batch; return the number of events sent."""
		if batch_size <= 0:
			raise ValueError("batch_size must be greater than zero.")
		transaction_ids, account_ids, channel_ids, merchant_ids = (
			self._get_current_customers_and_transaction_ids(batch_size)
		)
		run_time = datetime.now(timezone.utc).isoformat()
		transactions = [
			self._generate_transaction(
				transaction_id,
				run_time,
				account_ids,
				channel_ids,
				merchant_ids,
			)
			for transaction_id in transaction_ids
		]
		self._send_transactions(transactions)
		return len(transactions)

	def _get_current_customers_and_transaction_ids(
		self,
		batch_size: int,
	) -> tuple[list[int], list[int], list[int], list[int]]:
		with psycopg2.connect(**self._db_config) as connection:
			with connection.cursor() as cursor:
				cursor.execute(
					"SELECT to_regclass('bfsi_practice.transactions'), "
					"to_regclass('bfsi_practice.accounts'), "
					"to_regclass('bfsi_practice.customers'), "
					"to_regclass('bfsi_practice.channels'), "
					"to_regclass('bfsi_practice.merchants')"
				)
				if any(table is None for table in cursor.fetchone()):
					raise RuntimeError(
						"Required bfsi_practice tables are missing. "
						"Run load_data_into_postgres.py first."
					)

				cursor.execute("SELECT pg_advisory_xact_lock(462731, 2)")
				cursor.execute(
					f"CREATE SEQUENCE IF NOT EXISTS {TRANSACTION_ID_SEQUENCE} "
					"AS INTEGER"
				)
				cursor.execute(
					"SELECT COALESCE(MAX(transaction_id), 0) "
					"FROM bfsi_practice.transactions"
				)
				max_transaction_id = cursor.fetchone()[0]
				cursor.execute(
					f"SELECT last_value, is_called FROM {TRANSACTION_ID_SEQUENCE}"
				)
				sequence_value, sequence_is_called = cursor.fetchone()
				last_allocated_id = sequence_value if sequence_is_called else 0
				current_id_floor = max(max_transaction_id, last_allocated_id)

				if current_id_floor + batch_size > MAX_TRANSACTION_ID:
					raise RuntimeError(
						"The requested transaction ID range exceeds the INTEGER limit."
					)
				if max_transaction_id > last_allocated_id:
					cursor.execute(
						f"SELECT setval('{TRANSACTION_ID_SEQUENCE}', %s, true)",
						(max_transaction_id,),
					)

				cursor.execute(
					f"SELECT nextval('{TRANSACTION_ID_SEQUENCE}') "
					"FROM generate_series(1, %s)",
					(batch_size,),
				)
				transaction_ids = [row[0] for row in cursor.fetchall()]

				cursor.execute(
					"SELECT a.account_id "
					"FROM bfsi_practice.accounts AS a "
					"JOIN bfsi_practice.customers AS c "
					"ON c.customer_id = a.customer_id "
					"WHERE a.status = 'Active'"
				)
				account_ids = [row[0] for row in cursor.fetchall()]
				cursor.execute("SELECT channel_id FROM bfsi_practice.channels")
				channel_ids = [row[0] for row in cursor.fetchall()]
				cursor.execute("SELECT merchant_id FROM bfsi_practice.merchants")
				merchant_ids = [row[0] for row in cursor.fetchall()]

				if not account_ids:
					raise RuntimeError("No active customer accounts are available.")
				if not channel_ids:
					raise RuntimeError("No transaction channels are available.")

		return transaction_ids, account_ids, channel_ids, merchant_ids

	def _generate_transaction(
		self,
		transaction_id: int,
		run_time: str,
		account_ids: list[int],
		channel_ids: list[int],
		merchant_ids: list[int],
	) -> dict[str, Any]:
		return {
			"transaction_id": transaction_id,
			"account_id": self._rng.choice(account_ids),
			"transaction_time": run_time,
			"transaction_type": self._rng.choice(TRANSACTION_TYPES),
			"amount": round(self._rng.uniform(10, 100_000), 2),
			"channel_id": self._rng.choice(channel_ids),
			"merchant_id": (
				self._rng.choice(merchant_ids)
				if merchant_ids and self._rng.random() < 0.7
				else None
			),
			"reference_code": f"STR{uuid.uuid4().hex[:16].upper()}",
		}

	def _send_transactions(self, transactions: list[dict[str, Any]]) -> None:
		batch = self._producer.create_batch()
		batch_count = 0

		for transaction in transactions:
			event_data = EventData(json.dumps(transaction))
			try:
				batch.add(event_data)
			except ValueError:
				if batch_count == 0:
					raise
				self._producer.send_batch(batch)
				batch = self._producer.create_batch()
				batch.add(event_data)
				batch_count = 0
			batch_count += 1

		if batch_count:
			self._producer.send_batch(batch)

	def close(self) -> None:
		self._producer.close()

	def __enter__(self) -> "TransactionEventHubStream":
		return self

	def __exit__(self, exc_type, exc_value, traceback) -> None:
		self.close()


def main() -> None:
	try:
		batch_size = int(os.getenv("STREAM_BATCH_SIZE", "3"))
	except ValueError as error:
		raise RuntimeError("STREAM_BATCH_SIZE must be an integer.") from error

	with TransactionEventHubStream.from_environment() as stream:
		published_count = stream.run(batch_size)

	print(f"Published {published_count} transaction events to Azure Event Hubs.")


if __name__ == "__main__":
	main()
