"""Append one daily batch of synthetic bank activity to ``bfsi_practice``.

Install dependencies with: pip install -r requirements.txt
Creates only a daily-run tracking table; business tables are never created or replaced.
"""

import os
import random
import string
from collections import defaultdict
from datetime import datetime, time
from pathlib import Path

import psycopg2
from dotenv import load_dotenv
from faker import Faker


load_dotenv(Path(__file__).resolve().with_name(".env"))
load_dotenv(Path(__file__).resolve().parent.parent / ".env")


DAILY_BATCH_ROWS = 10_000
COUNTS = {
	"branches": 0,
	"customers": 0,
	"employees": 0,
	"products": 0,
	"accounts": 0,
	"transactions": 7_000,
	"loans": 0,
	"loan_payments": 500,
	"cards": 0,
	"card_transactions": 2_000,
	"kyc_records": 0,
	"beneficiaries": 0,
	"channels": 0,
	"merchants": 0,
	"insurance_policies": 0,
	"insurance_claims": 0,
	"complaints": 100,
	"credit_scores": 0,
	"investments": 0,
	"audit_logs": 100,
	"payment_orders": 300,
	"fixed_deposits": 0,
}
DAILY_RUNS_TABLE = "bfsi_practice.synthetic_daily_load_runs"

PRIMARY_KEYS = {
	"branches": "branch_id",
	"customers": "customer_id",
	"employees": "employee_id",
	"products": "product_id",
	"accounts": "account_id",
	"transactions": "transaction_id",
	"loans": "loan_id",
	"loan_payments": "payment_id",
	"cards": "card_id",
	"card_transactions": "card_transaction_id",
	"kyc_records": "kyc_id",
	"beneficiaries": "beneficiary_id",
	"channels": "channel_id",
	"merchants": "merchant_id",
	"insurance_policies": "policy_id",
	"insurance_claims": "claim_id",
	"complaints": "complaint_id",
	"credit_scores": "score_id",
	"investments": "investment_id",
	"audit_logs": "audit_id",
	"payment_orders": "order_id",
	"fixed_deposits": "deposit_id",
}


def load_rows(cursor, table, columns, rows):
	if not rows:
		return 0
	placeholders = ", ".join(["%s"] * len(columns))
	column_list = ", ".join(columns)
	cursor.executemany(
		f"INSERT INTO {table} ({column_list}) VALUES ({placeholders})", rows
	)
	return len(rows)


def main():
	if sum(COUNTS.values()) != DAILY_BATCH_ROWS:
		raise ValueError(
			f"Daily table counts must total exactly {DAILY_BATCH_ROWS:,}."
		)
	missing_primary_keys = sorted(set(COUNTS) - set(PRIMARY_KEYS))
	if missing_primary_keys:
		raise ValueError(
			"Missing primary key definitions for: "
			+ ", ".join(missing_primary_keys)
		)

	run_date = datetime.now().date()
	required_env = ("DB_HOST", "DB_PORT", "DB_NAME", "DB_USER", "DB_PASSWORD")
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

	fake = Faker("en_IN")
	rng = random.Random()
	states = [
		"Maharashtra", "Karnataka", "Tamil Nadu", "Delhi", "Gujarat",
		"Uttar Pradesh", "West Bengal", "Rajasthan", "Telangana", "Kerala",
		"Punjab", "Bihar", "Madhya Pradesh", "Odisha", "Assam",
	]
	cities = [
		"Mumbai", "Pune", "Bengaluru", "Chennai", "New Delhi", "Ahmedabad",
		"Hyderabad", "Kolkata", "Jaipur", "Kochi", "Lucknow", "Indore",
	]
	today = fake.date_between(start_date="-10y", end_date="today")
	rand_date = lambda: fake.date_between(start_date="-10y", end_date=today)
	rand_time = lambda: datetime.combine(
		run_date, time(rng.randrange(24), rng.randrange(60))
	)
	pan = lambda: "".join(rng.choices(string.ascii_uppercase, k=5)) + str(
		rng.randrange(10_000)
	) + rng.choice(string.ascii_uppercase)
	money = lambda low=100, high=500_000: round(rng.uniform(low, high), 2)
	state_city = lambda: (rng.choice(cities), rng.choice(states))

	with psycopg2.connect(**db_config) as connection:
		with connection.cursor() as cursor:
			cursor.execute("SELECT to_regnamespace('bfsi_practice')")
			if cursor.fetchone()[0] is None:
				raise RuntimeError(
					"Schema bfsi_practice does not exist. "
					"This append-only script will not create it."
				)

			cursor.execute(
				"SELECT table_name FROM information_schema.tables "
				"WHERE table_schema = %s AND table_type = 'BASE TABLE'",
				("bfsi_practice",),
			)
			existing_tables = {row[0] for row in cursor.fetchall()}
			missing_tables = sorted(set(COUNTS) - existing_tables)
			if missing_tables:
				raise RuntimeError(
					"Required tables are missing from bfsi_practice: "
					+ ", ".join(missing_tables)
					+ ". No tables were created."
				)

			cursor.execute("SET search_path TO bfsi_practice")
			cursor.execute("SELECT pg_advisory_xact_lock(462731, 1)")
			cursor.execute(
				f"CREATE TABLE IF NOT EXISTS {DAILY_RUNS_TABLE} ("
				"load_date DATE PRIMARY KEY, "
				"rows_inserted INTEGER NOT NULL, "
				"completed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP)"
			)
			cursor.execute(
				f"SELECT 1 FROM {DAILY_RUNS_TABLE} WHERE load_date = %s",
				(run_date,),
			)
			if cursor.fetchone() is not None:
				print(
					f"A daily batch for {run_date.isoformat()} already exists; "
					"skipping to avoid duplicates."
				)
				return

			existing_ids = {}
			first_ids = {}
			for table, primary_key in PRIMARY_KEYS.items():
				cursor.execute(
					f"SELECT {primary_key} FROM bfsi_practice.{table}"
				)
				existing_ids[table] = [row[0] for row in cursor.fetchall()]
				cursor.execute(
					f"SELECT COALESCE(MAX({primary_key}), 0) + 1 "
					f"FROM bfsi_practice.{table}"
				)
				first_ids[table] = cursor.fetchone()[0]

			new_ids = {
				table: list(
					range(first_ids[table], first_ids[table] + COUNTS[table])
				)
				for table in COUNTS
			}
			all_ids = {
				table: existing_ids[table] + new_ids[table]
				for table in COUNTS
			}

			account_customer = {}
			customer_accounts = defaultdict(list)
			cursor.execute(
				"SELECT account_id, customer_id FROM bfsi_practice.accounts"
			)
			for account_id, customer_id in cursor.fetchall():
				account_customer[account_id] = customer_id
				customer_accounts[customer_id].append(account_id)

			beneficiaries_by_customer = defaultdict(list)
			cursor.execute(
				"SELECT beneficiary_id, customer_id "
				"FROM bfsi_practice.beneficiaries"
			)
			for beneficiary_id, customer_id in cursor.fetchall():
				beneficiaries_by_customer[customer_id].append(beneficiary_id)

			required_reference_tables = (
				"customers", "accounts", "cards", "loans", "channels",
				"merchants", "employees", "beneficiaries",
			)
			empty_reference_tables = [
				table for table in required_reference_tables
				if not existing_ids[table]
			]
			if empty_reference_tables:
				raise RuntimeError(
					"Cannot generate daily banking activity because these "
					"reference tables have no rows: "
					+ ", ".join(empty_reference_tables)
					+ ". Load the base dataset first."
				)

			rows = []
			for branch_id in new_ids["branches"]:
				city, state = state_city()
				rows.append(
					(
						branch_id,
						f"{fake.city()} Branch",
						city,
						state,
						f"BFSI{rng.choice(string.ascii_uppercase)}"
						f"{rng.randrange(100000, 999999)}",
						rand_date(),
					)
				)
			inserted = {}
			inserted["branches"] = load_rows(
				cursor,
				"branches",
				["branch_id", "branch_name", "city", "state", "ifsc_code", "opened_on"],
				rows,
			)

			rows = []
			for customer_id in new_ids["customers"]:
				city, state = state_city()
				rows.append(
					(
						customer_id,
						fake.name(),
						fake.phone_number(),
						fake.email(),
						fake.date_of_birth(minimum_age=18, maximum_age=85),
						rng.choice(["Female", "Male", "Other"]),
						city,
						state,
						str(rng.randrange(100000, 999999)),
						pan(),
						datetime.combine(
							rand_date(), time(rng.randrange(24), rng.randrange(60))
						),
					)
				)
			inserted["customers"] = load_rows(
				cursor,
				"customers",
				[
					"customer_id", "full_name", "phone", "email", "date_of_birth",
					"gender", "city", "state", "pincode", "pan_number", "created_at",
				],
				rows,
			)

			inserted["employees"] = load_rows(
				cursor,
				"employees",
				["employee_id", "branch_id", "full_name", "role", "email", "hired_on"],
				[
					(
						employee_id,
						rng.choice(all_ids["branches"]),
						fake.name(),
						rng.choice(
							[
								"Teller", "Relationship Manager", "Analyst",
								"Branch Manager",
							]
						),
						fake.email(),
						rand_date(),
					)
					for employee_id in new_ids["employees"]
				],
			)

			product_types = [
				"Savings", "Current", "Salary", "Premium Savings",
				"Recurring Deposit",
			]
			inserted["products"] = load_rows(
				cursor,
				"products",
				["product_id", "product_name", "category", "annual_rate", "active"],
				[
					(
						product_id,
						f"{rng.choice(product_types)} Product {product_id}",
						rng.choice(["Deposit", "Credit"]),
						round(rng.uniform(2, 12), 2),
						True,
					)
					for product_id in new_ids["products"]
				],
			)

			channel_names = [
				"Branch", "Mobile App", "Internet Banking", "ATM",
				"UPI", "IMPS", "NEFT", "RTGS",
			]
			inserted["channels"] = load_rows(
				cursor,
				"channels",
				["channel_id", "channel_name"],
				[
					(channel_id, channel_names[index % len(channel_names)])
					for index, channel_id in enumerate(new_ids["channels"])
				],
			)

			merchant_categories = [
				"Grocery", "Fuel", "Travel", "Dining", "Healthcare",
				"Retail", "Utilities",
			]
			rows = []
			for merchant_id in new_ids["merchants"]:
				city, state = state_city()
				rows.append(
					(
						merchant_id,
						fake.company(),
						rng.choice(merchant_categories),
						city,
						state,
					)
				)
			inserted["merchants"] = load_rows(
				cursor,
				"merchants",
				["merchant_id", "merchant_name", "category", "city", "state"],
				rows,
			)

			account_rows = []
			for account_id in new_ids["accounts"]:
				customer_id = rng.choice(all_ids["customers"])
				account_customer[account_id] = customer_id
				customer_accounts[customer_id].append(account_id)
				account_rows.append(
					(
						account_id,
						customer_id,
						rng.choice(all_ids["branches"]),
						rng.choice(all_ids["products"]),
						f"91{rng.randrange(10**10, 10**11)}",
						rng.choice(["Savings", "Current", "Salary"]),
						money(0, 2_000_000),
						rng.choice(["Active", "Active", "Dormant", "Closed"]),
						rand_date(),
					)
				)
			inserted["accounts"] = load_rows(
				cursor,
				"accounts",
				[
					"account_id", "customer_id", "branch_id", "product_id",
					"account_number", "account_type", "balance", "status", "opened_on",
				],
				account_rows,
			)

			inserted["transactions"] = load_rows(
				cursor,
				"transactions",
				[
					"transaction_id", "account_id", "transaction_time",
					"transaction_type", "amount", "channel_id", "merchant_id",
					"reference_code",
				],
				[
					(
						transaction_id,
						rng.choice(all_ids["accounts"]),
						rand_time(),
						rng.choices(
							["Debit", "Credit", "Transfer", "Fee"],
							weights=[50, 30, 18, 2],
							k=1,
						)[0],
						money(10, 100_000),
						rng.choice(all_ids["channels"]),
						rng.choice(all_ids["merchants"]),
						f"TXN{fake.bothify(text='##########')}",
					)
					for transaction_id in new_ids["transactions"]
				],
			)

			loan_types = ["Home", "Personal", "Auto", "Education", "Business"]
			inserted["loans"] = load_rows(
				cursor,
				"loans",
				[
					"loan_id", "customer_id", "branch_id", "loan_type", "principal",
					"annual_rate", "tenure_months", "status", "issued_on",
				],
				[
					(
						loan_id,
						rng.choice(all_ids["customers"]),
						rng.choice(all_ids["branches"]),
						rng.choice(loan_types),
						money(50_000, 5_000_000),
						round(rng.uniform(7, 18), 2),
						rng.choice([12, 24, 36, 60, 120, 240]),
						rng.choice(["Active", "Closed", "Pending"]),
						rand_date(),
					)
					for loan_id in new_ids["loans"]
				],
			)

			inserted["loan_payments"] = load_rows(
				cursor,
				"loan_payments",
				["payment_id", "loan_id", "paid_on", "amount", "payment_status"],
				[
					(
						payment_id,
						rng.choice(all_ids["loans"]),
						run_date,
						money(1_000, 100_000),
						rng.choices(
							["Paid", "Pending", "Late"],
							weights=[90, 5, 5],
							k=1,
						)[0],
					)
					for payment_id in new_ids["loan_payments"]
				],
			)

			card_rows = []
			for card_id in new_ids["cards"]:
				account_id = rng.choice(all_ids["accounts"])
				customer_id = account_customer[account_id]
				card_rows.append(
					(
						card_id,
						customer_id,
						account_id,
						f"FAKE{card_id:04d}{rng.randrange(10**8):08d}",
						rng.choice(["Debit", "Credit"]),
						rng.choice(["Visa", "Mastercard", "RuPay"]),
						rng.choice(["Active", "Blocked", "Expired"]),
						rand_date(),
					)
				)
			inserted["cards"] = load_rows(
				cursor,
				"cards",
				[
					"card_id", "customer_id", "account_id", "card_token",
					"card_type", "network", "status", "issued_on",
				],
				card_rows,
			)

			inserted["card_transactions"] = load_rows(
				cursor,
				"card_transactions",
				[
					"card_transaction_id", "card_id", "merchant_id",
					"transaction_time", "amount", "transaction_status",
				],
				[
					(
						card_transaction_id,
						rng.choice(all_ids["cards"]),
						rng.choice(all_ids["merchants"]),
						rand_time(),
						money(50, 50_000),
						rng.choices(
							["Approved", "Declined", "Reversed"],
							weights=[94, 5, 1],
							k=1,
						)[0],
					)
					for card_transaction_id in new_ids["card_transactions"]
				],
			)

			inserted["kyc_records"] = load_rows(
				cursor,
				"kyc_records",
				[
					"kyc_id", "customer_id", "document_type", "document_reference",
					"verification_status", "verified_on",
				],
				[
					(
						kyc_id,
						rng.choice(all_ids["customers"]),
						rng.choice(
							["PAN", "Aadhaar (synthetic)", "Passport", "Voter ID"]
						),
						f"DOC{kyc_id:08d}",
						rng.choice(["Verified", "Pending", "Needs Review"]),
						rand_date(),
					)
					for kyc_id in new_ids["kyc_records"]
				],
			)

			beneficiary_rows = []
			for beneficiary_id in new_ids["beneficiaries"]:
				customer_id = rng.choice(list(customer_accounts))
				beneficiaries_by_customer[customer_id].append(beneficiary_id)
				beneficiary_rows.append(
					(
						beneficiary_id,
						customer_id,
						fake.name(),
						f"{fake.company()} Bank",
						f"FAKE{beneficiary_id:010d}",
						f"BFSI{rng.choice(string.ascii_uppercase)}"
						f"{rng.randrange(100000, 999999)}",
						rand_date(),
					)
				)
			inserted["beneficiaries"] = load_rows(
				cursor,
				"beneficiaries",
				[
					"beneficiary_id", "customer_id", "beneficiary_name", "bank_name",
					"account_token", "ifsc_code", "added_on",
				],
				beneficiary_rows,
			)

			policy_types = ["Health", "Life", "Motor", "Travel", "Property"]
			inserted["insurance_policies"] = load_rows(
				cursor,
				"insurance_policies",
				[
					"policy_id", "customer_id", "policy_type", "premium",
					"sum_insured", "status", "start_date",
				],
				[
					(
						policy_id,
						rng.choice(all_ids["customers"]),
						rng.choice(policy_types),
						money(1_000, 100_000),
						money(100_000, 10_000_000),
						rng.choice(["Active", "Lapsed", "Matured"]),
						rand_date(),
					)
					for policy_id in new_ids["insurance_policies"]
				],
			)

			inserted["insurance_claims"] = load_rows(
				cursor,
				"insurance_claims",
				[
					"claim_id", "policy_id", "claim_amount", "claim_status", "filed_on",
				],
				[
					(
						claim_id,
						rng.choice(all_ids["insurance_policies"]),
						money(5_000, 500_000),
						rng.choice(
							["Submitted", "Approved", "Rejected", "Under Review"]
						),
						rand_date(),
					)
					for claim_id in new_ids["insurance_claims"]
				],
			)

			complaint_subjects = [
				"Card issue", "Failed transfer", "Account statement",
				"Loan query", "KYC update", "Unauthorized transaction",
			]
			complaint_rows = []
			for complaint_id in new_ids["complaints"]:
				account_id = rng.choice(all_ids["accounts"])
				complaint_rows.append(
					(
						complaint_id,
						account_customer[account_id],
						account_id,
						rng.choice(complaint_subjects),
						rng.choice(["Low", "Medium", "High"]),
						rng.choice(["Open", "In Progress", "Resolved"]),
						rand_time(),
					)
				)
			inserted["complaints"] = load_rows(
				cursor,
				"complaints",
				[
					"complaint_id", "customer_id", "account_id", "subject",
					"priority", "status", "opened_at",
				],
				complaint_rows,
			)

			inserted["credit_scores"] = load_rows(
				cursor,
				"credit_scores",
				["score_id", "customer_id", "score", "provider", "scored_on"],
				[
					(
						score_id,
						rng.choice(all_ids["customers"]),
						rng.randint(300, 900),
						rng.choice(
							[
								"Practice Credit Bureau A",
								"Practice Credit Bureau B",
								"Practice Credit Bureau C",
							]
						),
						rand_date(),
					)
					for score_id in new_ids["credit_scores"]
				],
			)

			inserted["investments"] = load_rows(
				cursor,
				"investments",
				[
					"investment_id", "customer_id", "investment_type", "amount",
					"risk_profile", "invested_on",
				],
				[
					(
						investment_id,
						rng.choice(all_ids["customers"]),
						rng.choice(
							[
								"Mutual Fund", "Government Bond", "ETF", "Equity", "Gold",
							]
						),
						money(1_000, 2_000_000),
						rng.choice(["Conservative", "Moderate", "Aggressive"]),
						rand_date(),
					)
					for investment_id in new_ids["investments"]
				],
			)

			inserted["audit_logs"] = load_rows(
				cursor,
				"audit_logs",
				[
					"audit_id", "employee_id", "action", "entity_type",
					"entity_id", "logged_at",
				],
				[
					(
						audit_id,
						rng.choice(all_ids["employees"]),
						rng.choice(["CREATE", "UPDATE", "VIEW", "APPROVE"]),
						rng.choice(["Customer", "Account", "Loan", "Payment"]),
						rng.choice(all_ids["customers"]),
						rand_time(),
					)
					for audit_id in new_ids["audit_logs"]
				],
			)

			customers_with_accounts_and_beneficiaries = [
				customer_id
				for customer_id in beneficiaries_by_customer
				if customer_accounts.get(customer_id)
			]
			if COUNTS["payment_orders"] and not customers_with_accounts_and_beneficiaries:
				raise RuntimeError(
					"Cannot generate payment orders: no customer has both an "
					"account and a beneficiary."
				)

			order_rows = []
			for order_id in new_ids["payment_orders"]:
				customer_id = rng.choice(
					customers_with_accounts_and_beneficiaries
				)
				account_id = rng.choice(customer_accounts[customer_id])
				beneficiary_id = rng.choice(
					beneficiaries_by_customer[customer_id]
				)
				order_rows.append(
					(
						order_id,
						customer_id,
						account_id,
						beneficiary_id,
						money(100, 250_000),
						rng.choice(["UPI", "IMPS", "NEFT", "RTGS"]),
						rng.choice(["Created", "Processing", "Completed", "Failed"]),
						rand_time(),
					)
				)
			inserted["payment_orders"] = load_rows(
				cursor,
				"payment_orders",
				[
					"order_id", "customer_id", "account_id", "beneficiary_id",
					"amount", "payment_rail", "order_status", "created_at",
				],
				order_rows,
			)

			deposit_rows = []
			for deposit_id in new_ids["fixed_deposits"]:
				account_id = rng.choice(all_ids["accounts"])
				deposit_rows.append(
					(
						deposit_id,
						account_customer[account_id],
						account_id,
						money(10_000, 2_000_000),
						round(rng.uniform(5, 9), 2),
						rng.choice([6, 12, 24, 36, 60]),
						rand_date(),
						rng.choice(["Active", "Matured", "Prematurely Closed"]),
					)
				)
			inserted["fixed_deposits"] = load_rows(
				cursor,
				"fixed_deposits",
				[
					"deposit_id", "customer_id", "account_id", "principal",
					"annual_rate", "term_months", "maturity_date", "status",
				],
				deposit_rows,
			)

			if inserted != COUNTS:
				raise RuntimeError(
					f"Expected to append configured rows to every table; got {inserted}."
				)

			total_rows = sum(inserted.values())
			if total_rows != DAILY_BATCH_ROWS:
				raise RuntimeError(
					f"Expected to append {DAILY_BATCH_ROWS:,} daily rows; "
					f"got {total_rows:,}."
				)
			cursor.execute(
				f"INSERT INTO {DAILY_RUNS_TABLE} (load_date, rows_inserted) "
				"VALUES (%s, %s)",
				(run_date, total_rows),
			)

	print(
		f"Appended {total_rows:,} rows for {run_date.isoformat()}: "
		f"{inserted['transactions']:,} transactions, "
		f"{inserted['card_transactions']:,} card transactions, "
		f"{inserted['loan_payments']:,} loan payments, "
		f"{inserted['payment_orders']:,} payment orders, "
		f"{inserted['complaints']:,} complaints, and "
		f"{inserted['audit_logs']:,} audit events."
	)
	print(
		"Only the daily-run tracking table is created if needed; "
		"no business table is created, replaced, or deleted."
	)


if __name__ == "__main__":
	main()
