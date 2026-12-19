"""Generate and load 50,000 rows per table in an Indian BFSI practice dataset.

Install dependencies with: pip install -r requirements.txt
Each run replaces only the dedicated ``bfsi_practice`` schema.
"""

import os
import random
import string
from datetime import datetime, time
from pathlib import Path

import psycopg2
from faker import Faker
from dotenv import load_dotenv


load_dotenv(Path(__file__).resolve().with_name(".env"))
load_dotenv(Path(__file__).resolve().parent.parent / ".env")


ROWS_PER_TABLE = 50_000
COUNTS = {
	"branches": ROWS_PER_TABLE,
	"customers": ROWS_PER_TABLE,
	"employees": ROWS_PER_TABLE,
	"products": ROWS_PER_TABLE,
	"accounts": ROWS_PER_TABLE,
	"transactions": ROWS_PER_TABLE,
	"loans": ROWS_PER_TABLE,
	"loan_payments": ROWS_PER_TABLE,
	"cards": ROWS_PER_TABLE,
	"card_transactions": ROWS_PER_TABLE,
	"kyc_records": ROWS_PER_TABLE,
	"beneficiaries": ROWS_PER_TABLE,
	"channels": ROWS_PER_TABLE,
	"merchants": ROWS_PER_TABLE,
	"insurance_policies": ROWS_PER_TABLE,
	"insurance_claims": ROWS_PER_TABLE,
	"complaints": ROWS_PER_TABLE,
	"credit_scores": ROWS_PER_TABLE,
	"investments": ROWS_PER_TABLE,
	"audit_logs": ROWS_PER_TABLE,
	"payment_orders": ROWS_PER_TABLE,
	"fixed_deposits": ROWS_PER_TABLE,
}
TOTAL_ROWS = sum(COUNTS.values())

DDL = [
	"CREATE TABLE branches (branch_id INTEGER PRIMARY KEY, branch_name TEXT, city TEXT, state TEXT, ifsc_code TEXT, opened_on DATE)",
	"CREATE TABLE customers (customer_id INTEGER PRIMARY KEY, full_name TEXT, phone TEXT, email TEXT, date_of_birth DATE, gender TEXT, city TEXT, state TEXT, pincode TEXT, pan_number TEXT, created_at TIMESTAMP)",
	"CREATE TABLE employees (employee_id INTEGER PRIMARY KEY, branch_id INTEGER REFERENCES branches, full_name TEXT, role TEXT, email TEXT, hired_on DATE)",
	"CREATE TABLE products (product_id INTEGER PRIMARY KEY, product_name TEXT, category TEXT, annual_rate NUMERIC(5,2), active BOOLEAN)",
	"CREATE TABLE channels (channel_id INTEGER PRIMARY KEY, channel_name TEXT)",
	"CREATE TABLE merchants (merchant_id INTEGER PRIMARY KEY, merchant_name TEXT, category TEXT, city TEXT, state TEXT)",
	"CREATE TABLE accounts (account_id INTEGER PRIMARY KEY, customer_id INTEGER REFERENCES customers, branch_id INTEGER REFERENCES branches, product_id INTEGER REFERENCES products, account_number TEXT, account_type TEXT, balance NUMERIC(14,2), status TEXT, opened_on DATE)",
	"CREATE TABLE transactions (transaction_id INTEGER PRIMARY KEY, account_id INTEGER REFERENCES accounts, transaction_time TIMESTAMP, transaction_type TEXT, amount NUMERIC(14,2), channel_id INTEGER REFERENCES channels, merchant_id INTEGER REFERENCES merchants, reference_code TEXT)",
	"CREATE TABLE loans (loan_id INTEGER PRIMARY KEY, customer_id INTEGER REFERENCES customers, branch_id INTEGER REFERENCES branches, loan_type TEXT, principal NUMERIC(14,2), annual_rate NUMERIC(5,2), tenure_months INTEGER, status TEXT, issued_on DATE)",
	"CREATE TABLE loan_payments (payment_id INTEGER PRIMARY KEY, loan_id INTEGER REFERENCES loans, paid_on DATE, amount NUMERIC(14,2), payment_status TEXT)",
	"CREATE TABLE cards (card_id INTEGER PRIMARY KEY, customer_id INTEGER REFERENCES customers, account_id INTEGER REFERENCES accounts, card_token TEXT, card_type TEXT, network TEXT, status TEXT, issued_on DATE)",
	"CREATE TABLE card_transactions (card_transaction_id INTEGER PRIMARY KEY, card_id INTEGER REFERENCES cards, merchant_id INTEGER REFERENCES merchants, transaction_time TIMESTAMP, amount NUMERIC(12,2), transaction_status TEXT)",
	"CREATE TABLE kyc_records (kyc_id INTEGER PRIMARY KEY, customer_id INTEGER REFERENCES customers, document_type TEXT, document_reference TEXT, verification_status TEXT, verified_on DATE)",
	"CREATE TABLE beneficiaries (beneficiary_id INTEGER PRIMARY KEY, customer_id INTEGER REFERENCES customers, beneficiary_name TEXT, bank_name TEXT, account_token TEXT, ifsc_code TEXT, added_on DATE)",
	"CREATE TABLE insurance_policies (policy_id INTEGER PRIMARY KEY, customer_id INTEGER REFERENCES customers, policy_type TEXT, premium NUMERIC(12,2), sum_insured NUMERIC(14,2), status TEXT, start_date DATE)",
	"CREATE TABLE insurance_claims (claim_id INTEGER PRIMARY KEY, policy_id INTEGER REFERENCES insurance_policies, claim_amount NUMERIC(14,2), claim_status TEXT, filed_on DATE)",
	"CREATE TABLE complaints (complaint_id INTEGER PRIMARY KEY, customer_id INTEGER REFERENCES customers, account_id INTEGER REFERENCES accounts, subject TEXT, priority TEXT, status TEXT, opened_at TIMESTAMP)",
	"CREATE TABLE credit_scores (score_id INTEGER PRIMARY KEY, customer_id INTEGER REFERENCES customers, score INTEGER, provider TEXT, scored_on DATE)",
	"CREATE TABLE investments (investment_id INTEGER PRIMARY KEY, customer_id INTEGER REFERENCES customers, investment_type TEXT, amount NUMERIC(14,2), risk_profile TEXT, invested_on DATE)",
	"CREATE TABLE audit_logs (audit_id INTEGER PRIMARY KEY, employee_id INTEGER REFERENCES employees, action TEXT, entity_type TEXT, entity_id INTEGER, logged_at TIMESTAMP)",
	"CREATE TABLE payment_orders (order_id INTEGER PRIMARY KEY, customer_id INTEGER REFERENCES customers, account_id INTEGER REFERENCES accounts, beneficiary_id INTEGER REFERENCES beneficiaries, amount NUMERIC(14,2), payment_rail TEXT, order_status TEXT, created_at TIMESTAMP)",
	"CREATE TABLE fixed_deposits (deposit_id INTEGER PRIMARY KEY, customer_id INTEGER REFERENCES customers, account_id INTEGER REFERENCES accounts, principal NUMERIC(14,2), annual_rate NUMERIC(5,2), term_months INTEGER, maturity_date DATE, status TEXT)",
]


def load_rows(cursor, table, columns, rows):
	placeholders = ", ".join(["%s"] * len(columns))
	column_list = ", ".join(columns)
	cursor.executemany(
		f"INSERT INTO {table} ({column_list}) VALUES ({placeholders})", rows
	)


def main():
	if any(count != ROWS_PER_TABLE for count in COUNTS.values()):
		raise ValueError(
			f"Every table must be configured for exactly {ROWS_PER_TABLE:,} rows."
		)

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
	rand_time = lambda: datetime.combine(rand_date(), time(rng.randrange(24), rng.randrange(60)))
	pan = lambda: "".join(rng.choices(string.ascii_uppercase, k=5)) + str(rng.randrange(10_000)) + rng.choice(string.ascii_uppercase)
	money = lambda low=100, high=500_000: round(rng.uniform(low, high), 2)
	state_city = lambda: (rng.choice(cities), rng.choice(states))

	db_config = {
		"host": os.getenv("DB_HOST", "localhost"),
		"port": int(os.getenv("DB_PORT", "5432")),
		"dbname": os.getenv("DB_NAME", "postgres"),
		"user": os.getenv("DB_USER", "postgres"),
		"password": os.getenv("DB_PASSWORD", "admin"),
		"sslmode": os.getenv("DB_SSLMODE", "prefer"),
	}

	with psycopg2.connect(**db_config) as connection:
		with connection.cursor() as cursor:
			cursor.execute("DROP SCHEMA IF EXISTS bfsi_practice CASCADE")
			cursor.execute("CREATE SCHEMA bfsi_practice")
			cursor.execute("SET search_path TO bfsi_practice")
			for statement in DDL:
				cursor.execute(statement)

			load_rows(cursor, "branches", ["branch_id", "branch_name", "city", "state", "ifsc_code", "opened_on"], [
				(i, f"{fake.city()} Branch", *state_city(), f"BFSI{rng.choice(string.ascii_uppercase)}{rng.randrange(100000, 999999)}", rand_date())
				for i in range(1, COUNTS["branches"] + 1)
			])
			load_rows(cursor, "customers", ["customer_id", "full_name", "phone", "email", "date_of_birth", "gender", "city", "state", "pincode", "pan_number", "created_at"], [
				(i, fake.name(), fake.phone_number(), fake.email(), fake.date_of_birth(minimum_age=18, maximum_age=85), rng.choice(["Female", "Male", "Other"]), *state_city(), str(rng.randrange(100000, 999999)), pan(), datetime.combine(rand_date(), time(rng.randrange(24), rng.randrange(60))))
				for i in range(1, COUNTS["customers"] + 1)
			])
			load_rows(cursor, "employees", ["employee_id", "branch_id", "full_name", "role", "email", "hired_on"], [
				(i, rng.randint(1, COUNTS["branches"]), fake.name(), rng.choice(["Teller", "Relationship Manager", "Analyst", "Branch Manager"]), fake.email(), rand_date())
				for i in range(1, COUNTS["employees"] + 1)
			])
			product_types = ["Savings", "Current", "Salary", "Premium Savings", "Recurring Deposit"]
			load_rows(cursor, "products", ["product_id", "product_name", "category", "annual_rate", "active"], [
				(i, f"{rng.choice(product_types)} Product {i:02d}", rng.choice(["Deposit", "Credit"]), round(rng.uniform(2, 12), 2), True)
				for i in range(1, COUNTS["products"] + 1)
			])
			channel_names = ["Branch", "Mobile App", "Internet Banking", "ATM", "UPI", "IMPS", "NEFT", "RTGS"]
			load_rows(cursor, "channels", ["channel_id", "channel_name"], [
				(
					i,
					channel_names[i - 1]
					if i <= len(channel_names)
					else f"{channel_names[(i - 1) % len(channel_names)]} {i}",
				)
				for i in range(1, COUNTS["channels"] + 1)
			])
			merchant_categories = ["Grocery", "Fuel", "Travel", "Dining", "Healthcare", "Retail", "Utilities"]
			load_rows(cursor, "merchants", ["merchant_id", "merchant_name", "category", "city", "state"], [
				(i, fake.company(), rng.choice(merchant_categories), *state_city())
				for i in range(1, COUNTS["merchants"] + 1)
			])

			account_customer = {}
			customer_accounts = {i: [] for i in range(1, COUNTS["customers"] + 1)}
			accounts = []
			for i in range(1, COUNTS["accounts"] + 1):
				customer_id = rng.randint(1, COUNTS["customers"])
				account_customer[i] = customer_id
				customer_accounts[customer_id].append(i)
				accounts.append((i, customer_id, rng.randint(1, COUNTS["branches"]), rng.randint(1, COUNTS["products"]), f"91{rng.randrange(10**10, 10**11)}", rng.choice(["Savings", "Current", "Salary"]), money(0, 2_000_000), rng.choice(["Active", "Active", "Dormant", "Closed"]), rand_date()))
			load_rows(cursor, "accounts", ["account_id", "customer_id", "branch_id", "product_id", "account_number", "account_type", "balance", "status", "opened_on"], accounts)

			load_rows(cursor, "transactions", ["transaction_id", "account_id", "transaction_time", "transaction_type", "amount", "channel_id", "merchant_id", "reference_code"], [
				(i, rng.randint(1, COUNTS["accounts"]), rand_time(), rng.choice(["Credit", "Debit", "Transfer", "Fee"]), money(10, 100_000), rng.randint(1, COUNTS["channels"]), rng.randint(1, COUNTS["merchants"]) if rng.random() < 0.7 else None, f"TXN{fake.bothify(text='##########')}")
				for i in range(1, COUNTS["transactions"] + 1)
			])
			loan_types = ["Home", "Personal", "Auto", "Education", "Business"]
			load_rows(cursor, "loans", ["loan_id", "customer_id", "branch_id", "loan_type", "principal", "annual_rate", "tenure_months", "status", "issued_on"], [
				(i, rng.randint(1, COUNTS["customers"]), rng.randint(1, COUNTS["branches"]), rng.choice(loan_types), money(50_000, 5_000_000), round(rng.uniform(7, 18), 2), rng.choice([12, 24, 36, 60, 120, 240]), rng.choice(["Active", "Closed", "Pending"]), rand_date())
				for i in range(1, COUNTS["loans"] + 1)
			])
			load_rows(cursor, "loan_payments", ["payment_id", "loan_id", "paid_on", "amount", "payment_status"], [
				(i, rng.randint(1, COUNTS["loans"]), rand_date(), money(1_000, 100_000), rng.choice(["Paid", "Paid", "Pending", "Late"]))
				for i in range(1, COUNTS["loan_payments"] + 1)
			])

			cards = []
			card_customer = {}
			for i in range(1, COUNTS["cards"] + 1):
				account_id = rng.randint(1, COUNTS["accounts"])
				card_customer[i] = account_customer[account_id]
				cards.append((i, account_customer[account_id], account_id, f"FAKE{i:04d}{rng.randrange(10**8):08d}", rng.choice(["Debit", "Credit"]), rng.choice(["Visa", "Mastercard", "RuPay"]), rng.choice(["Active", "Blocked", "Expired"]), rand_date()))
			load_rows(cursor, "cards", ["card_id", "customer_id", "account_id", "card_token", "card_type", "network", "status", "issued_on"], cards)
			load_rows(cursor, "card_transactions", ["card_transaction_id", "card_id", "merchant_id", "transaction_time", "amount", "transaction_status"], [
				(i, rng.randint(1, COUNTS["cards"]), rng.randint(1, COUNTS["merchants"]), rand_time(), money(50, 50_000), rng.choice(["Approved", "Declined", "Reversed"]))
				for i in range(1, COUNTS["card_transactions"] + 1)
			])
			load_rows(cursor, "kyc_records", ["kyc_id", "customer_id", "document_type", "document_reference", "verification_status", "verified_on"], [
				(i, i, rng.choice(["PAN", "Aadhaar (synthetic)", "Passport", "Voter ID"]), f"DOC{i:08d}", rng.choice(["Verified", "Pending", "Needs Review"]), rand_date())
				for i in range(1, COUNTS["kyc_records"] + 1)
			])

			beneficiary_customer = {}
			for i in range(1, COUNTS["beneficiaries"] + 1):
				beneficiary_customer[i] = rng.randint(1, COUNTS["customers"])
			load_rows(cursor, "beneficiaries", ["beneficiary_id", "customer_id", "beneficiary_name", "bank_name", "account_token", "ifsc_code", "added_on"], [
				(i, beneficiary_customer[i], fake.name(), fake.company() + " Bank", f"FAKE{i:010d}", f"BFSI{rng.choice(string.ascii_uppercase)}{rng.randrange(100000, 999999)}", rand_date())
				for i in range(1, COUNTS["beneficiaries"] + 1)
			])
			policy_types = ["Health", "Life", "Motor", "Travel", "Property"]
			load_rows(cursor, "insurance_policies", ["policy_id", "customer_id", "policy_type", "premium", "sum_insured", "status", "start_date"], [
				(i, rng.randint(1, COUNTS["customers"]), rng.choice(policy_types), money(1_000, 100_000), money(100_000, 10_000_000), rng.choice(["Active", "Lapsed", "Matured"]), rand_date())
				for i in range(1, COUNTS["insurance_policies"] + 1)
			])
			load_rows(cursor, "insurance_claims", ["claim_id", "policy_id", "claim_amount", "claim_status", "filed_on"], [
				(i, rng.randint(1, COUNTS["insurance_policies"]), money(5_000, 500_000), rng.choice(["Submitted", "Approved", "Rejected", "Under Review"]), rand_date())
				for i in range(1, COUNTS["insurance_claims"] + 1)
			])
			complaint_subjects = ["Card issue", "Failed transfer", "Account statement", "Loan query", "KYC update", "Unauthorized transaction"]
			load_rows(cursor, "complaints", ["complaint_id", "customer_id", "account_id", "subject", "priority", "status", "opened_at"], [
				(i, customer_id, rng.choice(customer_accounts[customer_id]) if customer_accounts[customer_id] else None, rng.choice(complaint_subjects), rng.choice(["Low", "Medium", "High"]), rng.choice(["Open", "In Progress", "Resolved"]), rand_time())
				for i, customer_id in ((i, rng.randint(1, COUNTS["customers"])) for i in range(1, COUNTS["complaints"] + 1))
			])
			load_rows(cursor, "credit_scores", ["score_id", "customer_id", "score", "provider", "scored_on"], [
				(i, i, rng.randint(300, 900), rng.choice(["Practice Credit Bureau A", "Practice Credit Bureau B", "Practice Credit Bureau C"]), rand_date())
				for i in range(1, COUNTS["credit_scores"] + 1)
			])
			load_rows(cursor, "investments", ["investment_id", "customer_id", "investment_type", "amount", "risk_profile", "invested_on"], [
				(i, rng.randint(1, COUNTS["customers"]), rng.choice(["Mutual Fund", "Government Bond", "ETF", "Equity", "Gold"]), money(1_000, 2_000_000), rng.choice(["Conservative", "Moderate", "Aggressive"]), rand_date())
				for i in range(1, COUNTS["investments"] + 1)
			])
			load_rows(cursor, "audit_logs", ["audit_id", "employee_id", "action", "entity_type", "entity_id", "logged_at"], [
				(i, rng.randint(1, COUNTS["employees"]), rng.choice(["CREATE", "UPDATE", "VIEW", "APPROVE"]), rng.choice(["Customer", "Account", "Loan", "Payment"]), rng.randint(1, 10_000), rand_time())
				for i in range(1, COUNTS["audit_logs"] + 1)
			])

			beneficiaries_by_customer = {}
			for beneficiary_id, customer_id in beneficiary_customer.items():
				beneficiaries_by_customer.setdefault(customer_id, []).append(beneficiary_id)
			orders = []
			for i in range(1, COUNTS["payment_orders"] + 1):
				customer_id = rng.randint(1, COUNTS["customers"])
				account_id = rng.choice(customer_accounts[customer_id]) if customer_accounts[customer_id] else None
				beneficiary_ids = beneficiaries_by_customer.get(customer_id, [])
				beneficiary_id = rng.choice(beneficiary_ids) if beneficiary_ids else rng.randint(1, COUNTS["beneficiaries"])
				orders.append((i, customer_id, account_id, beneficiary_id, money(100, 250_000), rng.choice(["UPI", "IMPS", "NEFT", "RTGS"]), rng.choice(["Created", "Processing", "Completed", "Failed"]), rand_time()))
			load_rows(cursor, "payment_orders", ["order_id", "customer_id", "account_id", "beneficiary_id", "amount", "payment_rail", "order_status", "created_at"], orders)
			deposits = []
			for i in range(1, COUNTS["fixed_deposits"] + 1):
				account_id = rng.randint(1, COUNTS["accounts"])
				deposits.append((i, account_customer[account_id], account_id, money(10_000, 2_000_000), round(rng.uniform(5, 9), 2), rng.choice([6, 12, 24, 36, 60]), rand_date(), rng.choice(["Active", "Matured", "Prematurely Closed"])))
			load_rows(cursor, "fixed_deposits", ["deposit_id", "customer_id", "account_id", "principal", "annual_rate", "term_months", "maturity_date", "status"], deposits)

			cursor.execute("SELECT table_name FROM information_schema.tables WHERE table_schema = 'bfsi_practice'")
			tables = [row[0] for row in cursor.fetchall()]
			table_counts = {}
			for table in tables:
				cursor.execute(f"SELECT COUNT(*) FROM bfsi_practice.{table}")
				table_counts[table] = cursor.fetchone()[0]
			if len(tables) != len(COUNTS) or any(
				table_counts.get(table) != ROWS_PER_TABLE for table in COUNTS
			):
				raise RuntimeError(
					f"Expected {len(COUNTS)} tables with {ROWS_PER_TABLE:,} rows each; "
					f"got counts: {table_counts}."
				)

	print(
		f"Loaded {ROWS_PER_TABLE:,} synthetic rows in each of {len(COUNTS)} "
		f"tables ({TOTAL_ROWS:,} total) in schema bfsi_practice."
	)
	print("Configure DB_HOST, DB_PORT, DB_NAME, DB_USER, and DB_PASSWORD environment variables to change the connection.")


if __name__ == "__main__":
	main()
