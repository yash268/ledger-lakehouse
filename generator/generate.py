"""
Synthetic core-banking workload for the CDC pipeline.

Writes realistic activity into the Postgres ledger:
  new customers/accounts, deposits, withdrawals, two-leg transfers, fees,
  reversals, account freezes/closures and customer profile changes.

Every money movement updates accounts.balance_cents in the SAME database
transaction as its ledger row, so the source is always internally consistent.
A configurable share of events is "late": its event_time is backdated, so
downstream processing has to deal with out-of-order data.

Usage:
  python generate.py --rate 5                 # ~5 events/sec, forever
  python generate.py --rate 50 --max-events 10000
  python generate.py --late-ratio 0.3         # lots of late events
"""

from __future__ import annotations

import argparse
import logging
import math
import os
import random
import signal
import sys
import time
import uuid
from collections import Counter
from datetime import datetime, timedelta, timezone

import psycopg
from faker import Faker

log = logging.getLogger("generator")

PROVINCES = ["ON", "QC", "BC", "AB", "MB", "SK", "NS", "NB", "NL", "PE"]
PROVINCE_WEIGHTS = [39, 22, 14, 12, 4, 3, 3, 2, 1, 0.5]  # roughly population-shaped
MERCHANTS = [
    "Grocery Mart", "Corner Coffee", "City Transit", "Hydro Utility", "Phone Co",
    "Gas Station", "Pharmacy Plus", "Online Store", "Cinema", "Hardware Depot",
    "Pizza Place", "Bookshop", "Gym Membership", "Streaming Service", "Airline",
]

# Relative frequency of each event type.
EVENT_WEIGHTS = {
    "deposit": 25,
    "withdrawal": 30,
    "transfer": 20,
    "new_customer": 7,
    "customer_update": 7,
    "fee": 5,
    "reversal": 3,
    "account_status": 3,
}


class NoOp(Exception):
    """Raised when an event can't happen right now (e.g. no eligible account)."""


class Ledger:
    def __init__(self, conn: psycopg.Connection, rng: random.Random, fake: Faker, late_ratio: float):
        self.conn = conn
        self.rng = rng
        self.fake = fake
        self.late_ratio = late_ratio

    # ------------------------------------------------------------ helpers
    def event_time(self) -> datetime:
        now = datetime.now(timezone.utc)
        if self.rng.random() < self.late_ratio:
            # Late arrival: happened between 1 minute and 6 hours ago.
            return now - timedelta(seconds=self.rng.randint(60, 6 * 3600))
        return now

    def amount(self, mu: float, sigma: float, low: int, high: int) -> int:
        """Log-normal amount in cents: many small payments, a few big ones."""
        return max(low, min(high, int(self.rng.lognormvariate(mu, sigma))))

    def random_account(self, cur, min_balance: int = 0, exclude: int | None = None) -> int:
        cur.execute(
            """
            SELECT account_id FROM accounts
            WHERE status = 'OPEN' AND balance_cents >= %s AND account_id <> %s
            ORDER BY random() LIMIT 1
            """,
            (min_balance, exclude if exclude is not None else -1),
        )
        row = cur.fetchone()
        if row is None:
            raise NoOp("no eligible account")
        return row[0]

    def lock_open_account(self, cur, account_id: int) -> int:
        """Lock the row and return its balance; NoOp if it's no longer OPEN."""
        cur.execute(
            "SELECT balance_cents, status FROM accounts WHERE account_id = %s FOR UPDATE",
            (account_id,),
        )
        balance, status = cur.fetchone()
        if status != "OPEN":
            raise NoOp("account not open")
        return balance

    def post(self, cur, account_id: int, txn_type: str, amount_cents: int, *,
             merchant: str | None = None, transfer_group: uuid.UUID | None = None,
             reversal_of: uuid.UUID | None = None, event_time: datetime | None = None) -> uuid.UUID:
        """Write one ledger row and move the balance, atomically (caller holds the txn)."""
        txn_id = uuid.uuid4()
        cur.execute(
            """
            INSERT INTO transactions
                (txn_id, account_id, txn_type, amount_cents, merchant,
                 transfer_group, reversal_of, event_time)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (txn_id, account_id, txn_type, amount_cents, merchant,
             transfer_group, reversal_of, event_time or self.event_time()),
        )
        cur.execute(
            """
            UPDATE accounts
            SET balance_cents = balance_cents + %s, updated_at = clock_timestamp()
            WHERE account_id = %s
            """,
            (amount_cents, account_id),
        )
        return txn_id

    # ------------------------------------------------------------- events
    def new_customer(self, cur) -> None:
        cur.execute(
            """
            INSERT INTO customers (full_name, email, province)
            VALUES (%s, %s, %s) RETURNING customer_id
            """,
            (self.fake.name(), self.fake.unique.email(),
             self.rng.choices(PROVINCES, PROVINCE_WEIGHTS)[0]),
        )
        customer_id = cur.fetchone()[0]
        account_types = ["CHEQUING"] + (["SAVINGS"] if self.rng.random() < 0.5 else [])
        for account_type in account_types:
            cur.execute(
                "INSERT INTO accounts (customer_id, account_type) VALUES (%s, %s) RETURNING account_id",
                (customer_id, account_type),
            )
            account_id = cur.fetchone()[0]
            self.post(cur, account_id, "DEPOSIT", self.amount(11, 1.0, 5_000, 2_000_000),
                      merchant="Opening deposit")

    def deposit(self, cur) -> None:
        account_id = self.random_account(cur)
        self.lock_open_account(cur, account_id)
        self.post(cur, account_id, "DEPOSIT", self.amount(10, 1.0, 1_000, 1_000_000),
                  merchant=self.rng.choice(["Payroll", "E-Transfer", "Cash Deposit", "Refund"]))

    def withdrawal(self, cur) -> None:
        account_id = self.random_account(cur, min_balance=100)
        balance = self.lock_open_account(cur, account_id)
        amount = min(balance, self.amount(8, 1.2, 100, 500_000))
        if amount <= 0:
            raise NoOp("empty account")
        self.post(cur, account_id, "WITHDRAWAL", -amount, merchant=self.rng.choice(MERCHANTS))

    def transfer(self, cur) -> None:
        source = self.random_account(cur, min_balance=1_000)
        target = self.random_account(cur, exclude=source)
        # Lock both rows in a fixed order so concurrent writers can't deadlock.
        balances = {}
        for account_id in sorted((source, target)):
            balances[account_id] = self.lock_open_account(cur, account_id)
        amount = min(balances[source], self.amount(9, 1.0, 1_000, 1_000_000))
        group = uuid.uuid4()
        when = self.event_time()  # both legs share one business timestamp
        self.post(cur, source, "TRANSFER_OUT", -amount, transfer_group=group, event_time=when)
        self.post(cur, target, "TRANSFER_IN", amount, transfer_group=group, event_time=when)

    def fee(self, cur) -> None:
        account_id = self.random_account(cur, min_balance=500)
        balance = self.lock_open_account(cur, account_id)
        amount = min(balance, self.rng.choice([395, 500, 1_000, 1_500, 4_500]))
        self.post(cur, account_id, "FEE", -amount,
                  merchant=self.rng.choice(["Monthly fee", "NSF fee", "Wire fee", "Interac fee"]))

    def reversal(self, cur) -> None:
        cur.execute(
            """
            SELECT t.txn_id, t.account_id, t.amount_cents
            FROM transactions t
            WHERE t.txn_type IN ('DEPOSIT', 'WITHDRAWAL', 'FEE')
              AND t.created_at > now() - interval '1 hour'
              AND NOT EXISTS (SELECT 1 FROM transactions r WHERE r.reversal_of = t.txn_id)
            ORDER BY random() LIMIT 1
            """
        )
        row = cur.fetchone()
        if row is None:
            raise NoOp("nothing to reverse")
        original_id, account_id, original_amount = row
        balance = self.lock_open_account(cur, account_id)
        if balance + (-original_amount) < 0:
            raise NoOp("reversal would overdraw")
        self.post(cur, account_id, "REVERSAL", -original_amount,
                  reversal_of=original_id, merchant="Reversal")

    def account_status(self, cur) -> None:
        cur.execute(
            "SELECT account_id, status, balance_cents FROM accounts "
            "WHERE status <> 'CLOSED' ORDER BY random() LIMIT 1 FOR UPDATE"
        )
        row = cur.fetchone()
        if row is None:
            raise NoOp("no accounts")
        account_id, status, balance = row
        if status == "FROZEN":
            new_status = "OPEN"
        elif self.rng.random() < 0.25:
            # Close: withdraw any remaining balance first, then close.
            if balance > 0:
                self.post(cur, account_id, "WITHDRAWAL", -balance, merchant="Account closure payout")
            new_status = "CLOSED"
        else:
            new_status = "FROZEN"
        cur.execute(
            "UPDATE accounts SET status = %s, updated_at = clock_timestamp() WHERE account_id = %s",
            (new_status, account_id),
        )

    def customer_update(self, cur) -> None:
        cur.execute("SELECT customer_id FROM customers ORDER BY random() LIMIT 1")
        row = cur.fetchone()
        if row is None:
            raise NoOp("no customers")
        if self.rng.random() < 0.5:
            cur.execute(
                "UPDATE customers SET email = %s, updated_at = clock_timestamp() WHERE customer_id = %s",
                (self.fake.unique.email(), row[0]),
            )
        else:
            cur.execute(
                "UPDATE customers SET province = %s, updated_at = clock_timestamp() WHERE customer_id = %s",
                (self.rng.choices(PROVINCES, PROVINCE_WEIGHTS)[0], row[0]),
            )

    # -------------------------------------------------------------- driver
    def run_one(self, event: str) -> bool:
        """Run one event in its own DB transaction. Returns False if it was a no-op."""
        try:
            with self.conn.transaction(), self.conn.cursor() as cur:
                getattr(self, event)(cur)
            return True
        except NoOp:
            return False


def connect(dsn: str, attempts: int = 30) -> psycopg.Connection:
    for attempt in range(1, attempts + 1):
        try:
            return psycopg.connect(dsn, autocommit=True)
        except psycopg.OperationalError as exc:
            log.info("Postgres not ready (attempt %d/%d): %s", attempt, attempts, exc)
            time.sleep(2)
    sys.exit("Could not connect to Postgres")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dsn", default=os.environ.get(
        "DATABASE_URL", "postgresql://ledger_app:ledger_app_pass@localhost:5432/ledger"))
    parser.add_argument("--rate", type=float, default=5.0, help="target events per second")
    parser.add_argument("--max-events", type=int, default=0, help="stop after N events (0 = run forever)")
    parser.add_argument("--late-ratio", type=float, default=0.05, help="share of events with backdated event_time")
    parser.add_argument("--bootstrap-customers", type=int, default=50, help="customers to create if the DB is empty")
    parser.add_argument("--seed", type=int, default=None, help="seed for amounts, names and event mix")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    rng = random.Random(args.seed)
    fake = Faker("en_CA")
    if args.seed is not None:
        Faker.seed(args.seed)

    conn = connect(args.dsn)
    ledger = Ledger(conn, rng, fake, args.late_ratio)

    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM customers")
        existing = cur.fetchone()[0]
    if existing == 0:
        log.info("Empty database: creating %d starter customers", args.bootstrap_customers)
        for _ in range(args.bootstrap_customers):
            ledger.run_one("new_customer")

    stop = False

    def handle_stop(*_):
        nonlocal stop
        stop = True

    signal.signal(signal.SIGINT, handle_stop)
    signal.signal(signal.SIGTERM, handle_stop)

    events, weights = zip(*EVENT_WEIGHTS.items())
    counts: Counter[str] = Counter()
    done = skipped = 0
    started = time.monotonic()
    log.info("Generating ~%.1f events/sec (late ratio %.0f%%). Ctrl+C to stop.", args.rate, args.late_ratio * 100)

    while not stop and (args.max_events == 0 or done < args.max_events):
        event = rng.choices(events, weights)[0]
        ok = False
        try:
            if ledger.run_one(event):
                ok = True
                done += 1
                counts[event] += 1
            else:
                skipped += 1
        except psycopg.errors.SerializationFailure:
            skipped += 1
        except psycopg.OperationalError:
            log.warning("Lost connection to Postgres; reconnecting")
            conn = connect(args.dsn)
            ledger.conn = conn
            continue

        if ok and done % 500 == 0:
            elapsed = time.monotonic() - started
            log.info("%d events (%.1f/s), %d skipped: %s", done, done / elapsed, skipped, dict(counts))

        if args.rate > 0:
            # Poisson-ish arrivals: exponential gaps averaging 1/rate seconds.
            time.sleep(-math.log(1.0 - rng.random()) / args.rate)

    log.info("Stopped after %d events (%d skipped): %s", done, skipped, dict(counts))
    conn.close()


if __name__ == "__main__":
    main()