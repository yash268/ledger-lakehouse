-- =====================================================================
-- Source system: a tiny core-banking ledger (OLTP).
-- This is the database the CDC pipeline reads from.
--
-- Design notes:
--   * Money is stored as BIGINT cents, never FLOAT. Debezium also encodes
--     NUMERIC as raw bytes by default, so integers keep the events simple.
--   * transactions is APPEND-ONLY. Mistakes are fixed with a REVERSAL row,
--     never with UPDATE/DELETE, which is how real ledgers work.
--   * accounts.balance_cents is maintained by the app in the same DB
--     transaction as each ledger row. Downstream we prove that
--     SUM(transactions) == balance for every account (reconciliation).
--   * event_time = when it happened in the business; created_at = when it
--     was written. A late event has event_time far behind created_at.
-- =====================================================================

CREATE TABLE customers (
    customer_id  BIGSERIAL PRIMARY KEY,
    full_name    TEXT        NOT NULL,
    email        TEXT        NOT NULL,
    province     CHAR(2)     NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE accounts (
    account_id    BIGSERIAL PRIMARY KEY,
    customer_id   BIGINT      NOT NULL REFERENCES customers (customer_id),
    account_type  TEXT        NOT NULL CHECK (account_type IN ('CHEQUING', 'SAVINGS')),
    currency      CHAR(3)     NOT NULL DEFAULT 'CAD',
    status        TEXT        NOT NULL DEFAULT 'OPEN'
                              CHECK (status IN ('OPEN', 'FROZEN', 'CLOSED')),
    balance_cents BIGINT      NOT NULL DEFAULT 0 CHECK (balance_cents >= 0),  -- no overdrafts
    opened_at     TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE transactions (
    txn_id          UUID        PRIMARY KEY,
    account_id      BIGINT      NOT NULL REFERENCES accounts (account_id),
    txn_type        TEXT        NOT NULL CHECK (txn_type IN
                        ('DEPOSIT', 'WITHDRAWAL', 'TRANSFER_IN', 'TRANSFER_OUT', 'FEE', 'REVERSAL')),
    amount_cents    BIGINT      NOT NULL CHECK (amount_cents <> 0),  -- signed: + credit, - debit
    merchant        TEXT,
    transfer_group  UUID,                                            -- links the two legs of a transfer
    reversal_of     UUID        REFERENCES transactions (txn_id),
    event_time      TIMESTAMPTZ NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),

    CONSTRAINT sign_matches_type CHECK (
           (txn_type IN ('DEPOSIT', 'TRANSFER_IN')                AND amount_cents > 0)
        OR (txn_type IN ('WITHDRAWAL', 'TRANSFER_OUT', 'FEE')     AND amount_cents < 0)
        OR (txn_type = 'REVERSAL'                                  AND reversal_of IS NOT NULL)
    ),
    CONSTRAINT transfer_has_group CHECK (
        (txn_type IN ('TRANSFER_IN', 'TRANSFER_OUT')) = (transfer_group IS NOT NULL)
    )
);

-- A transaction can be reversed at most once.
CREATE UNIQUE INDEX transactions_one_reversal ON transactions (reversal_of)
    WHERE reversal_of IS NOT NULL;
CREATE INDEX transactions_account_idx ON transactions (account_id);
CREATE INDEX transactions_created_idx ON transactions (created_at);
CREATE INDEX accounts_customer_idx    ON accounts (customer_id);

-- Emit the full "before" image on UPDATE, so downstream SCD2 can see what changed.
ALTER TABLE customers REPLICA IDENTITY FULL;
ALTER TABLE accounts  REPLICA IDENTITY FULL;

-- ---------------------------------------------------------------------
-- Least-privilege roles (local dev passwords only, never reuse these).
-- ---------------------------------------------------------------------

-- The "bank application" that writes data.
CREATE ROLE ledger_app WITH LOGIN PASSWORD 'ledger_app_pass';
GRANT USAGE ON SCHEMA public TO ledger_app;
GRANT SELECT, INSERT, UPDATE ON customers, accounts, transactions TO ledger_app;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA public TO ledger_app;

-- Debezium: may read and stream the WAL, nothing else.
CREATE ROLE cdc_user WITH LOGIN REPLICATION PASSWORD 'cdc_pass';
GRANT USAGE ON SCHEMA public TO cdc_user;
GRANT SELECT ON customers, accounts, transactions TO cdc_user;

-- We create the publication ourselves, so the CDC user doesn't need
-- ownership of the tables (connector uses publication.autocreate.mode=disabled).
CREATE PUBLICATION dbz_publication FOR TABLE customers, accounts, transactions;