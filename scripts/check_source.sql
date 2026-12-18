-- Source-side sanity checks. Every query that says "expect 0" must return 0.

\echo '--- Row counts'
SELECT
  (SELECT count(*) FROM customers)    AS customers,
  (SELECT count(*) FROM accounts)     AS accounts,
  (SELECT count(*) FROM transactions) AS transactions;

\echo '--- Balance vs ledger mismatches (expect 0)'
SELECT count(*) AS mismatched_accounts
FROM accounts a
WHERE a.balance_cents <> (
  SELECT coalesce(sum(t.amount_cents), 0) FROM transactions t WHERE t.account_id = a.account_id
);

\echo '--- Unbalanced transfers (expect 0)'
SELECT count(*) AS unbalanced_transfers
FROM (
  SELECT transfer_group FROM transactions
  WHERE transfer_group IS NOT NULL
  GROUP BY transfer_group
  HAVING sum(amount_cents) <> 0 OR count(*) <> 2
) x;

\echo '--- Late events (event_time more than 1 minute before created_at)'
SELECT count(*) AS late_events,
       round(100.0 * count(*) / nullif((SELECT count(*) FROM transactions), 0), 1) AS pct
FROM transactions
WHERE created_at - event_time > interval '1 minute';

\echo '--- Mix of transaction types'
SELECT txn_type, count(*) FROM transactions GROUP BY 1 ORDER BY 2 DESC;