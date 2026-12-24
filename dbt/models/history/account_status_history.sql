-- SCD Type 2: one row per period during which an account had a given status.
-- Built from bronze, which holds every change Debezium captured, in WAL order.
-- Balance-only updates are ignored: a new version starts only when the status changes.

with changes as (
    select
        after.account_id   as account_id,
        after.customer_id  as customer_id,
        after.status       as status,
        after.opened_at    as opened_at,
        source_ts          as changed_at,     -- when Postgres committed the change
        lsn,
        kafka_offset
    from {{ source('bronze', 'accounts_cdc') }}
    where op in ('r', 'c', 'u')               -- snapshot reads, inserts, updates
      and after is not null
),

with_previous as (
    select
        *,
        lag(status) over (partition by account_id order by lsn, kafka_offset) as previous_status
    from changes
),

status_changes as (
    -- keep the first row per account, and every row where the status actually changed
    select
        *,
        row_number() over (partition by account_id order by lsn, kafka_offset) as version
    from with_previous
    where previous_status is null
       or status <> previous_status
)

select
    account_id,
    customer_id,
    version,
    status,
    -- the first version starts when the account was opened; later ones when the change was committed
    case when version = 1 then opened_at else changed_at end                  as valid_from,
    lead(changed_at) over (partition by account_id order by version)          as valid_to,
    lead(changed_at) over (partition by account_id order by version) is null  as is_current
from status_changes