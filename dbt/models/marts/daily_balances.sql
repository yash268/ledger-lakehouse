-- End-of-day balance for every account, for every business day since its first transaction.
-- Business days follow the bank's time zone (Toronto) and use event_time, so a late-arriving
-- transaction lands on the day it actually happened. The table is rebuilt in full on every run,
-- so late events always end up in the right day.

with daily_activity as (
    select
        account_id,
        cast(event_time at time zone 'America/Toronto' as date)  as business_date,
        sum(amount_cents)                                         as net_change_cents,
        count(*)                                                  as transactions
    from {{ source('silver', 'transactions') }}
    group by 1, 2
),

account_first_day as (
    select account_id, min(business_date) as first_day
    from daily_activity
    group by account_id
),

calendar as (
    -- one row per account per day, including days with no transactions
    select
        a.account_id,
        d.business_date
    from account_first_day a
    cross join unnest(
        sequence(a.first_day, cast(current_timestamp at time zone 'America/Toronto' as date))
    ) as d (business_date)
)

select
    c.account_id,
    c.business_date,
    coalesce(d.transactions, 0)      as transactions,
    coalesce(d.net_change_cents, 0)  as net_change_cents,
    sum(coalesce(d.net_change_cents, 0)) over (
        partition by c.account_id
        order by c.business_date
        rows between unbounded preceding and current row
    )                                as closing_balance_cents
from calendar c
left join daily_activity d
    on  d.account_id    = c.account_id
    and d.business_date = c.business_date