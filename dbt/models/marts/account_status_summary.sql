-- First model: accounts and money held, by account type and status.
select
    account_type,
    status,
    count(*)                    as accounts,
    sum(balance_cents)          as balance_cents,
    sum(balance_cents) / 100.0  as balance_dollars
from {{ source('silver', 'accounts') }}
group by account_type, status