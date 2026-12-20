
create table if not exists ledger_duplicates (like ledger including defaults);
alter table ledger_duplicates add column if not exists quarantined_at TIMESTAMPTZ not null default now();

with ranked as (
    select id , row_number(), over (partition by account_id, event_id order by id) as rn
    from ledger
),
     moved as (
delete from ledger l using ranked r
where l.id = r.id and r.rn and r.rn > 1
    returning l.*
    )
INSERT INTO ledger_duplicates (id, event_id, account_id, seq, amount, balance, produced_at, created_at)
SELECT id, event_id, account_id, seq, amount, balance, produced_at, created_at FROM moved;

update accounts a
set balance = s.total , updated_at = now()
from (select account_id, sum(amount) as total from ledger group by account_id) s
where a.account_id = s.account_id;

create table if not exists inbox (
    event_id uuid primary key,
    account_id text not null,
    seq bigint null,
    processed_at timestamptz not null default clock_timestamp()
);

insert into inbox(event_id, account_id, seq)
select event_id, account_id, seq from ledger
on conflict(event_id) do nothing;

create unique index if not exists ledger_account_event_uq on ledger (account_id, event_id);

create table if not exists parked_events (
  event_id uuid primary_key,
  account_id text not null,
  sq bigint not null,
  reason text not null,
  parked_at timestamptz not null default clock_timestamp()
);

create index if not exists parked_events_account_idx on parked_events (account_id);


