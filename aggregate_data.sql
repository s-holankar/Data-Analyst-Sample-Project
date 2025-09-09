o	Calculate the average resolution time per Category and Priority.

{{ config(materialized='view', version=2) }} # by creating view

select
    inc_category,
    inc_priority,
    avg(resolved_at - created_on) as avg_resolution_time
from {{ ref('stg_incidents') }}
where resolved_at is not null
group by inc_category, inc_priority



o	Calculate ticket closure rate per Assigned Group.

{{ config(materialized='view', version=2) }}

select
    inc_assignment_group,
    count(*) filter (where inc_state = 'Closed') * 1.0 / count(*) as closure_rate
from {{ ref('stg_incidents') }}
group by inc_assignment_group



o	Create a Monthly Ticket Summary table aggregating the number of tickets, average resolution time, and closure rate per month.

{{ config(materialized='table', version=2) }}

with base as (
    select
        date_trunc('month', created_on) as month,
        resolved_at - created_on as resolution_time,
        case when inc_state = 'Closed' then 1 else 0 end as is_closed
    from {{ ref('stg_incidents') }}
)

select
    month,
    count(*) as total_tickets,
    avg(resolution_time) as avg_resolution_time,
    sum(is_closed) * 1.0 / count(*) as closure_rate
from base
group by month
order by month
