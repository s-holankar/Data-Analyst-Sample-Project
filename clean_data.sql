#clean and transform data

#By creating table or view in PostgreSQL

with cleaned_tickets as (
    select distinct
        inc_business_service,
        inc_category,
        inc_number,
        inc_priority,
        inc_sla_due::timestamp as sla_due,
        inc_sys_created_on::timestamp as created_on,
        inc_resolved_at::timestamp as resolved_at,
        inc_assigned_to,
        inc_state,
        inc_cmdb_ci,
        inc_caller_id,
        inc_short_description,
        inc_assignment_group,
        inc_close_code,
        inc_close_notes
    from raw_tickets
    where inc_sys_created_on is not null
)

select
    *,
    extract(year from created_on) as year,
    extract(month from created_on) as month,
    extract(day from created_on) as day
from cleaned_tickets
