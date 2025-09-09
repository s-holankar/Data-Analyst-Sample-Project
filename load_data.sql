# Table Creation
CREATE TABLE raw_tickets (
    inc_business_service TEXT,
    inc_category TEXT,
    inc_number TEXT PRIMARY KEY,
    inc_priority TEXT,
    inc_sla_due TIMESTAMP,
    inc_sys_created_on TIMESTAMP,
    inc_resolved_at TIMESTAMP,
    inc_assigned_to TEXT,
    inc_state TEXT,
    inc_cmdb_ci TEXT,
    inc_caller_id TEXT,
    inc_short_description TEXT,
    inc_assignment_group TEXT,
    inc_close_code TEXT,
    inc_close_notes TEXT
);

# Load CSV dat
\copy raw_tickets FROM '/path/to/ticket_dump.csv' DELIMITER ',' CSV HEADER;

