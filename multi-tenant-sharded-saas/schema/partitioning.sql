-- Range Partitioning Setup for AuditLogs

-- 1. Create the unpartitioned table (for performance baseline comparison)
CREATE TABLE IF NOT EXISTS audit_logs_unpartitioned (
    id SERIAL,
    tenant_id VARCHAR(36) NOT NULL,
    user_id VARCHAR(36) NOT NULL,
    action VARCHAR(255) NOT NULL,
    timestamp TIMESTAMP WITH TIME ZONE NOT NULL,
    ip_address VARCHAR(45),
    details TEXT,
    PRIMARY KEY (id, timestamp)
);
CREATE INDEX IF NOT EXISTS idx_audit_logs_unpart_timestamp ON audit_logs_unpartitioned(timestamp);

-- 2. Create the partitioned parent table
CREATE TABLE IF NOT EXISTS audit_logs (
    id SERIAL,
    tenant_id VARCHAR(36) NOT NULL,
    user_id VARCHAR(36) NOT NULL,
    action VARCHAR(255) NOT NULL,
    timestamp TIMESTAMP WITH TIME ZONE NOT NULL,
    ip_address VARCHAR(45),
    details TEXT,
    PRIMARY KEY (id, timestamp)
) PARTITION BY RANGE (timestamp);

-- 3. Create partitions for specific ranges (May, June, July, August 2026)
CREATE TABLE IF NOT EXISTS audit_logs_y2026m05 PARTITION OF audit_logs
    FOR VALUES FROM ('2026-05-01 00:00:00+00') TO ('2026-06-01 00:00:00+00');

CREATE TABLE IF NOT EXISTS audit_logs_y2026m06 PARTITION OF audit_logs
    FOR VALUES FROM ('2026-06-01 00:00:00+00') TO ('2026-07-01 00:00:00+00');

CREATE TABLE IF NOT EXISTS audit_logs_y2026m07 PARTITION OF audit_logs
    FOR VALUES FROM ('2026-07-01 00:00:00+00') TO ('2026-08-01 00:00:00+00');

CREATE TABLE IF NOT EXISTS audit_logs_y2026m08 PARTITION OF audit_logs
    FOR VALUES FROM ('2026-08-01 00:00:00+00') TO ('2026-09-01 00:00:00+00');

-- Default partition for dates falling outside the predefined ranges
CREATE TABLE IF NOT EXISTS audit_logs_default PARTITION OF audit_logs DEFAULT;

-- 4. Create indexes on the parent table (will automatically be created on all partitions)
CREATE INDEX IF NOT EXISTS idx_audit_logs_timestamp ON audit_logs(timestamp);


-- 5. Helper Function to Seed Data
-- This function populates both tables with identical records to compare query execution.
CREATE OR REPLACE PROCEDURE seed_audit_logs(num_rows INT)
LANGUAGE plpgsql
AS $$
DECLARE
    i INT;
    rand_tenant_id VARCHAR(36);
    rand_user_id VARCHAR(36);
    rand_action VARCHAR(50);
    rand_timestamp TIMESTAMP WITH TIME ZONE;
    rand_ip VARCHAR(45);
    rand_details TEXT;
    actions VARCHAR[] := ARRAY['LOGIN', 'CREATE_RESOURCE', 'DELETE_RESOURCE', 'UPDATE_PLAN', 'VIEW_BILLING'];
BEGIN
    FOR i IN 1..num_rows LOOP
        rand_tenant_id := 'tenant-' || floor(random() * 100 + 1)::text;
        rand_user_id := 'user-' || floor(random() * 500 + 1)::text;
        rand_action := actions[floor(random() * array_length(actions, 1) + 1)];
        -- Generate random timestamp between 2026-05-01 and 2026-08-31
        rand_timestamp := '2026-05-01 00:00:00+00'::timestamp with time zone + random() * interval '122 days';
        rand_ip := '192.168.1.' || floor(random() * 254 + 1)::text;
        rand_details := '{"meta": "audit action logs for ' || rand_action || '"}';

        -- Insert into unpartitioned
        INSERT INTO audit_logs_unpartitioned (tenant_id, user_id, action, timestamp, ip_address, details)
        VALUES (rand_tenant_id, rand_user_id, rand_action, rand_timestamp, rand_ip, rand_details);

        -- Insert into partitioned
        INSERT INTO audit_logs (tenant_id, user_id, action, timestamp, ip_address, details)
        VALUES (rand_tenant_id, rand_user_id, rand_action, rand_timestamp, rand_ip, rand_details);
    END LOOP;
END;
$$;
