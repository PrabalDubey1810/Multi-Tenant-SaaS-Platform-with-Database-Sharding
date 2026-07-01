"""Initial schema migration

Revision ID: 001
Revises: 
Create Date: 2026-07-01 12:00:00.000000

"""
from alembic import op
import sqlalchemy as sa

# revision identifiers, used by Alembic.
revision = '001'
down_revision = None
branch_labels = None
depends_on = None


def upgrade():
    # 1. Create Tenants table
    op.execute("""
        CREATE TABLE tenants (
            id VARCHAR(36) PRIMARY KEY,
            name VARCHAR(100) NOT NULL,
            plan VARCHAR(50) NOT NULL,
            created_at TIMESTAMP WITHOUT TIME ZONE DEFAULT CURRENT_TIMESTAMP
        );
    """)

    # 2. Create Users table
    op.execute("""
        CREATE TABLE users (
            id VARCHAR(36) PRIMARY KEY,
            tenant_id VARCHAR(36) NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
            email VARCHAR(100) NOT NULL,
            name VARCHAR(100) NOT NULL,
            role VARCHAR(50) NOT NULL,
            created_at TIMESTAMP WITHOUT TIME ZONE DEFAULT CURRENT_TIMESTAMP
        );
    """)

    # 3. Create Subscriptions table
    op.execute("""
        CREATE TABLE subscriptions (
            id VARCHAR(36) PRIMARY KEY,
            tenant_id VARCHAR(36) NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
            plan_type VARCHAR(50) NOT NULL,
            status VARCHAR(50) NOT NULL,
            start_date TIMESTAMP WITHOUT TIME ZONE NOT NULL,
            end_date TIMESTAMP WITHOUT TIME ZONE NOT NULL,
            price NUMERIC(10, 2) NOT NULL
        );
    """)

    # 4. Create Resources table
    op.execute("""
        CREATE TABLE resources (
            id VARCHAR(36) PRIMARY KEY,
            tenant_id VARCHAR(36) NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
            user_id VARCHAR(36) NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            type VARCHAR(50) NOT NULL,
            name VARCHAR(100) NOT NULL,
            status VARCHAR(50) NOT NULL,
            created_at TIMESTAMP WITHOUT TIME ZONE DEFAULT CURRENT_TIMESTAMP
        );
    """)

    # 5. Create unpartitioned Audit Logs table for comparison
    op.execute("""
        CREATE TABLE audit_logs_unpartitioned (
            id SERIAL,
            tenant_id VARCHAR(36) NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
            user_id VARCHAR(36) NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            action VARCHAR(255) NOT NULL,
            timestamp TIMESTAMP WITH TIME ZONE NOT NULL,
            ip_address VARCHAR(45),
            details TEXT,
            PRIMARY KEY (id, timestamp)
        );
        CREATE INDEX idx_audit_logs_unpart_timestamp ON audit_logs_unpartitioned(timestamp);
    """)

    # 6. Create partitioned Audit Logs table
    op.execute("""
        CREATE TABLE audit_logs (
            id SERIAL,
            tenant_id VARCHAR(36) NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
            user_id VARCHAR(36) NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            action VARCHAR(255) NOT NULL,
            timestamp TIMESTAMP WITH TIME ZONE NOT NULL,
            ip_address VARCHAR(45),
            details TEXT,
            PRIMARY KEY (id, timestamp)
        ) PARTITION BY RANGE (timestamp);
    """)

    # 7. Create partition segments for range partitioning
    op.execute("""
        CREATE TABLE audit_logs_y2026m05 PARTITION OF audit_logs
            FOR VALUES FROM ('2026-05-01 00:00:00+00') TO ('2026-06-01 00:00:00+00');
            
        CREATE TABLE audit_logs_y2026m06 PARTITION OF audit_logs
            FOR VALUES FROM ('2026-06-01 00:00:00+00') TO ('2026-07-01 00:00:00+00');
            
        CREATE TABLE audit_logs_y2026m07 PARTITION OF audit_logs
            FOR VALUES FROM ('2026-07-01 00:00:00+00') TO ('2026-08-01 00:00:00+00');
            
        CREATE TABLE audit_logs_y2026m08 PARTITION OF audit_logs
            FOR VALUES FROM ('2026-08-01 00:00:00+00') TO ('2026-09-01 00:00:00+00');
            
        CREATE TABLE audit_logs_default PARTITION OF audit_logs DEFAULT;
        
        CREATE INDEX idx_audit_logs_timestamp ON audit_logs(timestamp);
    """)

    # 8. Create Billing Records table
    op.execute("""
        CREATE TABLE billing_records (
            id VARCHAR(36) PRIMARY KEY,
            tenant_id VARCHAR(36) NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
            amount NUMERIC(10, 2) NOT NULL,
            status VARCHAR(50) NOT NULL,
            billing_date TIMESTAMP WITHOUT TIME ZONE NOT NULL,
            invoice_url VARCHAR(255)
        );
    """)

    # 9. Create helper seed procedure
    op.execute("""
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
            t_id VARCHAR(36);
            u_id VARCHAR(36);
        BEGIN
            -- Pick a tenant and user that exist, or create temporary ones for FK constraints
            SELECT id INTO t_id FROM tenants LIMIT 1;
            IF t_id IS NULL THEN
                t_id := 'seed-tenant-id';
                INSERT INTO tenants (id, name, plan) VALUES (t_id, 'Seed Tenant', 'FREE');
            END IF;
            
            SELECT id INTO u_id FROM users LIMIT 1;
            IF u_id IS NULL THEN
                u_id := 'seed-user-id';
                INSERT INTO users (id, tenant_id, email, name, role) 
                VALUES (u_id, t_id, 'seed@test.com', 'Seed User', 'ADMIN');
            END IF;

            FOR i IN 1..num_rows LOOP
                rand_action := actions[floor(random() * array_length(actions, 1) + 1)];
                rand_timestamp := '2026-05-01 00:00:00+00'::timestamp with time zone + random() * interval '122 days';
                rand_ip := '192.168.1.' || floor(random() * 254 + 1)::text;
                rand_details := '{"meta": "seeded log ' || i || '"}';

                INSERT INTO audit_logs_unpartitioned (tenant_id, user_id, action, timestamp, ip_address, details)
                VALUES (t_id, u_id, rand_action, rand_timestamp, rand_ip, rand_details);

                INSERT INTO audit_logs (tenant_id, user_id, action, timestamp, ip_address, details)
                VALUES (t_id, u_id, rand_action, rand_timestamp, rand_ip, rand_details);
            END LOOP;
        END;
        $$;
    """)


def downgrade():
    op.execute("DROP PROCEDURE IF EXISTS seed_audit_logs(num_rows INT);")
    op.execute("DROP TABLE IF EXISTS billing_records CASCADE;")
    op.execute("DROP TABLE IF EXISTS audit_logs CASCADE;")
    op.execute("DROP TABLE IF EXISTS audit_logs_unpartitioned CASCADE;")
    op.execute("DROP TABLE IF EXISTS resources CASCADE;")
    op.execute("DROP TABLE IF EXISTS subscriptions CASCADE;")
    op.execute("DROP TABLE IF EXISTS users CASCADE;")
    op.execute("DROP TABLE IF EXISTS tenants CASCADE;")
