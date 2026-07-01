import os
import sys
import time
import logging
from sqlalchemy import create_engine, text

# Setup logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

# Shard 1 DB details
DB_URL = os.getenv(
    "SHARD_1_URL",
    "postgresql://postgres:postgres_password@localhost:15431/shard_1_db"
)

def run_benchmark():
    logger.info("Connecting to Shard 1 database...")
    try:
        engine = create_engine(DB_URL)
        with engine.connect() as conn:
            logger.info("Connected successfully. Initializing partitioning schema...")
            
            # Read and execute partitioning.sql
            sql_path = os.path.abspath(os.path.join(os.path.dirname(__file__), "../schema/partitioning.sql"))
            with open(sql_path, "r") as f:
                sql_content = f.read()
                
            # Split the script into separate statements by -- blocks or semicolons
            # In PostgreSQL, range partitioning DDL can be run statement by statement
            statements = [s.strip() for s in sql_content.split(";") if s.strip()]
            for stmt in statements:
                # Skip comments or empty commands
                if not stmt or stmt.startswith("--"):
                    continue
                try:
                    conn.execute(text(stmt))
                except Exception as stmt_err:
                    # Ignore procedure replacement warnings or index already exists errors
                    if "already exists" not in str(stmt_err):
                        logger.warning(f"Note on DDL statement: {stmt_err}")
            
            conn.commit()
            logger.info("Schema initialized. Seeding 50,000 audit log rows for benchmark (this may take a few seconds)...")
            
            # Register a mock tenant/user first to satisfy FK constraints
            conn.execute(text("INSERT INTO tenants (id, name, plan) VALUES ('seed-tenant-id', 'Benchmark Tenant', 'FREE') ON CONFLICT (id) DO NOTHING"))
            conn.execute(text("INSERT INTO users (id, tenant_id, email, name, role) VALUES ('seed-user-id', 'seed-tenant-id', 'bench@test.com', 'Bench User', 'ADMIN') ON CONFLICT (id) DO NOTHING"))
            conn.commit()

            # Execute seed procedure
            conn.execute(text("CALL seed_audit_logs(50000)"))
            conn.commit()
            logger.info("Seeding complete. Running benchmarks...")

            query_unpart = """
                EXPLAIN ANALYZE 
                SELECT count(*) FROM audit_logs_unpartitioned 
                WHERE timestamp >= '2026-06-01 00:00:00+00' AND timestamp < '2026-07-01 00:00:00+00';
            """

            query_part = """
                EXPLAIN ANALYZE 
                SELECT count(*) FROM audit_logs 
                WHERE timestamp >= '2026-06-01 00:00:00+00' AND timestamp < '2026-07-01 00:00:00+00';
            """

            # 1. Benchmark Unpartitioned Table
            logger.info("Querying Unpartitioned Table...")
            res_unpart = conn.execute(text(query_unpart)).fetchall()
            unpart_plan = "\n".join([row[0] for row in res_unpart])
            
            # 2. Benchmark Partitioned Table
            logger.info("Querying Partitioned Table (Pruning Active)...")
            res_part = conn.execute(text(query_part)).fetchall()
            part_plan = "\n".join([row[0] for row in res_part])

            # Print comparison
            print("\n" + "=" * 80)
            print("BENCHMARK REPORT: UNPARTITIONED VS PARTITIONED RANGE SCAN")
            print("=" * 80)
            print("\n--- UNPARTITIONED QUERY PLAN ---")
            print(unpart_plan)
            print("\n--- PARTITIONED QUERY PLAN (WITH PRUNING) ---")
            print(part_plan)
            print("=" * 80)
            
    except Exception as e:
        logger.error(f"Benchmark run failed: {e}", exc_info=True)

if __name__ == "__main__":
    run_benchmark()
