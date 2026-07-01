import logging
import time
import threading
from typing import Dict, Optional
from sqlalchemy import text
from router.shard_router import ShardRouter

logger = logging.getLogger(__name__)

class HotTenantDetector:
    _instance = None
    _lock = threading.Lock()

    def __new__(cls, *args, **kwargs):
        with cls._lock:
            if not cls._instance:
                cls._instance = super(HotTenantDetector, cls).__new__(cls)
                cls._instance._initialized = False
            return cls._instance

    def __init__(self, threshold: int = 100):
        if self._initialized:
            return
        self.threshold = threshold
        self.request_counts: Dict[str, int] = {}
        self.migrating_tenants = set()
        self.router = ShardRouter()
        self._initialized = True

    def track_request(self, tenant_id: str) -> None:
        """Tracks requests per tenant and triggers migration if threshold exceeded."""
        if tenant_id in self.migrating_tenants:
            return

        self.request_counts[tenant_id] = self.request_counts.get(tenant_id, 0) + 1
        count = self.request_counts[tenant_id]

        if count >= self.threshold:
            logger.warning(f"Tenant {tenant_id} is HOT (Requests: {count} >= threshold {self.threshold})!")
            # Run migration in a background thread to prevent blocking the request
            threading.Thread(
                target=self.trigger_rebalance,
                args=(tenant_id,),
                daemon=True
            ).start()

    def trigger_rebalance(self, tenant_id: str) -> bool:
        """
        Manually or automatically triggers hot tenant rebalancing.
        Moves tenant from its consistent hashed shard to the dedicated hot shard (ID 3).
        """
        with self._lock:
            if tenant_id in self.migrating_tenants:
                logger.info(f"Tenant {tenant_id} is already migrating.")
                return False
            self.migrating_tenants.add(tenant_id)

        try:
            # 1. Get current route info
            source_shard_id, status, dest_shard_id = self.router.get_route_info(tenant_id)
            hot_shard_id = 3  # Hardcoded ID for the dedicated hot-tenant shard

            if source_shard_id == hot_shard_id:
                logger.info(f"Tenant {tenant_id} is already on the dedicated hot shard {hot_shard_id}.")
                self.request_counts[tenant_id] = 0  # Reset counter
                with self._lock:
                    self.migrating_tenants.discard(tenant_id)
                return True

            logger.warning(f"Starting online rebalancing for hot tenant {tenant_id} from Shard {source_shard_id} to dedicated Hot Shard {hot_shard_id}")

            # 2. Enter MIGRATING state -> triggers dual-writes on future writes
            with self.router.metadata_engine.connect() as conn:
                conn.execute(
                    text("""
                        INSERT INTO tenant_routes (tenant_id, shard_id, status, destination_shard_id, last_updated)
                        VALUES (:tenant_id, :source_shard_id, 'MIGRATING', :hot_shard_id, CURRENT_TIMESTAMP)
                        ON CONFLICT (tenant_id) DO UPDATE SET 
                            status = 'MIGRATING',
                            destination_shard_id = :hot_shard_id,
                            last_updated = CURRENT_TIMESTAMP
                    """),
                    {"tenant_id": tenant_id, "source_shard_id": source_shard_id, "hot_shard_id": hot_shard_id}
                )
                conn.commit()
            
            # Refresh router routes in memory
            self.router.reload_shards()

            # Simulate short delay to ensure active dual-write state is recognized
            time.sleep(0.5)

            # 3. Copy existing data from source shard to destination shard
            # Order of tables matters for Foreign Key constraints
            tables_to_copy = [
                ("tenants", "id"),
                ("users", "tenant_id"),
                ("subscriptions", "tenant_id"),
                ("resources", "tenant_id"),
                ("audit_logs_unpartitioned", "tenant_id"),
                ("audit_logs", "tenant_id"),
                ("billing_records", "tenant_id")
            ]

            src_engine = self.router.get_shard_engine(source_shard_id)
            dst_engine = self.router.get_shard_engine(hot_shard_id)

            for table, fk_col in tables_to_copy:
                # Query all records for this tenant from source
                with src_engine.connect() as src_conn:
                    select_query = f"SELECT * FROM {table} WHERE {fk_col} = :tenant_id"
                    rows = src_conn.execute(text(select_query), {"tenant_id": tenant_id}).fetchall()

                if not rows:
                    continue

                # Insert into destination shard (ignore duplicates in case of concurrent writes during dual-write)
                # To handle conflict gracefully:
                # - For tables with primary keys, use ON CONFLICT DO NOTHING
                # - audit_logs has primary key (id, timestamp)
                # Let's get primary key column(s) to build conflict resolution
                with dst_engine.connect() as dst_conn:
                    keys = rows[0]._fields if hasattr(rows[0], '_fields') else list(rows[0].keys())
                    columns_str = ", ".join(keys)
                    bind_str = ", ".join([f":{k}" for k in keys])
                    
                    conflict_clause = ""
                    if table == "tenants":
                        conflict_clause = "ON CONFLICT (id) DO NOTHING"
                    elif table == "users":
                        conflict_clause = "ON CONFLICT (id) DO NOTHING"
                    elif table == "subscriptions":
                        conflict_clause = "ON CONFLICT (id) DO NOTHING"
                    elif table == "resources":
                        conflict_clause = "ON CONFLICT (id) DO NOTHING"
                    elif table == "audit_logs_unpartitioned":
                        conflict_clause = "ON CONFLICT (id, timestamp) DO NOTHING"
                    elif table == "audit_logs":
                        conflict_clause = "ON CONFLICT (id, timestamp) DO NOTHING"
                    elif table == "billing_records":
                        conflict_clause = "ON CONFLICT (id) DO NOTHING"

                    insert_query = f"INSERT INTO {table} ({columns_str}) VALUES ({bind_str}) {conflict_clause}"
                    
                    for row in rows:
                        row_dict = dict(row._mapping)
                        dst_conn.execute(text(insert_query), row_dict)
                    dst_conn.commit()

            logger.info(f"Data sync completed for tenant {tenant_id} to Hot Shard {hot_shard_id}")

            # 4. Enter COMPLETED state -> reads & writes route only to Hot Shard
            with self.router.metadata_engine.connect() as conn:
                conn.execute(
                    text("""
                        UPDATE tenant_routes 
                        SET status = 'COMPLETED', last_updated = CURRENT_TIMESTAMP
                        WHERE tenant_id = :tenant_id
                    """),
                    {"tenant_id": tenant_id}
                )
                conn.commit()

            # Refresh router routes
            self.router.reload_shards()

            # 5. Clean up (prune) tenant data from the source shard
            logger.info(f"Pruning data for tenant {tenant_id} from source Shard {source_shard_id}...")
            tables_to_delete_reverse = [
                ("billing_records", "tenant_id"),
                ("audit_logs", "tenant_id"),
                ("audit_logs_unpartitioned", "tenant_id"),
                ("resources", "tenant_id"),
                ("subscriptions", "tenant_id"),
                ("users", "tenant_id"),
                ("tenants", "id")
            ]

            with src_engine.connect() as src_conn:
                for table, fk_col in tables_to_delete_reverse:
                    delete_query = f"DELETE FROM {table} WHERE {fk_col} = :tenant_id"
                    src_conn.execute(text(delete_query), {"tenant_id": tenant_id})
                src_conn.commit()

            # 6. Finalize routing: set route status as ACTIVE on the Hot Shard permanently
            with self.router.metadata_engine.connect() as conn:
                conn.execute(
                    text("""
                        UPDATE tenant_routes 
                        SET shard_id = :hot_shard_id, status = 'ACTIVE', destination_shard_id = NULL, last_updated = CURRENT_TIMESTAMP
                        WHERE tenant_id = :tenant_id
                    """),
                    {"tenant_id": tenant_id, "hot_shard_id": hot_shard_id}
                )
                conn.commit()

            # Refresh router routes
            self.router.reload_shards()
            logger.warning(f"Rebalancing successfully completed for hot tenant {tenant_id}! Located permanently on Hot Shard {hot_shard_id}")
            self.request_counts[tenant_id] = 0  # Reset request counter

            return True

        except Exception as e:
            logger.error(f"Failed to migrate hot tenant {tenant_id}: {e}", exc_info=True)
            # Revert to ACTIVE state on original shard if migration failed mid-way
            try:
                with self.router.metadata_engine.connect() as conn:
                    conn.execute(
                        text("""
                            UPDATE tenant_routes 
                            SET status = 'ACTIVE', destination_shard_id = NULL, last_updated = CURRENT_TIMESTAMP
                            WHERE tenant_id = :tenant_id
                        """),
                        {"tenant_id": tenant_id}
                    )
                    conn.commit()
                self.router.reload_shards()
            except Exception as rollback_err:
                logger.error(f"Failed to reset routing status for tenant {tenant_id}: {rollback_err}")
            return False

        finally:
            with self._lock:
                self.migrating_tenants.discard(tenant_id)
