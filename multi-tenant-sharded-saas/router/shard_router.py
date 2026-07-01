import os
import re
import logging
from typing import Dict, List, Any, Optional, Tuple
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.orm import sessionmaker

from router.consistent_hash import ConsistentHashRing

logger = logging.getLogger(__name__)

# Base connection URLs (can be overridden by environment variables)
METADATA_DB_URL = os.getenv(
    "METADATA_DB_URL", 
    "postgresql://postgres:postgres_password@localhost:15430/metadata_db"
)

# Helper to check if we are running inside Docker
RUNNING_IN_DOCKER = os.getenv("RUNNING_IN_DOCKER", "false").lower() == "true"

class ShardRouter:
    _instance = None

    def __new__(cls, *args, **kwargs):
        if not cls._instance:
            cls._instance = super(ShardRouter, cls).__new__(cls)
            cls._instance._initialized = False
        return cls._instance

    def __init__(self):
        if self._initialized:
            return
        
        self.metadata_engine: Engine = create_engine(METADATA_DB_URL, pool_size=10, max_overflow=20)
        self.shard_engines: Dict[int, Engine] = {}
        self.hash_ring = ConsistentHashRing(vnodes=100)
        self._initialized = True

    def init_shards(self) -> None:
        """Initializes the metadata schema and seeds shard definitions if empty."""
        # Create metadata tables if they don't exist
        with self.metadata_engine.connect() as conn:
            conn.execute(text("""
                CREATE TABLE IF NOT EXISTS shard_instances (
                    id SERIAL PRIMARY KEY,
                    name VARCHAR(50) UNIQUE NOT NULL,
                    host VARCHAR(100) NOT NULL,
                    port INTEGER NOT NULL,
                    db_name VARCHAR(50) NOT NULL,
                    active BOOLEAN DEFAULT TRUE
                );
            """))
            conn.execute(text("""
                CREATE TABLE IF NOT EXISTS tenant_routes (
                    tenant_id VARCHAR(36) PRIMARY KEY,
                    shard_id INTEGER REFERENCES shard_instances(id),
                    status VARCHAR(20) DEFAULT 'ACTIVE',
                    destination_shard_id INTEGER REFERENCES shard_instances(id),
                    last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
            """))
            conn.commit()

            # Seed default shards if none exist
            result = conn.execute(text("SELECT COUNT(*) FROM shard_instances")).scalar()
            if result == 0:
                logger.info("Seeding default shard instances into metadata database...")
                shards = [
                    ("shard_1", "localhost", 15431, "shard_1_db", True),
                    ("shard_2", "localhost", 15432, "shard_2_db", True),
                    ("shard_hot", "localhost", 15433, "shard_hot_db", True),
                ]
                for name, host, port, db_name, active in shards:
                    conn.execute(
                        text("""
                            INSERT INTO shard_instances (name, host, port, db_name, active) 
                            VALUES (:name, :host, :port, :db_name, :active)
                        """),
                        {"name": name, "host": host, "port": port, "db_name": db_name, "active": active}
                    )
                conn.commit()

        # Load shards and build consistent hash ring
        self.reload_shards()

    def reload_shards(self) -> None:
        """Loads active shards from metadata DB and updates hash ring & engine pools."""
        with self.metadata_engine.connect() as conn:
            result = conn.execute(
                text("SELECT id, name, host, port, db_name, active FROM shard_instances WHERE active = TRUE")
            ).fetchall()

            current_shard_ids = []
            for row in result:
                shard_id, name, host, port, db_name, active = row
                
                # If running inside docker, resolve localhost to container name
                if RUNNING_IN_DOCKER:
                    # e.g., saas_db_shard_1
                    host = f"saas_db_{name}"
                    
                url = f"postgresql://postgres:postgres_password@{host}:{port}/{db_name}"
                
                # Create or update connection pool
                if shard_id not in self.shard_engines:
                    logger.info(f"Creating engine pool for Shard {name} ({host}:{port})")
                    self.shard_engines[shard_id] = create_engine(url, pool_size=10, max_overflow=20)
                
                current_shard_ids.append(shard_id)
            
            # Rebuild hash ring (exclude shard_hot from consistent hashing ring so it is dedicated only)
            # The hot-tenant shard should not receive random hash ring tenants.
            self.hash_ring = ConsistentHashRing(vnodes=100)
            for sid in current_shard_ids:
                # We identify shard_hot as the dedicated hot-tenant shard (ID = 3)
                # We can fetch shard name from DB to verify if it's hot-tenant shard
                shard_name = conn.execute(
                    text("SELECT name FROM shard_instances WHERE id = :id"), {"id": sid}
                ).scalar()
                if shard_name != "shard_hot":
                    self.hash_ring.add_node(sid)
                    
        logger.info(f"Consistent Hash Ring initialized with shard IDs: {self.hash_ring.nodes}")

    def get_route_info(self, tenant_id: str) -> Tuple[int, str, Optional[int]]:
        """
        Looks up route information for a tenant.
        Returns: (shard_id, status, destination_shard_id)
        """
        with self.metadata_engine.connect() as conn:
            row = conn.execute(
                text("""
                    SELECT shard_id, status, destination_shard_id 
                    FROM tenant_routes 
                    WHERE tenant_id = :tenant_id
                """),
                {"tenant_id": tenant_id}
            ).fetchone()

            if row:
                return row[0], row[1], row[2]
            
            # Not in route table, determine via consistent hashing
            default_shard_id = self.hash_ring.get_node(tenant_id)
            if default_shard_id is None:
                raise ValueError("No active shards in consistent hash ring!")
            
            return default_shard_id, "ACTIVE", None

    def get_shard_engine(self, shard_id: int) -> Engine:
        """Returns the SQLAlchemy engine for the specified shard ID."""
        if shard_id not in self.shard_engines:
            self.reload_shards()
        if shard_id not in self.shard_engines:
            raise KeyError(f"Shard engine for ID {shard_id} not found!")
        return self.shard_engines[shard_id]

    def validate_query_isolation(self, sql: str, params: Dict[str, Any], tenant_id: str) -> None:
        """
        Enforces tenant isolation at the query layer.
        Ensures that 'tenant_id' is present in parameters and referenced in the query.
        """
        sql_lower = sql.lower()
        
        # Metadata queries don't need tenant_id filtering
        if "shard_instances" in sql_lower or "tenant_routes" in sql_lower:
            return
            
        # Check if tenant_id is in query parameters
        if "tenant_id" not in params:
            raise PermissionError("Security Violation: 'tenant_id' parameter missing from query execution!")

        # Enforce that value matches the authorized tenant_id
        if params["tenant_id"] != tenant_id:
            raise PermissionError(f"Security Violation: Parameter tenant_id '{params['tenant_id']}' does not match authorized tenant '{tenant_id}'!")

        # Check if tenant_id is part of the SQL query text (e.g., in WHERE/JOIN/INSERT clauses)
        # Note: A regex checks for matching ':tenant_id' bind parameter or similar.
        if not re.search(r"\btenant_id\b", sql_lower):
            raise PermissionError("Security Violation: SQL query does not contain filtering on 'tenant_id'!")

    def execute_query(
        self, 
        tenant_id: str, 
        sql_str: str, 
        params: Optional[Dict[str, Any]] = None, 
        is_write: bool = False
    ) -> List[Dict[str, Any]]:
        """
        Executes a raw SQL query routing it to the appropriate shard(s).
        Enforces tenant isolation and supports dual-writes for MIGRATING tenants.
        """
        params = params or {}
        params["tenant_id"] = tenant_id  # Enforce injection

        # Enforce query layer security check
        self.validate_query_isolation(sql_str, params, tenant_id)

        shard_id, status, destination_shard_id = self.get_route_info(tenant_id)

        # Helper to execute on a single engine
        def _execute(engine: Engine) -> List[Dict[str, Any]]:
            with engine.connect() as conn:
                res = conn.execute(text(sql_str), params)
                if is_write:
                    conn.commit()
                    return []
                if res.returns_rows:
                    # Return list of dicts
                    keys = res.keys()
                    return [dict(zip(keys, row)) for row in res.fetchall()]
                return []

        # Route logic
        if is_write and status == "MIGRATING" and destination_shard_id is not None:
            # Dual-write phase: execute on BOTH source and destination shards
            logger.info(f"Dual-writing for tenant {tenant_id} to Shards {shard_id} and {destination_shard_id}")
            source_engine = self.get_shard_engine(shard_id)
            dest_engine = self.get_shard_engine(destination_shard_id)
            
            # Execute on source
            _execute(source_engine)
            # Execute on destination
            return _execute(dest_engine)
        else:
            # Standard route: if COMPLETED, use destination_shard_id, otherwise use shard_id
            target_shard_id = destination_shard_id if status == "COMPLETED" and destination_shard_id is not None else shard_id
            engine = self.get_shard_engine(target_shard_id)
            return _execute(engine)
