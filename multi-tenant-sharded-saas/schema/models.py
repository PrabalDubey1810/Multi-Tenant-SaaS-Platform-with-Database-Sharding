import datetime
from sqlalchemy import (
    Column,
    String,
    Integer,
    Boolean,
    DateTime,
    Numeric,
    ForeignKey,
    Text,
)
from sqlalchemy.orm import declarative_base

Base = declarative_base()

# ==============================================================================
# METADATA DATABASE SCHEMA
# ==============================================================================

class ShardInstance(Base):
    __tablename__ = "shard_instances"

    id = Column(Integer, primary_key=True, autoincrement=True)
    name = Column(String(50), unique=True, nullable=False)
    host = Column(String(100), nullable=False)
    port = Column(Integer, nullable=False)
    db_name = Column(String(50), nullable=False)
    active = Column(Boolean, default=True)

    def get_connection_url(self) -> str:
        """Returns SQLAlchemy connection URL for this shard."""
        return f"postgresql://postgres:postgres_password@{self.host}:{self.port}/{self.db_name}"

    def get_async_connection_url(self) -> str:
        """Returns asyncpg connection URL for this shard."""
        return f"postgresql+asyncpg://postgres:postgres_password@{self.host}:{self.port}/{self.db_name}"


class TenantRoute(Base):
    __tablename__ = "tenant_routes"

    tenant_id = Column(String(36), primary_key=True)
    shard_id = Column(Integer, ForeignKey("shard_instances.id"), nullable=True)
    status = Column(String(20), default="ACTIVE")  # ACTIVE, MIGRATING, COMPLETED
    destination_shard_id = Column(Integer, ForeignKey("shard_instances.id"), nullable=True)
    last_updated = Column(DateTime, default=datetime.datetime.utcnow, onupdate=datetime.datetime.utcnow)


# ==============================================================================
# SHARD DATABASE SCHEMA (3NF)
# ==============================================================================

class Tenant(Base):
    __tablename__ = "tenants"

    id = Column(String(36), primary_key=True)
    name = Column(String(100), nullable=False)
    plan = Column(String(50), nullable=False)  # FREE, PREMIUM, ENTERPRISE
    created_at = Column(DateTime, default=datetime.datetime.utcnow)


class User(Base):
    __tablename__ = "users"

    id = Column(String(36), primary_key=True)
    tenant_id = Column(String(36), ForeignKey("tenants.id", ondelete="CASCADE"), nullable=False)
    email = Column(String(100), nullable=False)
    name = Column(String(100), nullable=False)
    role = Column(String(50), nullable=False)  # ADMIN, MEMBER
    created_at = Column(DateTime, default=datetime.datetime.utcnow)


class Subscription(Base):
    __tablename__ = "subscriptions"

    id = Column(String(36), primary_key=True)
    tenant_id = Column(String(36), ForeignKey("tenants.id", ondelete="CASCADE"), nullable=False)
    plan_type = Column(String(50), nullable=False)
    status = Column(String(50), nullable=False)  # ACTIVE, EXPIRED, CANCELLED
    start_date = Column(DateTime, nullable=False)
    end_date = Column(DateTime, nullable=False)
    price = Column(Numeric(10, 2), nullable=False)


class Resource(Base):
    __tablename__ = "resources"

    id = Column(String(36), primary_key=True)
    tenant_id = Column(String(36), ForeignKey("tenants.id", ondelete="CASCADE"), nullable=False)
    user_id = Column(String(36), ForeignKey("users.id", ondelete="CASCADE"), nullable=False)
    type = Column(String(50), nullable=False)  # VM, DATABASE, STORAGE
    name = Column(String(100), nullable=False)
    status = Column(String(50), nullable=False)  # RUNNING, STOPPED
    created_at = Column(DateTime, default=datetime.datetime.utcnow)


class AuditLog(Base):
    """
    AuditLog is range-partitioned by timestamp.
    Because of declarative partitioning in PostgreSQL:
    - Primary key must include the partition key (timestamp).
    - We will define the base table in SQLAlchemy but manage DDL partitioning 
      explicitly via SQL scripts or Alembic op.execute.
    """
    __tablename__ = "audit_logs"

    id = Column(Integer, primary_key=True, autoincrement=True)
    tenant_id = Column(String(36), ForeignKey("tenants.id", ondelete="CASCADE"), nullable=False, primary_key=True)
    user_id = Column(String(36), ForeignKey("users.id", ondelete="CASCADE"), nullable=False)
    action = Column(String(255), nullable=False)
    timestamp = Column(DateTime, nullable=False, primary_key=True)
    ip_address = Column(String(45), nullable=True)
    details = Column(Text, nullable=True)


class BillingRecord(Base):
    __tablename__ = "billing_records"

    id = Column(String(36), primary_key=True)
    tenant_id = Column(String(36), ForeignKey("tenants.id", ondelete="CASCADE"), nullable=False)
    amount = Column(Numeric(10, 2), nullable=False)
    status = Column(String(50), nullable=False)  # PAID, PENDING, FAILED
    billing_date = Column(DateTime, nullable=False)
    invoice_url = Column(String(255), nullable=True)
