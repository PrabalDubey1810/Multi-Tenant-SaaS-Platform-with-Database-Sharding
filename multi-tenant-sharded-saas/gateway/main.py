import asyncio
import uuid
import datetime
from typing import List, Dict, Any, Optional
from fastapi import FastAPI, HTTPException, Path, Query, status
from pydantic import BaseModel, EmailStr, Field

from router.shard_router import ShardRouter
from router.hot_tenant_detector import HotTenantDetector
from analytics.cross_shard_aggregator import CrossShardAggregator

# Initialize FastAPI App
app = FastAPI(
    title="Multi-Tenant Sharded SaaS API Gateway",
    description="A sharded PostgreSQL multi-tenant backend in FastAPI with consistent hashing and range partitioning.",
    version="1.0.0"
)

# Core Instances
router = ShardRouter()
detector = HotTenantDetector(threshold=100)  # Rebalances after 100 requests
aggregator = CrossShardAggregator()

@app.on_event("startup")
def startup_event():
    """Initializes shards and metadata DB schemas on startup."""
    router.init_shards()

# ==============================================================================
# PYDANTIC SCHEMAS
# ==============================================================================

class TenantCreate(BaseModel):
    name: str = Field(..., example="Acme Corp")
    plan: str = Field("FREE", example="FREE")  # FREE, PREMIUM, ENTERPRISE

class TenantResponse(BaseModel):
    id: str
    name: str
    plan: str
    created_at: datetime.datetime

class UserCreate(BaseModel):
    email: str = Field(..., example="admin@acme.com")
    name: str = Field(..., example="John Doe")
    role: str = Field("MEMBER", example="ADMIN")

class ResourceCreate(BaseModel):
    user_id: str
    type: str = Field(..., example="DATABASE")  # VM, DATABASE, STORAGE
    name: str = Field(..., example="Production DB")

class AuditLogCreate(BaseModel):
    user_id: str
    action: str = Field(..., example="CREATE_RESOURCE")
    ip_address: Optional[str] = Field(None, example="192.168.1.1")
    details: Optional[str] = Field(None, example="{'resource': 'DB-01'}")
    timestamp: datetime.datetime = Field(default_factory=datetime.datetime.utcnow)

class BillingCreate(BaseModel):
    amount: float = Field(..., example=99.99)
    status: str = Field("PENDING", example="PAID")  # PAID, PENDING, FAILED
    billing_date: datetime.datetime = Field(default_factory=datetime.datetime.utcnow)

class ShardCreate(BaseModel):
    name: str
    host: str
    port: int
    db_name: str

# ==============================================================================
# CLIENT TENANT ENDPOINTS
# ==============================================================================

@app.post("/api/tenants", response_model=TenantResponse, status_code=status.HTTP_201_CREATED)
def create_tenant(payload: TenantCreate):
    """
    Creates a new tenant. Generates a UUID, determines the physical database 
    shard via the consistent hash ring, and creates the tenant record on that shard.
    """
    tenant_id = str(uuid.uuid4())
    
    # Check which shard the hash ring resolves to
    shard_id = router.hash_ring.get_node(tenant_id)
    if shard_id is None:
        raise HTTPException(
            status_code=500, 
            detail="Consistent hash ring is empty. Shards must be registered first!"
        )
    
    # Save the tenant record directly on the resolved shard
    tenant_query = """
        INSERT INTO tenants (id, name, plan, created_at) 
        VALUES (:id, :name, :plan, :created_at)
    """
    now = datetime.datetime.utcnow()
    params = {
        "id": tenant_id,
        "name": payload.name,
        "plan": payload.plan,
        "created_at": now
    }
    
    try:
        router.execute_query(tenant_id, tenant_query, params, is_write=True)
        return {
            "id": tenant_id,
            "name": payload.name,
            "plan": payload.plan,
            "created_at": now
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to create tenant: {str(e)}")


@app.get("/api/tenants/{tenant_id}", response_model=Dict[str, Any])
def get_tenant(tenant_id: str):
    """Fetches a tenant's details from its designated database shard."""
    detector.track_request(tenant_id)
    query = "SELECT id, name, plan, created_at FROM tenants WHERE id = :tenant_id"
    
    try:
        rows = router.execute_query(tenant_id, query, {"tenant_id": tenant_id})
        if not rows:
            raise HTTPException(status_code=404, detail="Tenant not found")
        return rows[0]
    except PermissionError as pe:
        raise HTTPException(status_code=403, detail=str(pe))
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/api/tenants/{tenant_id}/users", status_code=status.HTTP_201_CREATED)
def create_user(tenant_id: str, payload: UserCreate):
    """Creates a user inside a tenant's shard."""
    detector.track_request(tenant_id)
    user_id = str(uuid.uuid4())
    query = """
        INSERT INTO users (id, tenant_id, email, name, role, created_at)
        VALUES (:id, :tenant_id, :email, :name, :role, :created_at)
    """
    now = datetime.datetime.utcnow()
    params = {
        "id": user_id,
        "tenant_id": tenant_id,
        "email": payload.email,
        "name": payload.name,
        "role": payload.role,
        "created_at": now
    }
    try:
        router.execute_query(tenant_id, query, params, is_write=True)
        return {"id": user_id, **payload.dict(), "created_at": now}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/tenants/{tenant_id}/users", response_model=List[Dict[str, Any]])
def list_users(tenant_id: str):
    """Lists all users belonging to a tenant."""
    detector.track_request(tenant_id)
    query = "SELECT id, email, name, role, created_at FROM users WHERE tenant_id = :tenant_id"
    try:
        return router.execute_query(tenant_id, query, {"tenant_id": tenant_id})
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/api/tenants/{tenant_id}/resources", status_code=status.HTTP_201_CREATED)
def create_resource(tenant_id: str, payload: ResourceCreate):
    """Creates a resource (e.g. database, server) in the tenant's database shard."""
    detector.track_request(tenant_id)
    resource_id = str(uuid.uuid4())
    query = """
        INSERT INTO resources (id, tenant_id, user_id, type, name, status, created_at)
        VALUES (:id, :tenant_id, :user_id, :type, :name, 'RUNNING', :created_at)
    """
    now = datetime.datetime.utcnow()
    params = {
        "id": resource_id,
        "tenant_id": tenant_id,
        "user_id": payload.user_id,
        "type": payload.type,
        "name": payload.name,
        "created_at": now
    }
    try:
        router.execute_query(tenant_id, query, params, is_write=True)
        return {"id": resource_id, **payload.dict(), "status": "RUNNING", "created_at": now}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/tenants/{tenant_id}/resources")
def list_resources(tenant_id: str):
    """Lists all resources for a tenant."""
    detector.track_request(tenant_id)
    query = "SELECT id, user_id, type, name, status, created_at FROM resources WHERE tenant_id = :tenant_id"
    try:
        return router.execute_query(tenant_id, query, {"tenant_id": tenant_id})
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/api/tenants/{tenant_id}/audit_logs", status_code=status.HTTP_201_CREATED)
def create_audit_log(tenant_id: str, payload: AuditLogCreate):
    """
    Inserts a row into the audit_logs partitioned table.
    Postgres routes this insert to the correct partition table based on the timestamp.
    """
    detector.track_request(tenant_id)
    query = """
        INSERT INTO audit_logs (tenant_id, user_id, action, timestamp, ip_address, details)
        VALUES (:tenant_id, :user_id, :action, :timestamp, :ip_address, :details)
    """
    params = {
        "tenant_id": tenant_id,
        "user_id": payload.user_id,
        "action": payload.action,
        "timestamp": payload.timestamp,
        "ip_address": payload.ip_address,
        "details": payload.details
    }
    try:
        router.execute_query(tenant_id, query, params, is_write=True)
        return {"message": "Audit log recorded", "timestamp": payload.timestamp}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/tenants/{tenant_id}/audit_logs")
def list_audit_logs(
    tenant_id: str,
    start_date: datetime.datetime = Query(..., example="2026-06-01T00:00:00Z"),
    end_date: datetime.datetime = Query(..., example="2026-06-30T23:59:59Z")
):
    """
    Queries audit logs in a specific date range.
    Queries with date ranges trigger partition pruning, ignoring irrelevant table partitions.
    """
    detector.track_request(tenant_id)
    query = """
        SELECT id, user_id, action, timestamp, ip_address, details 
        FROM audit_logs 
        WHERE tenant_id = :tenant_id AND timestamp >= :start_date AND timestamp <= :end_date
    """
    params = {
        "tenant_id": tenant_id,
        "start_date": start_date,
        "end_date": end_date
    }
    try:
        return router.execute_query(tenant_id, query, params)
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/api/tenants/{tenant_id}/billing", status_code=status.HTTP_201_CREATED)
def create_billing(tenant_id: str, payload: BillingCreate):
    """Records billing information."""
    detector.track_request(tenant_id)
    billing_id = str(uuid.uuid4())
    query = """
        INSERT INTO billing_records (id, tenant_id, amount, status, billing_date)
        VALUES (:id, :tenant_id, :amount, :status, :billing_date)
    """
    params = {
        "id": billing_id,
        "tenant_id": tenant_id,
        "amount": payload.amount,
        "status": payload.status,
        "billing_date": payload.billing_date
    }
    try:
        router.execute_query(tenant_id, query, params, is_write=True)
        return {"id": billing_id, **payload.dict()}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

# ==============================================================================
# GLOBAL ANALYTICS ENDPOINTS (CROSS-SHARD)
# ==============================================================================

@app.get("/api/analytics/summary")
async def get_global_summary(timeout: float = Query(3.0, description="Query timeout in seconds")):
    """
    Executes a parallel query fan-out across all database shards.
    Combines totals and handles timeouts or single shard failure gracefully.
    """
    try:
        summary = await aggregator.aggregate_global_stats(timeout=timeout)
        return summary
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to fetch global analytics: {str(e)}")

# ==============================================================================
# ADMIN / MANAGEMENT ENDPOINTS
# ==============================================================================

@app.post("/admin/shards", status_code=status.HTTP_201_CREATED)
def register_shard(payload: ShardCreate):
    """Registers a new database shard dynamically and updates the hash ring."""
    query = """
        INSERT INTO shard_instances (name, host, port, db_name, active)
        VALUES (:name, :host, :port, :db_name, TRUE)
        ON CONFLICT (name) DO UPDATE SET 
            host = :host,
            port = :port,
            db_name = :db_name,
            active = TRUE
    """
    params = payload.dict()
    try:
        with router.metadata_engine.connect() as conn:
            conn.execute(text(query), params)
            conn.commit()
        
        # Reload router config to rebuild consistent hashing ring
        router.reload_shards()
        return {"message": f"Shard {payload.name} registered and loaded."}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/admin/shards/{shard_id}/health")
def get_shard_health(shard_id: int):
    """Checks the health and current load statistics of a database shard."""
    try:
        engine = router.get_shard_engine(shard_id)
        start_time = time.time()
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        latency_ms = (time.time() - start_time) * 1000

        # Query stats
        with engine.connect() as conn:
            tenant_count = conn.execute(text("SELECT COUNT(*) FROM tenants")).scalar()
            user_count = conn.execute(text("SELECT COUNT(*) FROM users")).scalar()
            conn_count = conn.execute(text("SELECT COUNT(*) FROM pg_stat_activity")).scalar()

        return {
            "shard_id": shard_id,
            "status": "HEALTHY",
            "latency_ms": round(latency_ms, 2),
            "stats": {
                "tenant_count": tenant_count,
                "user_count": user_count,
                "active_connections": conn_count
            }
        }
    except Exception as e:
        return {
            "shard_id": shard_id,
            "status": "UNHEALTHY",
            "error": str(e)
        }


@app.post("/admin/tenants/{tenant_id}/rebalance")
def force_rebalance(tenant_id: str):
    """Manually triggers online rebalancing of a tenant to the dedicated hot shard."""
    # Check if tenant exists
    # We can check by running a query for the tenant name
    check_query = "SELECT name FROM tenants WHERE id = :tenant_id"
    try:
        rows = router.execute_query(tenant_id, check_query, {"tenant_id": tenant_id})
        if not rows:
            raise HTTPException(status_code=404, detail="Tenant does not exist on any shard.")
    except PermissionError as pe:
        raise HTTPException(status_code=403, detail=str(pe))
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Query error checking tenant: {str(e)}")

    # Trigger rebalance synchronously in the admin route
    success = detector.trigger_rebalance(tenant_id)
    if success:
        return {"message": f"Tenant {tenant_id} successfully rebalanced to dedicated Hot Shard."}
    else:
        raise HTTPException(status_code=500, detail="Rebalancing failed or tenant is already migrating.")
