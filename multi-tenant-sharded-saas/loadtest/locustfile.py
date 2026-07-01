import random
import uuid
from locust import HttpUser, task, between

class SaaSUser(HttpUser):
    wait_time = between(1, 3)

    def on_start(self):
        """Pre-registers a tenant and a user for this session."""
        self.tenant_name = f"Locust Tenant {uuid.uuid4().hex[:6]}"
        self.plan = random.choice(["FREE", "PREMIUM", "ENTERPRISE"])
        
        # 1. Create Tenant
        response = self.client.post("/api/tenants", json={"name": self.tenant_name, "plan": self.plan})
        if response.status_code == 201:
            self.tenant_id = response.json()["id"]
        else:
            self.tenant_id = None
            return

        # 2. Create an admin user for the tenant
        user_response = self.client.post(
            f"/api/tenants/{self.tenant_id}/users",
            json={
                "email": f"admin@{self.tenant_name.replace(' ', '').lower()}.com",
                "name": "Locust Admin",
                "role": "ADMIN"
            }
        )
        if user_response.status_code == 201:
            self.user_id = user_response.json()["id"]
        else:
            self.user_id = None

    @task(3)
    def view_tenant_details(self):
        """Fetches the details of the active tenant."""
        if self.tenant_id:
            self.client.get(f"/api/tenants/{self.tenant_id}")

    @task(2)
    def manage_resources(self):
        """Simulates listing and creating virtual resources (like databases or VMs)."""
        if not self.tenant_id or not self.user_id:
            return
            
        # Get existing resources
        self.client.get(f"/api/tenants/{self.tenant_id}/resources")
        
        # Create a new resource occasionally
        if random.random() < 0.3:
            self.client.post(
                f"/api/tenants/{self.tenant_id}/resources",
                json={
                    "user_id": self.user_id,
                    "type": random.choice(["VM", "DATABASE", "STORAGE"]),
                    "name": f"Resource-{random.randint(100, 999)}"
                }
            )

    @task(1)
    def query_audit_logs(self):
        """Queries the partitioned audit logs for a specific date range."""
        if not self.tenant_id:
            return
            
        # Trigger an audit log creation first
        if self.user_id and random.random() < 0.5:
            self.client.post(
                f"/api/tenants/{self.tenant_id}/audit_logs",
                json={
                    "user_id": self.user_id,
                    "action": "API_ACTIVITY",
                    "ip_address": f"192.168.1.{random.randint(1, 254)}",
                    "details": "{'client': 'locust'}",
                    "timestamp": "2026-07-01T12:00:00Z"
                }
            )
            
        # Query audit logs for June/July 2026
        self.client.get(
            f"/api/tenants/{self.tenant_id}/audit_logs?start_date=2026-07-01T00:00:00Z&end_date=2026-07-02T23:59:59Z"
        )

    @task(1)
    def run_global_analytics(self):
        """Calls the cross-shard analytics summary endpoint."""
        self.client.get("/api/analytics/summary")
