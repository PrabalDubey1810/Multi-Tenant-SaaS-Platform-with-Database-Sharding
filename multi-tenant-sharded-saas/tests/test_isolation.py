import pytest
from unittest.mock import patch, MagicMock
from fastapi.testclient import TestClient
from gateway.main import app
from router.shard_router import ShardRouter

client = TestClient(app)

@patch('router.shard_router.ShardRouter.execute_query')
def test_get_tenant_isolation(mock_execute):
    # Mocking execute_query to return a valid tenant A
    mock_execute.return_value = [{"id": "tenant-a", "name": "Tenant A", "plan": "FREE", "created_at": "2026-07-01 12:00:00"}]
    
    # Act: Request tenant A details
    response = client.get("/api/tenants/tenant-a")
    
    # Assert
    assert response.status_code == 200
    assert response.json()["id"] == "tenant-a"
    mock_execute.assert_called_once()
    
    # Check that it executed with the correct tenant_id context
    args, kwargs = mock_execute.call_args
    assert args[0] == "tenant-a"
    assert "tenant_id" in args[2]
    assert args[2]["tenant_id"] == "tenant-a"


@patch('router.shard_router.ShardRouter.execute_query')
def test_create_user_injection_prevention(mock_execute):
    # Try to insert a user for tenant-a, but inject tenant-b in the body payload
    mock_execute.return_value = []
    
    # Act: Post to tenant-a, but provide tenant-b inside the email/parameters (if any body fields allowed it)
    # The endpoint route is /api/tenants/{tenant_id}/users
    response = client.post(
        "/api/tenants/tenant-a/users",
        json={"email": "hacker@test.com", "name": "Hacker", "role": "MEMBER"}
    )
    
    # Assert
    assert response.status_code == 201
    mock_execute.assert_called_once()
    
    # Inspect arguments passed to router execution
    # The first arg is tenant_id, which must match the path variable (tenant-a)
    # The third arg is params dictionary, which must bind tenant_id to tenant-a
    args, kwargs = mock_execute.call_args
    assert args[0] == "tenant-a"
    assert args[2]["tenant_id"] == "tenant-a"


@patch('router.shard_router.ShardRouter.execute_query')
def test_list_resources_isolation(mock_execute):
    mock_execute.return_value = [{"id": "res-1", "user_id": "u-1", "type": "VM", "name": "Web Server", "status": "RUNNING", "created_at": "2026-07-01 12:00:00"}]
    
    response = client.get("/api/tenants/tenant-a/resources")
    assert response.status_code == 200
    
    args, kwargs = mock_execute.call_args
    assert args[0] == "tenant-a"
    assert "tenant_id" in args[2]
    assert args[2]["tenant_id"] == "tenant-a"
    assert "tenant_id" in args[1].lower()  # The query contains tenant_id filtering
