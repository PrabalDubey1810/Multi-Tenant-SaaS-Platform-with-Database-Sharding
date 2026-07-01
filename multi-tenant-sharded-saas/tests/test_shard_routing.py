import pytest
from router.consistent_hash import ConsistentHashRing
from router.shard_router import ShardRouter

def test_consistent_hash_ring_routing():
    # Arrange: Setup ring with shards 1 and 2
    ring = ConsistentHashRing(nodes=[1, 2], vnodes=50)
    
    # Act: Map 10 tenants
    tenant_ids = [f"tenant-{i}" for i in range(10)]
    mapping_1 = {t: ring.get_node(t) for t in tenant_ids}
    
    # Assert: Assert that routing is consistent (multiple runs yield same shard)
    mapping_2 = {t: ring.get_node(t) for t in tenant_ids}
    assert mapping_1 == mapping_2

def test_consistent_hash_ring_add_remove():
    ring = ConsistentHashRing(nodes=[1, 2], vnodes=50)
    t_id = "test-tenant-123"
    
    initial_shard = ring.get_node(t_id)
    assert initial_shard in [1, 2]
    
    # Add shard 3
    ring.add_node(3)
    after_add_shard = ring.get_node(t_id)
    assert after_add_shard in [1, 2, 3]
    
    # Remove shard 3
    ring.remove_node(3)
    after_remove_shard = ring.get_node(t_id)
    assert after_remove_shard == initial_shard

def test_query_isolation_validation():
    router = ShardRouter()
    tenant_id = "tenant-a"
    
    # Valid query
    sql_valid = "SELECT * FROM users WHERE tenant_id = :tenant_id"
    params_valid = {"tenant_id": tenant_id}
    
    # This should not raise any exceptions
    router.validate_query_isolation(sql_valid, params_valid, tenant_id)
    
    # Invalid 1: Missing tenant_id parameter
    with pytest.raises(PermissionError) as exc_info:
        router.validate_query_isolation("SELECT * FROM users WHERE tenant_id = :tenant_id", {}, tenant_id)
    assert "tenant_id' parameter missing" in str(exc_info.value)
    
    # Invalid 2: Mismatched tenant_id
    with pytest.raises(PermissionError) as exc_info:
        router.validate_query_isolation(
            "SELECT * FROM users WHERE tenant_id = :tenant_id", 
            {"tenant_id": "tenant-b"}, 
            tenant_id
        )
    assert "does not match authorized tenant" in str(exc_info.value)
    
    # Invalid 3: SQL does not reference tenant_id column
    with pytest.raises(PermissionError) as exc_info:
        router.validate_query_isolation(
            "SELECT * FROM users", 
            {"tenant_id": tenant_id}, 
            tenant_id
        )
    assert "does not contain filtering on 'tenant_id'" in str(exc_info.value)
