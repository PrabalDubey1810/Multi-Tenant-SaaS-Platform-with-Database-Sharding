import hashlib
import bisect
from typing import List, Dict

# Simple consistent hash ring for simulation
class SimpleRing:
    def __init__(self, shards: List[int], vnodes: int = 100):
        self.vnodes = vnodes
        self.ring = []
        self.hash_to_shard = {}
        for s in shards:
            self.add_shard(s)

    def _hash(self, key: str) -> int:
        return int(hashlib.md5(key.encode('utf-8')).hexdigest(), 16)

    def add_shard(self, shard_id: int):
        for i in range(self.vnodes):
            v_name = f"shard-{shard_id}-vnode-{i}"
            h = self._hash(v_name)
            bisect.insort(self.ring, h)
            self.hash_to_shard[h] = shard_id

    def get_shard(self, tenant_id: str) -> int:
        h = self._hash(tenant_id)
        idx = bisect.bisect_right(self.ring, h)
        if idx == len(self.ring):
            idx = 0
        return self.hash_to_shard[self.ring[idx]]


def run_simulation():
    num_tenants = 10000
    tenants = [f"tenant-uuid-{i}" for i in range(num_tenants)]
    
    # -------------------------------------------------------------
    # Naive Modulo Sharding
    # -------------------------------------------------------------
    # Initially 3 shards (0, 1, 2)
    shards_initial = 3
    # Map tenants: shard_id = int_hash % shards
    def get_modulo_shard(tenant_id: str, num_shards: int) -> int:
        # Use an integer hash of the tenant_id
        h = int(hashlib.md5(tenant_id.encode('utf-8')).hexdigest(), 16)
        return h % num_shards

    modulo_mapping_initial = {t: get_modulo_shard(t, shards_initial) for t in tenants}

    # Add 4th shard (0, 1, 2, 3)
    shards_new = 4
    modulo_mapping_new = {t: get_modulo_shard(t, shards_new) for t in tenants}

    # Count how many tenants moved
    modulo_moved = sum(
        1 for t in tenants if modulo_mapping_initial[t] != modulo_mapping_new[t]
    )
    modulo_moved_pct = (modulo_moved / num_tenants) * 100

    # -------------------------------------------------------------
    # Consistent Hashing Sharding (100 vnodes per shard)
    # -------------------------------------------------------------
    # Initially 3 shards
    ring_initial = SimpleRing(shards=[1, 2, 3], vnodes=100)
    ch_mapping_initial = {t: ring_initial.get_shard(t) for t in tenants}

    # Add 4th shard
    ring_new = SimpleRing(shards=[1, 2, 3, 4], vnodes=100)
    ch_mapping_new = {t: ring_new.get_shard(t) for t in tenants}

    # Count how many tenants moved
    ch_moved = sum(
        1 for t in tenants if ch_mapping_initial[t] != ch_mapping_new[t]
    )
    ch_moved_pct = (ch_moved / num_tenants) * 100

    # -------------------------------------------------------------
    # Report Results
    # -------------------------------------------------------------
    print("=" * 65)
    print("SHARDING SIMULATION: ADDING 1 SHARD (3 SHARDS -> 4 SHARDS)")
    print("=" * 65)
    print(f"Total Tenants Simulated: {num_tenants}")
    print("-" * 65)
    print("1. Naive Modulo Sharding (tenant_id % N)")
    print(f"   - Tenants that had to move shards: {modulo_moved} out of {num_tenants}")
    print(f"   - Percentage of data moved:       {modulo_moved_pct:.2f}%")
    print(f"   - Mathematical expectation:        N_new / N_old is shifted (around 75.00%)")
    print("-" * 65)
    print("2. Consistent Hashing Sharding (with 100 vnodes)")
    print(f"   - Tenants that had to move shards: {ch_moved} out of {num_tenants}")
    print(f"   - Percentage of data moved:       {ch_moved_pct:.2f}%")
    print(f"   - Mathematical expectation:        1 / N_new (around 25.00%)")
    print("=" * 65)
    print("CONCLUSION:")
    print("Consistent hashing reduces data migration requirements by ~3x during scale-up")
    print("because it only re-maps keys that fall into the range of the newly added node,")
    print("whereas modulo sharding shifts the remainder of nearly all keys.")
    print("=" * 65)

if __name__ == "__main__":
    run_simulation()
