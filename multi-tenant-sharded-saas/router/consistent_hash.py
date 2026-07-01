import hashlib
import bisect
from typing import List, Dict, Union, Optional

class ConsistentHashRing:
    def __init__(self, nodes: Optional[List[int]] = None, vnodes: int = 100):
        """
        Initializes the Consistent Hash Ring.
        
        :param nodes: A list of shard IDs (integers).
        :param vnodes: The number of virtual nodes per physical shard instance.
        """
        self.vnodes = vnodes
        self.ring: List[int] = []  # Sorted list of virtual node hashes
        self.hash_to_node: Dict[int, int] = {}  # Map virtual node hash -> physical shard ID
        self.nodes = set()

        if nodes:
            for node in nodes:
                self.add_node(node)

    def _hash(self, key: str) -> int:
        """Computes MD5 hash as an integer for a given string key."""
        return int(hashlib.md5(key.encode('utf-8')).hexdigest(), 16)

    def add_node(self, node_id: int) -> None:
        """Adds a physical shard node to the ring, creating vnodes virtual placements."""
        if node_id in self.nodes:
            return  # Node already exists
        
        self.nodes.add(node_id)
        for i in range(self.vnodes):
            vnode_name = f"shard-{node_id}-vnode-{i}"
            vnode_hash = self._hash(vnode_name)
            
            # Insert into sorted ring and mapping
            bisect.insort(self.ring, vnode_hash)
            self.hash_to_node[vnode_hash] = node_id

    def remove_node(self, node_id: int) -> None:
        """Removes a physical shard node and its virtual placements from the ring."""
        if node_id not in self.nodes:
            return
        
        self.nodes.remove(node_id)
        for i in range(self.vnodes):
            vnode_name = f"shard-{node_id}-vnode-{i}"
            vnode_hash = self._hash(vnode_name)
            
            # Find and remove from sorted ring
            idx = bisect.bisect_left(self.ring, vnode_hash)
            if idx < len(self.ring) and self.ring[idx] == vnode_hash:
                del self.ring[idx]
            
            # Remove from hash map
            self.hash_to_node.pop(vnode_hash, None)

    def get_node(self, key: str) -> Optional[int]:
        """
        Resolves a key (e.g. tenant_id) to its corresponding physical shard ID.
        
        :param key: The shard key (e.g., tenant_id string).
        :return: The resolved shard ID (int) or None if ring is empty.
        """
        if not self.ring:
            return None
        
        key_hash = self._hash(key)
        
        # Binary search for the first virtual node hash >= key_hash
        idx = bisect.bisect_right(self.ring, key_hash)
        
        # If key_hash is greater than all vnodes, wrap around to the first vnode
        if idx == len(self.ring):
            idx = 0
            
        target_vnode_hash = self.ring[idx]
        return self.hash_to_node[target_vnode_hash]
