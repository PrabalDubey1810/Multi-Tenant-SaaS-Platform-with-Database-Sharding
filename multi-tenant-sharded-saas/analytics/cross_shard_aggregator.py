import asyncio
import logging
from typing import Dict, List, Any, Tuple
from sqlalchemy import text
from router.shard_router import ShardRouter

logger = logging.getLogger(__name__)

class CrossShardAggregator:
    def __init__(self):
        self.router = ShardRouter()

    async def _query_single_shard(self, shard_id: int, query_str: str, params: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Executes a query on a single shard using asyncio.to_thread to run synchronously without blocking the event loop."""
        def sync_query():
            engine = self.router.get_shard_engine(shard_id)
            with engine.connect() as conn:
                res = conn.execute(text(query_str), params)
                if res.returns_rows:
                    keys = res.keys()
                    return [dict(zip(keys, row)) for row in res.fetchall()]
                return []
        
        return await asyncio.to_thread(sync_query)

    async def aggregate_global_stats(self, timeout: float = 3.0) -> Dict[str, Any]:
        """
        Queries all active shards in parallel to build a global system summary.
        Aggregates:
        - Total tenants
        - Total users
        - Total resources
        - Total revenue (paid billing records)
        
        Handles timeouts and partial failures gracefully.
        """
        # Ensure router shards are loaded
        self.router.reload_shards()
        shards = self.router.shard_engines.copy()

        # Build list of active shard names for display/tracking
        shard_names = {}
        with self.router.metadata_engine.connect() as conn:
            rows = conn.execute(text("SELECT id, name FROM shard_instances WHERE active = TRUE")).fetchall()
            for r in rows:
                shard_names[r[0]] = r[1]

        # Queries to run
        tenant_query = "SELECT COUNT(*) as count FROM tenants"
        user_query = "SELECT COUNT(*) as count FROM users"
        resource_query = "SELECT COUNT(*) as count FROM resources"
        revenue_query = "SELECT COALESCE(SUM(amount), 0) as revenue FROM billing_records WHERE status = 'PAID'"

        # Combined query to run in one transaction per shard (saves round-trips)
        combined_query = """
            SELECT 
                (SELECT COUNT(*) FROM tenants) as tenant_count,
                (SELECT COUNT(*) FROM users) as user_count,
                (SELECT COUNT(*) FROM resources) as resource_count,
                (SELECT COALESCE(SUM(amount), 0) FROM billing_records WHERE status = 'PAID') as total_revenue
        """

        tasks = {}
        for shard_id in shards.keys():
            # Create a task with a timeout for each shard
            coro = self._query_single_shard(shard_id, combined_query, {})
            tasks[shard_id] = asyncio.create_task(asyncio.wait_for(coro, timeout=timeout))

        # Run all queries concurrently
        results = await asyncio.gather(*tasks.values(), return_exceptions=True)

        # Process and aggregate results
        total_tenants = 0
        total_users = 0
        total_resources = 0
        total_revenue = 0.0

        failed_shards = []
        partial_failure = False

        for i, shard_id in enumerate(tasks.keys()):
            res = results[i]
            s_name = shard_names.get(shard_id, f"shard_{shard_id}")

            if isinstance(res, Exception):
                logger.error(f"Error querying shard {s_name}: {res}")
                failed_shards.append(s_name)
                partial_failure = True
            elif res and len(res) > 0:
                row = res[0]
                total_tenants += row.get("tenant_count", 0)
                total_users += row.get("user_count", 0)
                total_resources += row.get("resource_count", 0)
                total_revenue += float(row.get("total_revenue", 0.0))
            else:
                # Returned empty results, treat as partial failure/empty shard
                logger.warning(f"Shard {s_name} returned empty results.")

        return {
            "partial": partial_failure,
            "failed_shards": failed_shards,
            "aggregates": {
                "total_tenants": total_tenants,
                "total_users": total_users,
                "total_resources": total_resources,
                "total_revenue": total_revenue
            }
        }
