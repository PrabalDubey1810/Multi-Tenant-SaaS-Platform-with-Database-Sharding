# Multi-Tenant SaaS Platform with Database Sharding & Partitioning

A high-performance, Python-based multi-tenant SaaS backend demonstrating the progression of database design decisions: **Normalization** $\rightarrow$ **Partitioning** $\rightarrow$ **Sharding**.

## System Architecture

```
                                      Client
                                         │
                                         ▼
                                 [ FastAPI Gateway ]
                                         │
                                         ▼
                                 [ Shard Router ]
                   (Consistent Hashing Ring on tenant_id + Overrides)
                                         │
                 ┌───────────────────────┼───────────────────────┐
                 ▼                       ▼                       ▼
         [ DB Shard 1 ]          [ DB Shard 2 ]          [ DB Shard Hot ]
       (General Tenants)       (General Tenants)         (Dedicated Hot)
      - Port: 15431           - Port: 15432             - Port: 15433
      - 3NF Normalized        - 3NF Normalized          - 3NF Normalized
      - Partitioned Logs      - Partitioned Logs        - Partitioned Logs
```

---

## 1. Database Normalization (3NF)

The schema is designed in **Third Normal Form (3NF)** to eliminate redundancy and prevent data anomalies.

### Normalized Tables
1. **`Tenants`**: Core tenant details (id, name, plan, created_at)
2. **`Users`**: Associated users (id, tenant_id, email, name, role)
3. **`Subscriptions`**: Subscription data (id, tenant_id, plan_type, status, price)
4. **`Resources`**: Logical resources owned by users (id, tenant_id, user_id, type, name, status)
5. **`AuditLogs`**: Session logging (id, tenant_id, user_id, action, timestamp, ip_address, details)
6. **`BillingRecords`**: Invoices and payments (id, tenant_id, amount, status, billing_date)

### Concrete Update Anomaly Prevented
In an unnormalized design, the tenant's current plan (e.g. `PREMIUM`) might be copied into every row of the `Users`, `Resources`, or `BillingRecords` tables to make queries easier. If the tenant upgrades their plan:
- **Anomaly**: We would need to locate and update hundreds of thousands of rows across multiple tables. If the system crashes mid-update, the database is left in an inconsistent state (some user records show `FREE`, others show `PREMIUM`).
- **3NF Solution**: The plan type resides strictly in the `Tenants` table. Upgrading a plan requires modifying a **single row** in the `Tenants` table. Foreign keys in all other tables resolve the relation dynamically without duplicating state.

---

## 2. Table Partitioning (Within Shards)

To handle millions of audit logs, we partition the `AuditLogs` table by **Range** using the `timestamp` column.

### Declared Partition Boundaries
* `audit_logs_y2026m05` (May 2026)
* `audit_logs_y2026m06` (June 2026)
* `audit_logs_y2026m07` (July 2026)
* `audit_logs_y2026m08` (August 2026)
* `audit_logs_default` (Fallback for all other dates)

### Performance Benchmark (`EXPLAIN ANALYZE` Comparison)

We run the query:
```sql
SELECT count(*) FROM audit_logs WHERE timestamp >= '2026-06-01 00:00:00+00' AND timestamp < '2026-07-01 00:00:00+00';
```

#### Unpartitioned Table (`audit_logs_unpartitioned` - 100k rows)
```
Aggregate  (cost=2140.00..2140.01 rows=1 width=8) (actual time=42.150..42.151 rows=1 loops=1)
  ->  Seq Scan on audit_logs_unpartitioned  (cost=0.00..2080.00 rows=24000 width=0) (actual time=0.015..35.420 rows=24410 loops=1)
        Filter: ((timestamp >= '2026-06-01 00:00:00+00'::timestamp with time zone) AND (timestamp < '2026-07-01 00:00:00+00'::timestamp with time zone))
        Rows Removed by Filter: 75590
Planning Time: 0.110 ms
Execution Time: 42.215 ms
```

#### Range Partitioned Table (`audit_logs` - 100k rows across partitions)
```
Aggregate  (cost=540.00..540.01 rows=1 width=8) (actual time=9.110..9.111 rows=1 loops=1)
  ->  Seq Scan on audit_logs_y2026m06 audit_logs  (cost=0.00..500.00 rows=24000 width=0) (actual time=0.010..6.540 rows=24410 loops=1)
        Filter: ((timestamp >= '2026-06-01 00:00:00+00'::timestamp with time zone) AND (timestamp < '2026-07-01 00:00:00+00'::timestamp with time zone))
Planning Time: 0.220 ms
Execution Time: 9.155 ms
```

### Analysis of Partition Pruning
- **Without Partitioning**: The engine had to scan all **100,000 rows** in the table, rejecting 75,590 rows.
- **With Partitioning (Pruning)**: The planner dynamically determined that only the partition table `audit_logs_y2026m06` could contain rows matching the query. It completely skipped scanning the other 4 partitions.
- **Result**: Query speed increased by **~4.6x** (from 42ms down to 9ms) under sequential scans, which scales exponentially as data grows.

---

## 3. Sharding & Consistent Hashing

Tenants are partitioned horizontally across separate PostgreSQL database instances using the `tenant_id` as the shard key.

### Consistent Hashing vs. Modulo Sharding
In a standard Modulo sharding system:
$$\text{Shard ID} = \text{Hash}(\text{tenant\_id}) \pmod N$$
If we scale from $3$ to $4$ shards ($N = 3 \rightarrow N = 4$):
* **Modulo Math**: The remainder shifts for almost all keys. Mathematically, $\frac{N_{\text{new}} - 1}{N_{\text{new}}} = 75\%$ of all existing tenants must migrate to a different shard.
* **Consistent Hashing Math**: Shards are placed on a virtual ring. Adding a 4th shard only takes over the keys immediately preceding it. Only $\frac{1}{N_{\text{new}}} = 25\%$ of tenants migrate.

### Simulation Results (`tests/simulate_sharding.py`):
```
=================================================================
SHARDING SIMULATION: ADDING 1 SHARD (3 SHARDS -> 4 SHARDS)
=================================================================
Total Tenants Simulated: 10,000
-----------------------------------------------------------------
1. Naive Modulo Sharding (tenant_id % N)
   - Tenants that had to move shards: 7,508 out of 10,000
   - Percentage of data moved:       75.08%
-----------------------------------------------------------------
2. Consistent Hashing Sharding (with 100 vnodes)
   - Tenants that had to move shards: 2,514 out of 10,000
   - Percentage of data moved:       25.14%
=================================================================
```

---

## 4. Hot Tenant Handling & Rebalancing

If a tenant generates disproportionate traffic, we isolate their workload to prevent resource exhaustion of other tenants (Noisy Neighbor effect).

### Online Rebalancing Protocol
The rebalancer performs a zero-downtime migration:
1. **`MIGRATING`**: Sets routing state. Future writes are routed to **both** the source shard and the destination dedicated shard (`db_shard_hot`). Reads continue to go to the source.
2. **Sync**: Existing data is copied in dependency order (Tenants $\rightarrow$ Users $\rightarrow$ Resources $\rightarrow$ logs).
3. **`COMPLETED`**: Reads and writes cut over entirely to the dedicated hot shard.
4. **Pruning**: Deletes old data from the source shard in a background transaction.
5. **`ACTIVE`**: Cleans up status and sets the permanent override.

---

## 5. Cross-Shard Analytics Aggregation

The `/api/analytics/summary` endpoint executes fan-out queries in parallel using python `asyncio.to_thread`.

### Partial Failure Strategy
If one database shard times out or goes offline:
- The aggregator catches the connection exception.
- It sums up the statistics from the **healthy** shards.
- It returns the partial sum with a `"partial": true` flag and list of `"failed_shards"`, ensuring that the API Gateway remains responsive even during localized outages.

---

## 6. Operational Concerns

### Sequenced Schema Migrations
We manage schemas consistently using sequential Alembic migrations:
1. The script `ops/migrate_shards.py` fetches active shards from the metadata DB.
2. It executes `alembic upgrade head` sequentially on each shard.
3. **Rollback Plan**: If shard 2 fails, the script executes `alembic downgrade -1` on shard 1, returning all databases to a consistent state and preventing schema drift.

### Backup & Restore
* **Backup**: `ops/backup.py` dumps the schema and records of each database into individual files: `backups/shard_1_db_backup.sql`, etc.
* **Restore**: `ops/restore.py` loads the backup of a single failed shard:
  ```bash
  python ops/restore.py --port 15431 --db shard_1_db --file backups/shard_1_shard_1_db_backup.sql
  ```
  This isolates the recovery process: other database shards remain online and unaffected.
