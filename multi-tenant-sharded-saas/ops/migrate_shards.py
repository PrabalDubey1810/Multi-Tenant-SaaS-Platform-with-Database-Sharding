import os
import sys
import logging
from alembic.config import Config
from alembic import command
from sqlalchemy import create_engine, text

# Set up logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

# Add parent directory to path so we can run from within ops/
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

METADATA_DB_URL = os.getenv(
    "METADATA_DB_URL", 
    "postgresql://postgres:postgres_password@localhost:15430/metadata_db"
)

def get_active_shards():
    """Fetches all active shards from the metadata database."""
    engine = create_engine(METADATA_DB_URL)
    with engine.connect() as conn:
        # Check if table exists
        table_exists = conn.execute(text("""
            SELECT EXISTS (
                SELECT FROM information_schema.tables 
                WHERE table_name = 'shard_instances'
            )
        """)).scalar()
        
        if not table_exists:
            logger.warning("shard_instances table does not exist in metadata DB. Is the router initialized?")
            return []

        rows = conn.execute(
            text("SELECT id, name, host, port, db_name FROM shard_instances WHERE active = TRUE")
        ).fetchall()
        
        return [dict(row._mapping) for row in rows]

def run_migrations():
    """Runs upgrade head on all active shards, rolling back if any shard fails."""
    shards = get_active_shards()
    if not shards:
        logger.error("No active shards found to migrate.")
        sys.exit(1)

    logger.info(f"Discovered {len(shards)} active shards to migrate.")
    alembic_ini_path = os.path.abspath(os.path.join(os.path.dirname(__file__), "../alembic.ini"))
    
    successful_shards = []
    failed = False
    error_msg = ""

    for shard in shards:
        # Construct the connection string for this shard
        host = shard["host"]
        # If run inside docker and environment specifies, we can adapt, but standard local runner connects via host/port
        db_url = f"postgresql://postgres:postgres_password@{host}:{shard['port']}/{shard['db_name']}"
        
        logger.info(f"Applying migrations to Shard: {shard['name']} ({host}:{shard['port']})")
        
        try:
            # Create Alembic config
            alembic_cfg = Config(alembic_ini_path)
            alembic_cfg.set_main_option("sqlalchemy.url", db_url)
            
            # Execute Alembic Upgrade Head
            command.upgrade(alembic_cfg, "head")
            successful_shards.append(shard)
            logger.info(f"Successfully migrated Shard: {shard['name']}")
        except Exception as e:
            failed = True
            error_msg = str(e)
            logger.error(f"Migration FAILED on Shard: {shard['name']}. Error: {e}")
            break

    # Rollback if any shard migration failed
    if failed:
        logger.error("Initiating rollback plan for successfully migrated shards...")
        for shard in successful_shards:
            host = shard["host"]
            db_url = f"postgresql://postgres:postgres_password@{host}:{shard['port']}/{shard['db_name']}"
            
            logger.info(f"Rolling back Shard: {shard['name']}")
            try:
                alembic_cfg = Config(alembic_ini_path)
                alembic_cfg.set_main_option("sqlalchemy.url", db_url)
                
                # Downgrade by 1 step (restoring previous state)
                command.downgrade(alembic_cfg, "-1")
                logger.info(f"Successfully rolled back Shard: {shard['name']}")
            except Exception as rollback_err:
                logger.error(f"Failed to rollback Shard {shard['name']}! Database is in inconsistent state: {rollback_err}")
        
        logger.error(f"Migration execution aborted due to error: {error_msg}")
        sys.exit(1)

    logger.info("All shards successfully migrated and consistent!")

if __name__ == "__main__":
    run_migrations()
