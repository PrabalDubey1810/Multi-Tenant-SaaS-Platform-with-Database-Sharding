import os
import sys
import subprocess
import logging
from sqlalchemy import create_engine, text

# Setup logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

# Add parent directory to path so we can import router
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

METADATA_DB_URL = os.getenv(
    "METADATA_DB_URL", 
    "postgresql://postgres:postgres_password@localhost:15430/metadata_db"
)

BACKUP_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "../backups"))

def ensure_backup_dir():
    if not os.path.exists(BACKUP_DIR):
        os.makedirs(BACKUP_DIR)
        logger.info(f"Created backup directory: {BACKUP_DIR}")

def run_backup():
    ensure_backup_dir()
    
    # 1. Back up Metadata DB
    logger.info("Backing up Metadata Database...")
    metadata_file = os.path.join(BACKUP_DIR, "metadata_db_backup.sql")
    
    env = os.environ.copy()
    env["PGPASSWORD"] = "postgres_password"
    
    cmd_meta = [
        "pg_dump",
        "-h", "localhost",
        "-p", "15430",
        "-U", "postgres",
        "-d", "metadata_db",
        "-F", "p",  # Plain text format
        "-f", metadata_file,
        "--clean"  # Include DROP commands
    ]
    
    try:
        subprocess.run(cmd_meta, env=env, check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        logger.info(f"Metadata DB backup saved to {metadata_file}")
    except subprocess.CalledProcessError as e:
        logger.error(f"Failed to back up Metadata DB: {e.stderr.decode('utf-8')}")

    # 2. Back up Shards
    engine = create_engine(METADATA_DB_URL)
    shards = []
    try:
        with engine.connect() as conn:
            rows = conn.execute(text("SELECT name, host, port, db_name FROM shard_instances WHERE active = TRUE")).fetchall()
            shards = [dict(row._mapping) for row in rows]
    except Exception as e:
        logger.error(f"Could not fetch active shards from metadata database: {e}")
        return

    for shard in shards:
        name = shard["name"]
        host = shard["host"]
        port = str(shard["port"])
        db = shard["db_name"]
        
        logger.info(f"Backing up Shard: {name} ({db} at {host}:{port})...")
        backup_file = os.path.join(BACKUP_DIR, f"{name}_{db}_backup.sql")
        
        cmd_shard = [
            "pg_dump",
            "-h", "localhost",  # Always connect via localhost port mappings on host
            "-p", port,
            "-U", "postgres",
            "-d", db,
            "-F", "p",
            "-f", backup_file,
            "--clean"
        ]
        
        try:
            subprocess.run(cmd_shard, env=env, check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            logger.info(f"Backup for {name} saved to {backup_file}")
        except subprocess.CalledProcessError as e:
            logger.error(f"Failed to back up Shard {name}: {e.stderr.decode('utf-8')}")

if __name__ == "__main__":
    run_backup()
