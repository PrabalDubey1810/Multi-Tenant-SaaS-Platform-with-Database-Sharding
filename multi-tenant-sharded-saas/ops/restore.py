import os
import sys
import argparse
import subprocess
import logging

# Setup logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

def run_restore(host: str, port: int, db_name: str, file_path: str):
    if not os.path.exists(file_path):
        logger.error(f"Backup file not found: {file_path}")
        sys.exit(1)
        
    logger.info(f"Restoring database {db_name} at {host}:{port} from {file_path}...")
    
    env = os.environ.copy()
    env["PGPASSWORD"] = "postgres_password"
    
    # Run the backup file through psql
    cmd = [
        "psql",
        "-h", host,
        "-p", str(port),
        "-U", "postgres",
        "-d", db_name,
        "-f", file_path
    ]
    
    try:
        res = subprocess.run(cmd, env=env, check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        logger.info(f"Database {db_name} successfully restored!")
    except subprocess.CalledProcessError as e:
        logger.error(f"Failed to restore database {db_name}: {e.stderr.decode('utf-8')}")
        sys.exit(1)

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Restore a single sharded database from a SQL dump.")
    parser.add_argument("--host", default="localhost", help="Database host (default: localhost)")
    parser.add_argument("--port", type=int, required=True, help="Database port (e.g. 15431)")
    parser.add_argument("--db", required=True, help="Database name (e.g. shard_1_db)")
    parser.add_argument("--file", required=True, help="Path to backup SQL file")
    
    args = parser.parse_args()
    run_restore(args.host, args.port, args.db, args.file)
