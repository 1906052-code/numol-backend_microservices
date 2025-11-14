# # /app/common/db/cassandra_connector.py

# from cassandra.cluster import Cluster
# # Add time module if not present
# import os, time 

# # Ensure CASSANDRA_HOST is correctly set to 'cassandra' (the service name)
# CASSANDRA_HOST = os.getenv("CASSANDRA_HOST", "cassandra") 
# CASSANDRA_KEYSPACE = os.getenv("CASSANDRA_KEYSPACE", "numol_users") 
# MAX_RETRIES = 60 # Retry for up to 60 attempts (e.g., 5 minutes at 5-second intervals)
# RETRY_DELAY = 5  # 5 seconds

# def get_cassandra_session():
#     cluster = Cluster([CASSANDRA_HOST]) 
#     session = None

#     for attempt in range(1, MAX_RETRIES + 1):
#         try:
#             # Connect to the cluster (this is the step that usually takes time)
#             session = cluster.connect()
            
#             # Try to set the keyspace
#             session.set_keyspace(CASSANDRA_KEYSPACE)
            
#             print(f"✅ Connected to Cassandra keyspace: {CASSANDRA_KEYSPACE} on attempt {attempt}")
#             return session
            
#         except Exception as e:
#             if attempt < MAX_RETRIES:
#                 # Use time.sleep for synchronous startup delay
#                 print(f"❌ Cassandra not ready (attempt {attempt}/{MAX_RETRIES}): {e}. Retrying in {RETRY_DELAY}s...")
#                 time.sleep(RETRY_DELAY) 
#             else:
#                 # If all retries fail, raise the final exception
#                 raise Exception(f"Failed to connect to Cassandra after {MAX_RETRIES} retries") from e

# # NOTE: If your application uses separate threads or processes for initial connection, 
# # you might need to ensure 'time.sleep' is not blocking other critical startup tasks.









# =============================schema auto generation================================

# /app/common/db/cassandra_connector.py

from cassandra.cluster import Cluster
from cassandra import ConsistencyLevel
from cassandra.query import SimpleStatement
from uuid import UUID
import os, time

# =====================================================================
#                     BASIC CONNECTION CONFIGURATION
# =====================================================================

CASSANDRA_HOST = os.getenv("CASSANDRA_HOST", "cassandra")
CASSANDRA_KEYSPACE = os.getenv("CASSANDRA_KEYSPACE", "numol_users")
MAX_RETRIES = 60      # Retry up to 5 minutes
RETRY_DELAY = 5       # Seconds between retries


# =====================================================================
#                     TABLE SCHEMA DEFINITIONS
# =====================================================================
SCHEMA_DEFINITIONS = {
    "sbdd_training_data": """
    CREATE TABLE IF NOT EXISTS sbdd_training_data (
        job_id uuid PRIMARY KEY,
        sbdd_id uuid,
        num_of_epochs int,
        frequency int,
        created_at timestamp
    );
    """,

    "sbdd_checkpoints": """
    CREATE TABLE IF NOT EXISTS sbdd_checkpoints (
        job_id uuid,
        cycle int,
        event_time timestamp,
        new_checkpoints_count int,
        total_checkpoints int,
        new_checkpoints text,
        PRIMARY KEY (job_id, cycle)
    ) WITH CLUSTERING ORDER BY (cycle DESC);
    """,

    "sbdd_results": """
    CREATE TABLE IF NOT EXISTS sbdd_results (
        job_id uuid PRIMARY KEY,
        status text,
        output_link text,
        finished_at timestamp
    );
    """,

    # 🧬 Pocket Prediction Results Table
    "sbdd_pocket_prediction": """
    CREATE TABLE IF NOT EXISTS sbdd_pocket_prediction (
        experiment_id uuid,
        sbdd_id uuid,
        base_dir text,
        depth double,
        height double,
        pocket_pdbs list<text>,
        protein_dir text,
        protein_file text,
        ranked_types_file text,
        width double,
        x double,
        y double,
        z double,
        updated_at timestamp,
        PRIMARY KEY (experiment_id, sbdd_id)
    ) WITH CLUSTERING ORDER BY (sbdd_id DESC);
    """,

    # /app/common/db/cassandra_connector.py (within SCHEMA_DEFINITIONS)
    # 🎯 Final Checkpoint State Table (New table for single row storage)
    "sbdd_checkpoint_job_final_state": """
    CREATE TABLE IF NOT EXISTS sbdd_checkpoint_job_final_state (
        job_id uuid PRIMARY KEY,
        final_cycle int,
        event_time timestamp,
        total_checkpoints_found int,
        all_checkpoints text 
    );
    """,
}


# =====================================================================
#                 AUTO-SCHEMA CREATION FUNCTION
# =====================================================================

def ensure_all_tables_exist(session):
    """Ensures all required tables exist."""
    print("--- Starting Cassandra Schema Setup ---", flush=True)
    for table_name, create_query in SCHEMA_DEFINITIONS.items():
        try:
            stmt = SimpleStatement(create_query, consistency_level=ConsistencyLevel.QUORUM)
            session.execute(stmt)
            print(f"✅ Table '{table_name}' ensured to exist.", flush=True)
        except Exception as e:
            print(f"❌ CRITICAL ERROR: Failed to create table '{table_name}'. Exception: {e}", flush=True)
            raise


# =====================================================================
#                 SMART UUID CONVERSION HELPERS
# =====================================================================

def _should_uuidify(query: str, val):
    """
    Decide whether a value should be converted to UUID.
    We only convert if:
      - the value looks like a UUID string (xxxxx-xxxx-xxxx-xxxx-xxxxxx)
      - AND the query mentions a UUID-based column or table
    """
    # Skip non-strings right away
    if not isinstance(val, str):
        return False

    # Quick check: does it look like a UUID pattern?
    if len(val) != 36 or val.count("-") != 4:
        return False

    query_lower = query.lower()

    # Tables/columns that actually use UUIDs
    uuid_tables = ["sbdd_training_data", "sbdd_checkpoints", "sbdd_results", "sbdd_pocket_prediction"]
    uuid_columns = ["job_id", "sbdd_id", "experiment_id", "uuid"]

    # Convert only if the query refers to one of those
    if any(table in query_lower for table in uuid_tables) or any(col in query_lower for col in uuid_columns):
        return True

    return False


# =====================================================================
#                  MAIN CONNECTION + PATCHED EXECUTE
# =====================================================================

def get_cassandra_session():
    """
    Connect to Cassandra, set keyspace, ensure all schemas exist,
    and patch session.execute() to safely handle UUID conversions.
    """
    cluster = Cluster([CASSANDRA_HOST])
    session = None

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            # ---------------- CONNECT ----------------
            session = cluster.connect()
            session.set_keyspace(CASSANDRA_KEYSPACE)
            print(f"✅ Connected to Cassandra keyspace: {CASSANDRA_KEYSPACE} on attempt {attempt}", flush=True)

            # ---------------- SCHEMA SETUP ----------------
            ensure_all_tables_exist(session)

            # ---------------- PATCH EXECUTE ----------------
            _orig_execute = session.execute

            def execute_with_smart_uuid_fix(query, parameters=None, *args, **kwargs):
                """
                Wrap session.execute to selectively convert UUID-like strings
                to UUID objects only for queries involving UUID columns.
                """
                try:
                    if parameters:
                        if isinstance(parameters, (list, tuple)):
                            converted = []
                            for p in parameters:
                                if _should_uuidify(query, p):
                                    try:
                                        p = UUID(p)
                                    except Exception:
                                        pass
                                converted.append(p)
                            parameters = tuple(converted)
                        elif isinstance(parameters, dict):
                            for k, v in parameters.items():
                                if _should_uuidify(query, v):
                                    try:
                                        parameters[k] = UUID(v)
                                    except Exception:
                                        pass

                    stmt = SimpleStatement(query, consistency_level=ConsistencyLevel.QUORUM)
                    return _orig_execute(stmt, parameters, *args, **kwargs)

                except Exception as e:
                    print(f"  Cassandra execute_with_smart_uuid_fix ERROR: {e}", flush=True)
                    print(f"   Query: {query}", flush=True)
                    print(f"   Params: {parameters}", flush=True)
                    raise

            session.execute = execute_with_smart_uuid_fix
            print("⚙️  Cassandra session patched: selective UUID conversion enabled.", flush=True)

            return session

        except Exception as e:
            if attempt < MAX_RETRIES:
                print(f"⚠️ Cassandra not ready (attempt {attempt}/{MAX_RETRIES}): {e}. Retrying in {RETRY_DELAY}s...", flush=True)
                time.sleep(RETRY_DELAY)
            else:
                raise Exception(f" Failed to connect to Cassandra after {MAX_RETRIES} retries.") from e
