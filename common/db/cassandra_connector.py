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
MAX_RETRIES = 60      # 5 minutes
RETRY_DELAY = 5       # retry interval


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

    "projects": """
    CREATE TABLE IF NOT EXISTS projects (
        project_id uuid,
        owner_id text,
        project_name text,
        project_description text,
        status text,
        created_at timestamp,
        updated_at timestamp,
        PRIMARY KEY (owner_id, project_name)
    );
    """,

    "users": """
    CREATE TABLE IF NOT EXISTS users (
        email text PRIMARY KEY,
        name text,
        password text,
        user_id uuid,
        created_at timestamp
    );
    """,

    "otps": """
    CREATE TABLE IF NOT EXISTS otps (
        email text PRIMARY KEY,
        otp_code text,
        expires_at timestamp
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

    "experiments": """
    CREATE TABLE IF NOT EXISTS experiments (
        experiment_id uuid PRIMARY KEY,
        project_id uuid,
        owner_id uuid,
        experiment_name text,
        experiment_description text,
        status text,
        created_at timestamp,
        updated_at timestamp
        
    );

    """,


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
        uploaded_file_key text,
        PRIMARY KEY (experiment_id, sbdd_id)
    ) WITH CLUSTERING ORDER BY (sbdd_id DESC);
    """,

    "sbdd_molecule_generation_data": """
    CREATE TABLE IF NOT EXISTS sbdd_molecule_generation_data (
        generation_session_id uuid,
        molecule_number int,
        category_analysis_json text,
        docked_pdb_path text,
        docking_score text,
        estimated_time_remaining text,
        experiment_id uuid,
        filtered_count int,
        generation_timestamp timestamp,
        interaction_score text,
        job_id uuid,
        molecular_weight text,
        molecule_id uuid,
        prediction_response_compound text,
        progress_percentage text,
        raw_json text,
        sbdd_id uuid,
        smiles text,
        status text,
        total_molecules int,
        category_analysis list<frozen<map<text, int>>>,
        PRIMARY KEY (generation_session_id, molecule_number)
    ) WITH CLUSTERING ORDER BY (molecule_number ASC)
        AND additional_write_policy = '99p'
        AND bloom_filter_fp_chance = 0.01
        AND caching = {'keys': 'ALL', 'rows_per_partition': 'NONE'}
        AND cdc = false
        AND comment = 'FINAL SBDD MOLECULE GENERATION TABLE - DEC 2025 - EVERYTHING PRESERVED'
        AND compaction = {
            'class': 'org.apache.cassandra.db.compaction.SizeTieredCompactionStrategy',
            'max_threshold': '32',
            'min_threshold': '4'
        }
        AND compression = {
            'chunk_length_in_kb': '16',
            'class': 'org.apache.cassandra.io.compress.LZ4Compressor'
        }
        AND memtable = 'default'
        AND crc_check_chance = 1.0
        AND default_time_to_live = 0
        AND extensions = {}
        AND gc_grace_seconds = 864000
        AND max_index_interval = 2048
        AND memtable_flush_period_in_ms = 0
        AND min_index_interval = 128
        AND read_repair = 'BLOCKING'
        AND speculative_retry = '99p';
    """,

}


# =====================================================================
#                 KEYSPACE CREATION BEFORE SETTING
# =====================================================================

def ensure_keyspace_exists(cluster):
    """Create the keyspace if missing."""
    try:
        session = cluster.connect()
        keyspace_query = f"""
        CREATE KEYSPACE IF NOT EXISTS {CASSANDRA_KEYSPACE}
        WITH replication = {{ 'class': 'SimpleStrategy', 'replication_factor': 1 }};
        """
        session.execute(keyspace_query)
        print(f"✅ Keyspace '{CASSANDRA_KEYSPACE}' ensured to exist.", flush=True)
        session.shutdown()
    except Exception as e:
        print(f"❌ Failed to ensure keyspace exists: {e}", flush=True)
        raise


# =====================================================================
#                 TABLE CREATION FUNCTION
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
            print(f"❌ ERROR: Failed to create table '{table_name}': {e}", flush=True)
            raise


# =====================================================================
#                 SMART UUID CONVERSION HELPERS
# =====================================================================

def _should_uuidify(query: str, val):
    if not isinstance(val, str):
        return False
    if len(val) != 36 or val.count("-") != 4:
        return False

    query_lower = query.lower()
    uuid_tables = ["sbdd_training_data", "sbdd_checkpoints", "sbdd_results", "sbdd_pocket_prediction" , "experiments"]
    uuid_columns = ["job_id", "sbdd_id", "experiment_id", "uuid"]

    return any(t in query_lower for t in uuid_tables) or any(c in query_lower for c in uuid_columns)


# =====================================================================
#             MAIN SESSION CREATION + AUTO-SETUP
# =====================================================================

def get_cassandra_session():
    """
    Connect to Cassandra, create keyspace, set keyspace,
    create tables, and wrap execute().
    """
    cluster = Cluster([CASSANDRA_HOST])

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            print(f"⏳ Attempt {attempt}/{MAX_RETRIES} connecting to Cassandra...", flush=True)

            # ---------------- CREATE KEYSPACE FIRST ----------------
            ensure_keyspace_exists(cluster)

            # ---------------- CONNECT TO KEYSPACE ----------------
            session = cluster.connect(CASSANDRA_KEYSPACE)
            print(f"✅ Connected to Cassandra keyspace: {CASSANDRA_KEYSPACE}", flush=True)

            # ---------------- CREATE TABLES ----------------
            ensure_all_tables_exist(session)

            # ---------------- PATCH EXECUTE ----------------
            _orig_execute = session.execute

            def execute_with_smart_uuid_fix(query, parameters=None, *args, **kwargs):
                try:
                    if parameters:
                        # list/tuple
                        if isinstance(parameters, (list, tuple)):
                            params = []
                            for p in parameters:
                                if _should_uuidify(query, p):
                                    try:
                                        p = UUID(p)
                                    except:
                                        pass
                                params.append(p)
                            parameters = tuple(params)

                        # dict
                        elif isinstance(parameters, dict):
                            for k, v in parameters.items():
                                if _should_uuidify(query, v):
                                    try:
                                        parameters[k] = UUID(v)
                                    except:
                                        pass

                    stmt = SimpleStatement(query, consistency_level=ConsistencyLevel.QUORUM)
                    return _orig_execute(stmt, parameters, *args, **kwargs)

                except Exception as e:
                    print(f"❌ Query execution error: {e}", flush=True)
                    print(f"   Query: {query}", flush=True)
                    print(f"   Params: {parameters}", flush=True)
                    raise

            session.execute = execute_with_smart_uuid_fix

            print("⚙️ Cassandra session ready with UUID auto-conversion.\n", flush=True)
            return session

        except Exception as e:
            print(f"⚠️ Cassandra not ready (attempt {attempt}): {e}", flush=True)
            time.sleep(RETRY_DELAY)

    raise Exception(f"❌ Failed to connect to Cassandra after {MAX_RETRIES} retries.")
