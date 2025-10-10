# /app/common/db/cassandra_connector.py

from cassandra.cluster import Cluster
# Add time module if not present
import os, time 

# Ensure CASSANDRA_HOST is correctly set to 'cassandra' (the service name)
CASSANDRA_HOST = os.getenv("CASSANDRA_HOST", "cassandra") 
CASSANDRA_KEYSPACE = os.getenv("CASSANDRA_KEYSPACE", "numol_users")
MAX_RETRIES = 60 # Retry for up to 60 attempts (e.g., 5 minutes at 5-second intervals)
RETRY_DELAY = 5  # 5 seconds

def get_cassandra_session():
    cluster = Cluster([CASSANDRA_HOST]) 
    session = None


    for attempt in range(1, MAX_RETRIES + 1):
        try:
            # Connect to the cluster (this is the step that usually takes time)
            session = cluster.connect()
            
            # Try to set the keyspace
            session.set_keyspace(CASSANDRA_KEYSPACE)
            
            print(f"✅ Connected to Cassandra keyspace: {CASSANDRA_KEYSPACE} on attempt {attempt}")
            return session
            
        except Exception as e:
            if attempt < MAX_RETRIES:
                # Use time.sleep for synchronous startup delay
                print(f"❌ Cassandra not ready (attempt {attempt}/{MAX_RETRIES}): {e}. Retrying in {RETRY_DELAY}s...")
                time.sleep(RETRY_DELAY) 
            else:
                # If all retries fail, raise the final exception
                raise Exception(f"Failed to connect to Cassandra after {MAX_RETRIES} retries") from e

# NOTE: If your application uses separate threads or processes for initial connection, 
# you might need to ensure 'time.sleep' is not blocking other critical startup tasks.