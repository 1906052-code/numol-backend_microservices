
# hit the generate molecules API directly
import time
import random
import json
from uuid import UUID, uuid4 

from common.db.cassandra_connector import get_cassandra_session 

session = get_cassandra_session() 

# from services.sbdd_service.core.minio_client import minio_client_internal, MINIO_BUCKET
from io import BytesIO

# def load_protein_from_minio(minio_key: str) -> bytes:
#     """
#     minio_key example:
#         "experiment_id/uploads/protein.pdb"
#     """
#     try:
#         obj = minio_client_internal.get_object(MINIO_BUCKET, minio_key)
#         data = obj.read()
#         obj.close()
#         obj.release_conn()
#     except Exception as e:
#         raise RuntimeError(f"❌ Failed to download protein file from MinIO: {e}")

#     print(f"✔ Downloaded protein file from MinIO: {minio_key}")
#     return data



def sbdd_molecule_gen(job_id: str, experiment_id: str, final_state: dict):
    """
    Simulates the structure-based drug design (SBDD) molecule generation process.
    
    This function would typically interface with:
    1. A model (e.g., VAE, GAN, diffusion model) to generate novel molecules.
    2. A database (e.g., Cassandra) to store the results.
    3. The Kafka producer to send status updates (e.g., 'generation.complete').

    Args:
        job_id: The unique identifier for the job.
        final_state: The final metadata from the preceding service (e.g., model checkpoints, hyperparameters).
    """
    print(f"[GENERATION] Starting molecule generation for Job: {job_id}")
    print(f"[GENERATION] Starting molecule generation for experiment id: {experiment_id}")
    print(f"Final Polling Cycle       : {final_state.get('final_cycle')}")
    print("\nRAW final_state JSON (for debugging / copy-paste):")
    print(json.dumps(final_state, indent=2))
    paths = final_state.get("path", [])
    if paths:
        first_path = paths[0]
        print(f"\nFIRST CHECKPOINT PATH (index 0):")
        print("="*40)
        print("The most valid checkpoints =====>",first_path)
    else:
        print("\nNo paths found in final_state!")


    sbddID_str = final_state.get("sbdd_id")
    print(f"[GENERATION] Starting molecule generation for sbdd_id: {sbddID_str}")
    try:
        valid_sbdd_uuid = UUID(sbddID_str)
    except ValueError:
        print(f"❌ Error: Invalid UUID format for sbdd_id: {sbddID_str}")
        return  # Stop execution if ID is bad

    # 2. Prepare the Query
    # NOTE: If you did NOT create the index yet, add 'ALLOW FILTERING' to the end of this query string.
    query = """
        SELECT x, y, z, width, height, depth 
        FROM sbdd_pocket_prediction 
        WHERE sbdd_id = %s ALLOW FILTERING
    """
    
    # 3. Execute and Fetch
    try:
        # We pass the UUID tuple (valid_sbdd_uuid,)
        row = session.execute(query, (valid_sbdd_uuid,)).one()

        if row:
            # 4. Extract the data into variables
            center_x = row.x
            center_y = row.y
            center_z = row.z
            box_width = row.width
            box_height = row.height
            box_depth = row.depth

            print("\n✅ [DATABASE] SBDD Parameters Retrieved:")
            print(f"   Center (x,y,z): ({center_x}, {center_y}, {center_z})")
            print(f"   Dimensions (w,h,d): ({box_width}, {box_height}, {box_depth})")

            # You can now use these variables for your generation logic...
        else:
            print(f"⚠️ Warning: No record found in DB for sbdd_id: {sbddID_str}")

    except Exception as e:
        print(f"❌ Database Query Failed: {str(e)}")
        # If it fails with 'Allow Filtering', remind the user:
        if "ALLOW FILTERING" in str(e):
             print("💡 HINT: You need to run 'CREATE INDEX ON sbdd_pocket_prediction (sbdd_id);' in CQLSH.")


    # Your simulation
    time.sleep(1)
    
    # --- Simulation Logic ---
    generation_time = random.randint(5, 15)
    time.sleep(1) # Simulate setup time
    
    # In a real scenario, this would involve complex model inference
    num_molecules = 1000
    
    print(f"[GENERATION] Generatin candidates based on Final State:")
    