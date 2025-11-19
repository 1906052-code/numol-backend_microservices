# services/sbdd_service/events/minio_consumer_worker.py

import json, asyncio, httpx
from uuid import UUID, uuid4
from datetime import datetime
from minio.error import S3Error

# Existing Project Imports
from common.db.cassandra_connector import get_cassandra_session
from common.kafka.consumer import KafkaConsumer
from common.kafka.producer import send_kafka_message 

# New MinIO Import
from services.sbdd_service.core.minio_client import minio_client, MINIO_BUCKET

# ML Prediction Service Configuration
TARGET_URL = "http://10.10.110.23:2250/predict/" # External ML API
SESSION = get_cassandra_session()
HTTP_CLIENT = httpx.AsyncClient(timeout=300.0) # Set a generous timeout (e.g., 5 minutes)

async def process_prediction_job(object_key: str):
    """Handles the prediction and database update logic asynchronously."""
    print(f"Worker starting job for object_key: {object_key}")
    
    # 1. Parse Experiment ID
    try:
        # object_key is expected to be: {experiment_id}/{filename}
        exp_id_str = object_key.split('/')[0]
        exp_uuid = UUID(exp_id_str)
        filename = object_key.split('/')[-1]
    except Exception as e:
        print(f"Error parsing object_key {object_key}: {e}. Skipping job.")
        return

    # 2. Fetch PDB content from MinIO (Stream/Read)
    try:
        # Get the object data from MinIO
        response = minio_client.get_object(
            bucket_name=MINIO_BUCKET,
            object_name=object_key,
        )
        # Note: For multi-TB files, you would stream this directly to the ML API
        # For simplicity, we read it here. Adjust for true TB-scale streaming.
        pdb_content = response.read() 
        response.close()
        response.release_conn()

    except S3Error as e:
        print(f"MinIO file retrieval failed for {object_key}: {e}")
        return
    except Exception as e:
        print(f"File reading error: {e}")
        return

    # 3. Hit the External Prediction API
    try:
        files = {
            'pdb_file': (
                filename,
                pdb_content,
                'application/x-pdb' # Appropriate PDB content type
            )
        }
        
        prediction_response = await HTTP_CLIENT.post(
            TARGET_URL,
            files=files
        )
        prediction_response.raise_for_status()
        prediction_result = prediction_response.json()

        # Add unique IDs
        sbdd_uuid = str(uuid4())
        prediction_result['expt_id'] = str(exp_uuid)
        prediction_result['sbdd_id'] = sbdd_uuid

    except httpx.HTTPStatusError as e:
        print(f"ML API returned error status {e.response.status_code}: {e.response.text}")
        return
    except httpx.RequestError as e:
        print(f"Failed to connect/send to ML API at {TARGET_URL}: {e}")
        return
    except Exception as e:
        print(f"Prediction processing error: {e}")
        return

    # 4. Insert Result into Cassandra
    # (Use the cql_insert logic from your original code here)
    cql_insert = """
    INSERT INTO sbdd_pocket_prediction (
        experiment_id, sbdd_id, base_dir, depth, height, pocket_pdbs,
        protein_dir, protein_file, ranked_types_file, width, x, y, z, updated_at
    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    """

    try:
        # Prepare parameters for insertion (using prediction_result keys)
        insert_params = (
            exp_uuid, sbdd_uuid, prediction_result['base_dir'],
            prediction_result['box_dimensions']['depth'], prediction_result['box_dimensions']['height'],
            prediction_result['pocket_pdbs'], prediction_result['protein_dir'],
            prediction_result['protein_file'], prediction_result['ranked_types_file'],
            prediction_result['box_dimensions']['width'], prediction_result['top_pocket_center']['x'],
            prediction_result['top_pocket_center']['y'], prediction_result['top_pocket_center']['z'],
            datetime.now()
        )
        SESSION.execute(cql_insert, insert_params)
        print(f"Successfully inserted sbdd_id: {sbdd_uuid} for experiment: {exp_uuid}")
        
        # Optional: Send a notification message to another Kafka topic (e.g., 'prediction-complete')
        # send_kafka_message('prediction-complete', {'sbdd_id': sbdd_uuid, 'status': 'COMPLETED'})

    except Exception as e:
        print(f"!!! CRITICAL: Failed to insert prediction results into Cassandra for ID {sbdd_uuid}: {e}")
        # Log failure, but the core processing is done.

def run_consumer_worker():
    """Main function to start the Kafka consumer."""
    
    # NOTE: You MUST configure MinIO to publish object creation events 
    # to this topic!
    TOPIC = 'pdb-uploaded-events' 
    GROUP_ID = 'sbdd-prediction-workers'
    
    consumer = KafkaConsumer(TOPIC, GROUP_ID)
    
    print(f"Starting Kafka Worker for topic: {TOPIC}")
    
    for message in consumer.get_messages():
        try:
            # The MinIO event structure is complex JSON. We need to extract the object key.
            # Example: {'Records': [{'s3': {'object': {'key': 'experiment_id/file.pdb'}}}]}
            data = json.loads(message.value.decode('utf-8'))
            
            # This path depends on the MinIO notification format. Adjust as needed.
            object_key = data['Records'][0]['s3']['object']['key'] 
            
            # Run the prediction process in the background, non-blocking
            asyncio.run(process_prediction_job(object_key))
            
        except (json.JSONDecodeError, KeyError, IndexError) as e:
            print(f"Error processing Kafka message: {e}")
        except Exception as e:
            print(f"Unexpected error in consumer loop: {e}")

if __name__ == "__main__":
    run_consumer_worker()