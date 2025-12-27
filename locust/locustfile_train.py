# locustfile_train.py
# Updated to fix the remaining validation errors.
# Now:
# - box_center and box_size are comma-separated strings (common format for 3D coords in many ML tools).
# - receptor is included as the filename string in config.
# This should eliminate the 3 validation errors.
# Run with 100 users in Locust UI to trigger ~100+ jobs (data will be stored in Cassandra).

from locust import HttpUser, task, between, events
from uuid import uuid4
import json
import time

class SBDDTrainingUser(HttpUser):
    host = "http://sbdd_service:8000"
    wait_time = between(30, 120)

    def on_start(self):
        self.sbdd_id = "846ebc21-c8f7-490a-a678-730fe4e8352d"  # Confirmed existing
        self.experiment_id = str(uuid4())
        self.job_id = None

    @task(weight=3)
    def trigger_training(self):
        receptor_content = b"""ATOM      1  N   ALA A   1      10.000  20.000  30.000  1.00 20.00           N
ATOM      2  CA  ALA A   1      11.000  21.000  31.000  1.00 20.00           C
ATOM      3  C   ALA A   1      12.000  22.000  32.000  1.00 20.00           C
ATOM      4  O   ALA A   1      13.000  23.000  33.000  1.00 20.00           O
ATOM      5  CB  ALA A   1      14.000  24.000  34.000  1.00 20.00           C\n"""

        filename = f"receptor_locust_{uuid4().hex[:8]}.pdb"

        config = {
            "epochs": 20,  # Small for testing
            "save_freq": 10,
            "starting_smile": "CC",
            "num_sub_proc": 4,
            "n_conf": 10,
            "exhaustiveness": 8,
            "box_center": "30.0,40.0,50.0",   # ← Comma-separated string (fixes "string_type" error)
            "box_size": "20.0,20.0,20.0",     # ← Comma-separated string
            "seed": 42,
            "name": f"locust-test-{uuid4().hex[:8]}",
            "device": "cuda",
            "receptor": filename  # ← Adds the required 'receptor' field (filename string)
        }

        files = {
            "receptor_file": (filename, receptor_content, "chemical/x-pdb")
        }
        data = {
            "sbdd_id": self.sbdd_id,
            "config": json.dumps(config)
        }

        with self.client.post(
            "/train/sbdd/train",
            data=data,
            files=files,
            catch_response=True,
            timeout=120
        ) as response:
            if response.status_code == 202:
                try:
                    resp_json = response.json()
                    self.job_id = resp_json.get("job_id")
                    if self.job_id:
                        response.success()
                        print(f"✅ SUCCESS: Training triggered | job_id={self.job_id}")
                    else:
                        response.failure("No job_id in response")
                except Exception as e:
                    response.failure(f"JSON parse error: {e}")
            else:
                response.failure(f"Failed {response.status_code}: {response.text}")

    @task(weight=1)
    def stream_checkpoints(self):
        if not self.job_id:
            return

        max_duration = 300
        start_time = time.time()

        try:
            with self.client.get(
                f"/train/experiment/{self.experiment_id}/sbddID/{self.sbdd_id}/jobs/{self.job_id}/checkpoints",
                stream=True,
                timeout=180.0,
                catch_response=True
            ) as response:
                if response.status_code != 200:
                    response.failure(f"Stream status {response.status_code}")
                    return

                event_count = 0
                for line in response.iter_lines():
                    if time.time() - start_time > max_duration:
                        break
                    if line and line.startswith(b"data: "):
                        event_count += 1

                duration = time.time() - start_time
                events.request.fire(
                    request_type="SSE",
                    name="stream_checkpoints",
                    response_time=duration * 1000,
                    response_length=event_count,
                    exception=None
                )
                print(f"📡 Streamed {event_count} events in {duration:.1f}s")

        except Exception as e:
            events.request.fire(
                request_type="SSE",
                name="stream_checkpoints",
                response_time=(time.time() - start_time) * 1000,
                response_length=0,
                exception=e
            )