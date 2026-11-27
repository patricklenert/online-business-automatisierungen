import wmill
import json
import gzip
import io
import numpy as np
import pandas as pd
from minio import Minio
from libsql_client import Client

RESULTS_PREFIX = "batch_results/"
TRACKER_FILE = "embedding_progress.json"

def main(bucket="your-bucket"):
    # --- Setup ---
    minio_cfg = wmill.get_resource("f/ai-enrichment/minio")
    turso_cfg = wmill.get_resource("f/ai-enrichment/turso")

    minio = Minio(
        minio_cfg["endpoint"],
        access_key=minio_cfg["access_key"],
        secret_key=minio_cfg["secret_key"],
        secure=minio_cfg["endpoint"].startswith("https")
    )
    db = Client(url=turso_cfg["db_url"], auth_token=turso_cfg["auth_token"])

    # --- Load processed tracker ---
    try:
        tracker_obj = minio.get_object(bucket, TRACKER_FILE)
        processed_data = json.loads(tracker_obj.read().decode("utf-8"))
        processed_files = set(processed_data.get("files", []))
    except:
        processed_files = set()

    # --- List all result files ---
    objects = minio.list_objects(bucket, prefix=RESULTS_PREFIX, recursive=True)
    new_files = [obj.object_name for obj in objects if obj.object_name.endswith(".jsonl.gz") and obj.object_name not in processed_files]

    if not new_files:
        wmill.log.info("No new result files to process.")
        return {"status": "no-new-files"}

    stored = 0
    for file_name in new_files:
        try:
            obj = minio.get_object(bucket, file_name)
            with gzip.GzipFile(fileobj=io.BytesIO(obj.read())) as f:
                for line in f:
                    parsed = json.loads(line)
                    custom_id = parsed.get("custom_id")
                    response = parsed.get("response")
                    error = parsed.get("error")

                    if error or not response or not response.get("body"):
                        wmill.log.warning(f"Skipping failed record: {custom_id}")
                        continue

                    embedding = response["body"]["data"][0]["embedding"]
                    vec_bytes = np.array(embedding, dtype=np.float32).tobytes()
                    db.execute(
                        "INSERT OR REPLACE INTO profile_embeddings (id, embedding) VALUES (?, ?)",
                        [custom_id, vec_bytes]
                    )
                    stored += 1

            processed_files.add(file_name)
            wmill.log.info(f"Processed and stored embeddings from {file_name}")

        except Exception as e:
            wmill.log.error(f"Failed to process file {file_name}: {e}")

    # --- Save updated tracker ---
    tracker = json.dumps({"files": list(processed_files)})
    minio.put_object(
        bucket,
        TRACKER_FILE,
        data=io.BytesIO(tracker.encode("utf-8")),
        length=len(tracker),
        content_type="application/json"
    )

    return {
        "status": "processed",
        "files_processed": len(new_files),
        "embeddings_stored": stored
    }
