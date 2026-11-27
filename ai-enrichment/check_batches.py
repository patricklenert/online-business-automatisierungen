import openai
import wmill
import json
import time
import gzip
import io
from minio import Minio
from datetime import datetime

CHECK_INTERVAL = 10  # seconds between checks (per batch)
PROGRESS_FILE = "progress.json"
RESULTS_PREFIX = "batch_results/"

def main(bucket="your-bucket"):
    # --- Auth setup ---
    api_key = wmill.get_secret("OPENAI_API_KEY")
    if not api_key:
        raise ValueError("Missing OPENAI_API_KEY secret")
    openai.api_key = api_key

    minio_cfg = wmill.get_resource("f/ai-enrichment/minio")
    minio = Minio(
        minio_cfg["endpoint"],
        access_key=minio_cfg["access_key"],
        secret_key=minio_cfg["secret_key"],
        secure=minio_cfg["endpoint"].startswith("https")
    )

    # --- Load progress file ---
    try:
        progress_obj = minio.get_object(bucket, PROGRESS_FILE)
        progress_data = json.loads(progress_obj.read().decode("utf-8"))
        batch_ids = progress_data.get("batch_ids", [])
    except Exception as e:
        wmill.log.error(f"Failed to read progress file: {e}")
        return {"status": "error", "message": "Missing or invalid progress file"}

    if not batch_ids:
        wmill.log.info("No batch IDs to process. Exiting.")
        return {"status": "done", "message": "No batches in progress."}

    completed_batches = []

    for batch_id in batch_ids:
        try:
            batch = openai.batches.retrieve(batch_id)
            status = batch.status
            wmill.log.info(f"Batch {batch_id} status: {status}")

            if status == "completed":
                output_file_id = batch.output_file_id
                if not output_file_id:
                    wmill.log.warning(f"Batch {batch_id} has no output file ID.")
                    continue

                file_resp = openai.files.content(output_file_id)
                content = file_resp.text
                gzipped = gzip.compress(content.encode("utf-8"))

                minio.put_object(
                    bucket,
                    f"{RESULTS_PREFIX}{batch_id}.jsonl.gz",
                    data=io.BytesIO(gzipped),
                    length=len(gzipped),
                    content_type="application/gzip"
                )
                wmill.log.info(f"Stored compressed output for batch {batch_id} in MinIO")
                completed_batches.append(batch_id)

            elif status in {"failed", "expired", "cancelled"}:
                wmill.log.warning(f"Batch {batch_id} is {status}. Skipping.")
                completed_batches.append(batch_id)

            else:
                wmill.log.info(f"Batch {batch_id} still in progress. Will retry later.")

        except Exception as e:
            wmill.log.error(f"Error checking batch {batch_id}: {e}")

        time.sleep(CHECK_INTERVAL)

    # --- Update progress file ---
    remaining_batches = [b for b in batch_ids if b not in completed_batches]
    progress_data["batch_ids"] = remaining_batches
    progress_data["last_checked"] = datetime.now().isoformat()

    progress_bytes = json.dumps(progress_data).encode("utf-8")
    minio.put_object(
        bucket,
        PROGRESS_FILE,
        data=io.BytesIO(progress_bytes),
        length=len(progress_bytes),
        content_type="application/json"
    )

    return {
        "status": "checked",
        "completed_batches": completed_batches,
        "remaining_batches": remaining_batches
    }
