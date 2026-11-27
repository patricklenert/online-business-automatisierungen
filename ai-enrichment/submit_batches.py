import openai
import wmill
import pandas as pd
import json
import io
import re
import gzip
import time
from minio import Minio
from datetime import datetime
import nanoid

MODEL_NAME = "text-embedding-3-large"
JSONL_BATCH_SIZE = 25000
MAX_RETRIES = 3
RETRY_DELAY = 5

def main(bucket="your-bucket", progress_file="progress.json",
         max_rows=100_000, text_column="profile_text", location_column="location", location_weight=1.0):

    # --- Clients ---
    api_key = wmill.get_resource("u/patricklenert/openai").get("api_key")
    openai.api_key = api_key
    minio = get_minio_client()

    # --- Get files & validate columns ---
    csv_files = get_sorted_csv_files(minio, bucket)
    if not csv_files:
        raise ValueError("No CSVs found matching pattern Reiss\\d+.csv")
    validate_csv_columns(minio, bucket, csv_files[0], text_column)

    # --- Progress ---
    progress = load_progress(minio, bucket, progress_file)
    progress.setdefault("batch_ids", [])
    current_file_index = get_current_file_index(progress, csv_files)
    rows_processed = 0
    submitted_batches = []

    for file_index in range(current_file_index, len(csv_files)):
        csv_file = csv_files[file_index]
        df = load_csv_from_minio(minio, bucket, csv_file)

        start_row = progress["last_index"] if csv_file == progress["last_file"] else 0
        df = df.iloc[start_row:]
        rows_to_process = min(len(df), max_rows - rows_processed)
        if rows_to_process <= 0:
            break

        batch_data = []
        for _, row in df.head(rows_to_process).iterrows():
            try:
                text = format_text(
                    row[text_column],
                    row.get(location_column),
                    location_weight
                )
                batch_data.append({
                    "custom_id": nanoid.generate(size=12),
                    "method": "POST",
                    "url": "/v1/embeddings",
                    "body": {
                        "model": MODEL_NAME,
                        "input": text
                    }
                })
            except ValueError as e:
                wmill.log.warning(f"Skipping row due to error: {e}")
                continue

            if len(batch_data) >= JSONL_BATCH_SIZE:
                batch_id = submit_batch(batch_data, csv_file)
                submitted_batches.append(batch_id)
                progress["batch_ids"].append(batch_id)
                update_progress(minio, bucket, progress_file, csv_file, start_row + len(batch_data), progress)
                batch_data = []

        # Submit remainder
        if batch_data:
            batch_id = submit_batch(batch_data, csv_file)
            submitted_batches.append(batch_id)
            progress["batch_ids"].append(batch_id)
            update_progress(minio, bucket, progress_file, csv_file, start_row + len(batch_data), progress)

        rows_processed += rows_to_process
        if rows_processed >= max_rows:
            break

    return {
        "status": "success",
        "submitted_batches": submitted_batches,
        "processed_rows": rows_processed
    }

# --- Utility functions ---

def get_minio_client():
    cfg = wmill.get_resource("f/ai-enrichment/minio")
    return Minio(
        cfg["endpoint"],
        access_key=cfg["access_key"],
        secret_key=cfg["secret_key"],
        secure=cfg["endpoint"].startswith("https")
    )

def get_sorted_csv_files(minio, bucket):
    objects = minio.list_objects(bucket)
    return sorted(
        [obj.object_name for obj in objects if re.match(r"Reiss\d+\.csv", obj.object_name)],
        key=lambda x: int(re.search(r"Reiss(\d+)\.csv", x).group(1))
    )

def validate_csv_columns(minio, bucket, csv_file, text_column):
    df = pd.read_csv(io.StringIO(minio.get_object(bucket, csv_file).read().decode("utf-8")))
    if text_column not in df.columns:
        raise ValueError(f"Column '{text_column}' not found in {csv_file}")

def load_csv_from_minio(minio, bucket, file):
    data = minio.get_object(bucket, file).read().decode("utf-8")
    return pd.read_csv(io.StringIO(data))

def load_progress(minio, bucket, file):
    try:
        obj = minio.get_object(bucket, file)
        return json.loads(obj.read().decode())
    except:
        return {"last_file": None, "last_index": 0}

def get_current_file_index(progress, csv_files):
    if not progress["last_file"]:
        return 0
    try:
        return csv_files.index(progress["last_file"])
    except ValueError:
        wmill.log.warning("Progress file points to a non-existent file. Resetting.")
        return 0

def format_text(profile, location=None, weight=1.0):
    profile = str(profile).strip()
    if not profile:
        raise ValueError("Empty profile text")

    if location and pd.notna(location) and str(location).strip():
        location = str(location).strip()
        repeats = max(1, int(weight))  # repeat at least once
        return f"Profile: {profile}\nLocation: {' '.join([location] * repeats)}"
    else:
        return f"Profile: {profile}"

def submit_batch(batch_data, source_file):
    buffer = io.BytesIO()
    with gzip.GzipFile(fileobj=buffer, mode="w") as f:
        f.write('\n'.join(json.dumps(item) for item in batch_data).encode())

    for attempt in range(MAX_RETRIES):
        try:
            buffer.seek(0)
            file_upload = openai.files.create(file=buffer, purpose="batch")
            batch = openai.batches.create(
                input_file_id=file_upload.id,
                endpoint="/v1/embeddings",
                metadata={"source_file": source_file}
            )
            wmill.log.info(f"Submitted batch {batch.id} with {len(batch_data)} records from {source_file}")
            return batch.id
        except Exception as e:
            if attempt == MAX_RETRIES - 1:
                raise
            time.sleep(RETRY_DELAY * (attempt + 1))

def update_progress(minio, bucket, file, current_file, current_index, progress):
    progress.update({
        "last_file": current_file,
        "last_index": current_index,
        "timestamp": datetime.utcnow().isoformat()
    })
    data = json.dumps(progress).encode("utf-8")
    minio.put_object(
        bucket,
        file,
        data=io.BytesIO(data),
        length=len(data),
        content_type="application/json"
    )
