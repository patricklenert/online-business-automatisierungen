import wmill
import google.generativeai as genai
from google.generativeai import types
import pandas as pd
import io
import json
import numpy as np
import re
import os
from tqdm import tqdm
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type
from minio import Minio
from libsql_client import Client
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime

def main(bucket="your-bucket", progress_file="progress.json", max_rows=100,
         batch_size=20, max_workers=4, text_column="profile_text", id_column="id",
         location_column="location", location_weight=1.0,
         embedding_model_name="gemini-embedding-exp-03-07", embedding_task_type="RETRIEVAL_DOCUMENT"):
    """
    Process LinkedIn profile data from CSV files, generate embeddings using Gemini, and store in database.

    Args:
        bucket: S3/MinIO bucket name where CSV files are stored
        progress_file: Name of the file to track progress
        max_rows: Maximum number of rows to process in this run
        batch_size: Number of embeddings to generate in each API call
        max_workers: Number of parallel workers for embedding generation
        text_column: Column name containing the text to embed
        id_column: Column name containing the record identifier
        location_column: Optional column name containing location data to include in embedding
        location_weight: Weight to give to location information (higher values increase importance)
        embedding_model_name: The name of the Gemini embedding model to use.
        embedding_task_type: The task type for the Gemini embedding model ('SEMANTIC_SIMILARITY', 'CLASSIFICATION',
                             'CLUSTERING', 'RETRIEVAL_DOCUMENT', 'RETRIEVAL_QUERY', 'QUESTION_ANSWERING',
                             'FACT_VERIFICATION', 'CODE_RETRIEVAL_QUERY'). Defaults to 'RETRIEVAL_DOCUMENT'.

    Returns:
        Dict with processing statistics
    """
    # --- Secrets & Inputs ---
    try:
        google_api_key = wmill.get_secret("GEMINI_API_KEY")
        if not google_api_key:
            raise ValueError("Gemini API key is missing")
        genai.configure(api_key=google_api_key)

        minio_config = wmill.get_resource("f/ai-enrichment/minio")
        turso_config = wmill.get_resource("f/ai-enrichment/turso")

        # Validate required configurations
        if not minio_config or not minio_config.get("endpoint"):
            raise ValueError("MinIO configuration is missing or incomplete")

        if not turso_config or not turso_config.get("db_url"):
            raise ValueError("Turso configuration is missing or incomplete")

        minio_endpoint = minio_config.get("endpoint")
        minio_access_key = minio_config.get("access_key")
        minio_secret_key = minio_config.get("secret_key")
        turso_db_url = turso_config.get("db_url")
        turso_auth_token = turso_config.get("auth_token")

        # Ensure max_workers is reasonable
        max_workers = min(max(1, max_workers), 8)

        wmill.log.info(f"Starting Gemini embedding process with model '{embedding_model_name}', task '{embedding_task_type}', batch size {batch_size}, max rows {max_rows}, and {max_workers} workers")
        wmill.log.info(f"Using '{text_column}' as the text source column and '{id_column}' as the ID column")
        if location_column:
            wmill.log.info(f"Including location data from '{location_column}' with weight {location_weight}")

    except Exception as e:
        wmill.log.error(f"Initialization error: {e}")
        raise

    # --- Clients ---
    try:
        minio_client = Minio(
            minio_endpoint,
            access_key=minio_access_key,
            secret_key=minio_secret_key,
            secure=minio_endpoint.startswith("https")
        )
        db = Client(url=turso_db_url, auth_token=turso_auth_token)

        # Test connections to ensure they're working
        minio_client.list_buckets()
        db.execute("SELECT 1")

        wmill.log.info("Successfully connected to MinIO and Turso DB")
    except Exception as e:
        wmill.log.error(f"Failed to initialize clients: {e}")
        raise

    # --- Load & sort CSVs ---
    try:
        objects = minio_client.list_objects(bucket, recursive=True)
        csv_files = sorted(
            [obj.object_name for obj in objects if obj.object_name.startswith("Reiss") and obj.object_name.endswith(".csv")],
            key=lambda name: int(re.search(r"Reiss(\d+)", name).group(1))
        )

        if not csv_files:
            wmill.log.warning(f"No CSV files found in bucket '{bucket}' matching the pattern 'Reiss*.csv'")
            raise ValueError(f"No CSV files found in bucket '{bucket}'")

        wmill.log.info(f"Found {len(csv_files)} CSV files in bucket '{bucket}'")
    except Exception as e:
        wmill.log.error(f"Error loading CSV files: {e}")
        raise

    # --- Load progress file ---
    try:
        progress_obj = minio_client.get_object(bucket, progress_file)
        progress_data = json.loads(progress_obj.read().decode("utf-8"))
        last_file = progress_data.get("last_file", csv_files[0])
        last_index = progress_data.get("last_index", 0)
        wmill.log.info(f"Loaded progress file. Last file: {last_file}, last index: {last_index}")
    except Exception as e:
        wmill.log.info(f"No progress file found or error reading it: {e}. Starting from the beginning.")
        last_file = csv_files[0]
        last_index = 0

    start_file_index = csv_files.index(last_file)
    rows_remaining = max_rows

    # Function to combine profile text with location data
    def prepare_text_for_embedding(profile_text, location=None):
        if not location or pd.isna(location) or location.strip() == "":
            return profile_text

        # Repeat location based on weight to increase its importance in the embedding
        location_emphasis = " ".join([location.strip()] * int(location_weight))

        # Format with clear section so the model understands the structure
        return f"Profile: {profile_text}\nLocation: {location_emphasis}"

    # --- Embedding API with retry for Gemini (Corrected for Batching) ---
    @retry(
        stop=stop_after_attempt(5),
        wait=wait_exponential(multiplier=1, min=4, max=10),
        retry=retry_if_exception_type((genai.APIError, genai.GenerativeModelError))
    )
    def get_gemini_embeddings(batch_texts, task_type):
        wmill.log.info(f"Generating Gemini embeddings for a batch of {len(batch_texts)} with task type '{task_type}'")
        client = genai.Client(api_key=google_api_key)
        model = client.models.get(embedding_model_name)
        try:
            results = model.embed_content(
                model=embedding_model_name,
                contents=batch_texts,  # Pass the entire list of texts
                config=types.EmbedContentConfig(task_type=task_type)
            )
            if results.embeddings:
                return [embedding.values for embedding in results.embeddings]
            else:
                wmill.log.warning("No embeddings returned for the batch.")
                return [None] * len(batch_texts)  # Return a list of None in case of failure
        except Exception as e:
            wmill.log.error(f"Error embedding batch: {e}")
            return [None] * len(batch_texts)  # Return a list of None in case of error

    # --- Worker function for parallel execution with Gemini ---
    def embed_and_store(batch_ids, batch_texts):
        try:
            embeddings = get_gemini_embeddings(batch_texts, embedding_task_type)
            successful_count = 0

            for pid, vec in zip(batch_ids, embeddings):
                if vec is not None:
                    try:
                        vec_bytes = np.array(vec, dtype=np.float32).tobytes()
                        db.execute(
                            "INSERT OR REPLACE INTO profile_embeddings (id, embedding) VALUES (?, ?)",
                            [pid, vec_bytes]
                        )
                        successful_count += 1
                    except Exception as inner_e:
                        wmill.log.error(f"Failed to store embedding for profile {pid}: {inner_e}")
                else:
                    wmill.log.warning(f"No embedding received for profile ID {pid}")

            wmill.log.info(f"Successfully stored {successful_count}/{len(batch_ids)} embeddings from the batch")
            return successful_count == len([emb for emb in embeddings if emb is not None])
        except Exception as e:
            wmill.log.error(f"Batch {batch_ids[0]}–{batch_ids[-1]} failed: {e}")
            return False

    # --- Process CSVs ---
    total_processed = 0
    total_success = 0
    current_file_name = ""

    for file_index in range(start_file_index, len(csv_files)):
        try:
            csv_file_name = csv_files[file_index]
            current_file_name = csv_file_name
            wmill.log.info(f"Processing file {csv_file_name} ({file_index + 1}/{len(csv_files)})")

            csv_obj = minio_client.get_object(bucket, csv_file_name)
            df = pd.read_csv(io.StringIO(csv_obj.read().decode("utf-8")))
            wmill.log.info(f"Loaded CSV with {len(df)} rows")

            start_row = last_index if csv_file_name == last_file else 0
            rows_to_process = min(rows_remaining, len(df) - start_row)

            if rows_to_process <= 0:
                wmill.log.info(f"No rows to process in file {csv_file_name}, moving to next file")
                continue

            wmill.log.info(f"Processing {rows_to_process} rows starting from index {start_row}")

            df_batch = df.iloc[start_row:start_row + rows_to_process]

            # Ensure the required columns exist
            required_columns = [text_column, id_column]
            if location_column:
                required_columns.append(location_column)

            missing_cols = [col for col in required_columns if col not in df_batch.columns]
            if missing_cols:
                wmill.log.error(f"Missing required columns in {csv_file_name}: {', '.join(missing_cols)}")
                raise ValueError(f"CSV file missing required columns: {', '.join(missing_cols)}")

            # Prepare texts with location data if specified
            if location_column:
                texts = [
                    prepare_text_for_embedding(
                        str(row[text_column]),
                        str(row[location_column]) if not pd.isna(row[location_column]) else None
                    )
                    for _, row in df_batch.iterrows()
                ]
            else:
                texts = df_batch[text_column].astype(str).tolist()

            ids = df_batch[id_column].astype(str).tolist()

            # Prepare all batches
            batches = [
                (ids[i:i + batch_size], texts[i:i + batch_size])
                for i in range(0, len(texts), batch_size)
            ]

            wmill.log.info(f"Created {len(batches)} batches with size {batch_size}")

            # Execute batches in parallel
            successful_batches = 0
            with ThreadPoolExecutor(max_workers=max_workers) as executor:
                futures = [executor.submit(embed_and_store, bid, btxt) for bid, btxt in batches]
                for future in tqdm(as_completed(futures), total=len(futures)):
                    if future.result():
                        successful_batches += 1

            total_processed += rows_to_process
            total_success += successful_batches * batch_size  # Approximation, might be slightly off if some embeddings in a batch fail
            wmill.log.info(f"Completed file processing with {successful_batches}/{len(batches)} successful batches")

            # --- Update progress ---
            rows_remaining -= rows_to_process
            new_progress = {
                "last_file": csv_file_name,
                "last_index": start_row + rows_to_process,
                "timestamp": datetime.now().isoformat(),
                "total_processed": total_processed
            }
            progress_bytes = json.dumps(new_progress).encode("utf-8")
            minio_client.put_object(
                bucket,
                progress_file,
                data=io.BytesIO(progress_bytes),
                length=len(progress_bytes),
                content_type="application/json"
            )
            wmill.log.info(f"Updated progress file: {new_progress}")

            if rows_remaining <= 0:
                wmill.log.info(f"Reached maximum rows to process ({max_rows}). Stopping.")
                break  # Done for this run

        except Exception as e:
            wmill.log.error(f"Error processing file {csv_files[file_index]}: {e}")
            # Continue with the next file

    wmill.log.info(f"Gemini embedding process completed. Total rows processed: {total_processed}, successful: {total_success}")
    return {
        "status": "completed",
        "total_processed": total_processed,
        "total_successful": total_success,
        "files_processed": file_index - start_file_index + 1,
        "last_file": current_file_name,
        "last_index": start_row + rows_to_process if 'start_row' in locals() else 0
    }