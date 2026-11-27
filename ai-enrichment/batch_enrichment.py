import os
import io
import json
import gzip
import logging
import pandas as pd
import boto3
from botocore.config import Config
from datetime import datetime
from typing import Dict, Any, List
from openai import OpenAI
import wmill

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# ------------------------------------------------------------------------------
#                            MinIO Helper Functions
# ------------------------------------------------------------------------------
def get_minio_client(endpoint: str, access_key: str, secret_key: str) -> boto3.client:
    if not endpoint.startswith(("http://", "https://")):
        endpoint = f"https://{endpoint}"
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1"
    )

def list_csv_files_in_minio(bucket: str, s3_client: boto3.client) -> List[str]:
    resp = s3_client.list_objects_v2(Bucket=bucket)
    if "Contents" not in resp:
        return []
    return [obj["Key"] for obj in resp["Contents"] if obj["Key"].lower().endswith(".csv")]

def read_csv_from_minio(bucket: str, key: str, s3_client: boto3.client) -> pd.DataFrame:
    obj = s3_client.get_object(Bucket=bucket, Key=key)
    return pd.read_csv(io.BytesIO(obj["Body"].read()), low_memory=False)

def write_tracking_data_to_minio(tracking_data: Dict[str, Any], bucket: str, key: str, s3_client: boto3.client) -> None:
    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(tracking_data, indent=2).encode("utf-8")
    )

def read_tracking_data_from_minio(bucket: str, key: str, s3_client: boto3.client) -> Dict[str, Any]:
    try:
        resp = s3_client.get_object(Bucket=bucket, Key=key)
        return json.loads(resp["Body"].read())
    except s3_client.exceptions.NoSuchKey:
        return {}
    except Exception as e:
        logging.error(f"Could not read tracking data: {e}")
        return {}

def save_batch_results_to_minio(batch_id: str, result_text: str, bucket: str, s3_client: boto3.client) -> bool:
    try:
        compressed = gzip.compress(result_text.encode("utf-8"))
        s3_key = f"batch_results/{batch_id}.jsonl.gz"
        s3_client.put_object(Bucket=bucket, Key=s3_key, Body=compressed)
        logging.info(f"Saved batch results to s3://{bucket}/{s3_key}")
        return True
    except Exception as e:
        logging.error(f"Failed to save batch results for {batch_id}: {e}")
        return False

# ------------------------------------------------------------------------------
#                       OpenAI Batch Submission Functions
# ------------------------------------------------------------------------------
def chunk_dataframe(df: pd.DataFrame, chunk_size: int) -> List[pd.DataFrame]:
    return [df.iloc[start:start + chunk_size] for start in range(0, len(df), chunk_size)]

def create_openai_batch_for_df(df: pd.DataFrame, client: OpenAI) -> Dict[str, Any]:
    lines = []
    invalid_rows = 0
    
    for _, row in df.iterrows():
        try:
            linkedin_url = row.get("LinkedIn_URL") or row.get("linkedin_url") or ""

            # Filter out rows with insufficient data
            has_minimum_data = any([
                row.get("job_title"), 
                row.get("position"),
                row.get("summary"),
                row.get("title_desc")
            ])
            
            if not has_minimum_data:
                invalid_rows += 1
                continue

            relevant_fields = {
                "job_title": row.get("job_title", ""),
                "current_position": row.get("position", ""),
                "summary": row.get("summary", ""),
                "description": row.get("title_desc", ""),
                "company_tags": row.get("company_tags", ""),
                "location": row.get("location", ""),
            }
            
            # Clean any None values
            for key in relevant_fields:
                if relevant_fields[key] is None:
                    relevant_fields[key] = ""

            user_prompt = f"""
            Based on the following LinkedIn profile information, provide an analysis of this candidate's professional profile:
            
            {json.dumps(relevant_fields, indent=2)}

            ---------------
            
            Return a JSON response with these five fields:
            1. "summary": A concise summary of what job position this candidate would be ideal for. Be specific about roles that would be a good fit based on their experience (more junior or more senior), skills, and background. Focus on specific role types, manufacturing specialties, and any company tags provided. Keep your response coherent without bullet points and write 6 sentences in total. Start your summary with "Ideal for ..." and make definitive statements only. NEVER include phrases like "further information would be needed" or "more details would be helpful" - if information is limited, still provide a confident assessment based on what is available.

            2. "extracted_skills": A comma-separated list of 4 key professional skills this person likely has based on their profile.

            3. "primary_industry": 1-2 primary functional areas this person works in or is best suited for.
            
            4. "leadership_level": Can be "executive", "senior_management", "management", "senior_specialist", "specialist", or "associate", "technical", "entry_level", "intern".

            5. "location": Enrich the location with the district, city or state, and country. For example "Woking" to "Woking, near London, United Kingdom".
            
            Example response format:
            {{
                "summary": "Ideal for Senior Process Development Scientist roles in a sterile CDMO, particularly in developing upstream cell culture processes for biologics manufacturing. Could excel in technical leadership positions focused on process optimization and scale-up activities ...",
                "extracted_skills": "GMP compliance, tech transfer, cell culture optimization, process scale-up",
                "primary_industry": "research and development, manufacturing operations",
                "leadership_level": "senior_management",
                "location": "San Francisco, California, USA"
            }}
            
            Pay special attention to any company_tags provided, as these indicate specific CDMO specializations that would be most relevant for this candidate's job fit.
            
            When information is limited:
            - DO NOT mention the lack of information
            - Provide a concise, decisive assessment with available data
            
            Return ONLY the JSON response with these five fields, no other text.
            """

            system_prompt = """
            You are a specialized AI assistant focused on the CDMO (Contract Development and Manufacturing Organization) industry and pharmaceutical manufacturing sector. Your primary role is to analyze LinkedIn profiles of candidates to identify their fit within the CDMO ecosystem.

            Key CDMO areas include:
            1. Research & Development: Formulation, analytical method development, tech transfer
            2. Quality Control & Assurance: GMP compliance, batch testing, validation
            3. Manufacturing & Production: Upstream/downstream processing, aseptic operations, fill-finish
            4. Regulatory Affairs: Submissions, compliance, auditing
            5. Engineering: Process engineering, facility design, equipment qualification
            6. Project Management: Cross-functional teams, client management, timeline tracking
            7. Business Development: Client acquisition, technical sales, solution design
            8. Sales: Technical sales, solution design, key account management, customer success
            9. Supply Chain: Material management, logistics, procurement

            Important CDMO-specific company tags to consider:
            1. "Small Molecule API": Focuses on API production for traditional small molecule drugs
            2. "Small Molecule Drug Product": Specializes in small molecule drug formulation and dosage form manufacturing
            3. "Sterile, Fill-Finish, Aseptic": Specializes in sterile manufacturing processes, fill-finish operations, and aseptic techniques
            4. "Biologics DS": Focuses on biologics drug substance production including cell culture and purification
            5. "CGT": Specialized in Cell and Gene Therapy manufacturing processes
            6. "Oligo & Peptide": Specializes in oligonucleotide and peptide synthesis and manufacturing
            7. "Chinese CDMO": CDMO operation based in China with potentially different regulatory framework
            8. "Generic API": Produces active pharmaceutical ingredients for generic medications
            9. "Pre-clinical CRO": Contract research organization focused on pre-clinical development
            10. "Drug Delivery": Specialized in drug delivery technologies and systems
            11. "Packaging CDMO": Focused on pharmaceutical packaging operations
            12. "Biotech": Biotechnology company, often with specialized biological product focus

            When suggesting roles, closely consider any company tags provided, as they indicate specialized CDMO areas that would be particularly relevant for the candidate.

            Focus on CDMO-specific terminology, skills, and experience relevant to companies like Pfizer, Catalent, Lonza and similar organizations.
            """

            single_request = {
                "custom_id": linkedin_url if linkedin_url else f"profile_{_}",
                "method": "POST",
                "url": "/v1/chat/completions",
                "body": {
                    "model": "gpt-4o-mini",
                    "messages": [
                        {"role": "system", "content": system_prompt},
                        {"role": "user", "content": user_prompt},
                    ],
                    "max_tokens": 400
                }
            }
            lines.append(json.dumps(single_request))
        except Exception as e:
            logging.error(f"Error processing row: {str(e)}")
            invalid_rows += 1
    
    if len(lines) == 0:
        raise ValueError("No valid rows to process in this DataFrame chunk")
        
    if invalid_rows > 0:
        logging.warning(f"Skipped {invalid_rows} rows due to insufficient data or errors")

    try:
        jsonl_data = "\n".join(lines).encode("utf-8")
        
        # Verify JSONL format is valid
        for line in jsonl_data.decode("utf-8").split("\n"):
            json.loads(line)
            
        file_resp = client.files.create(file=io.BytesIO(jsonl_data), purpose="batch")
        file_id = file_resp.id

        batch_resp = client.batches.create(
            input_file_id=file_id,
            endpoint="/v1/chat/completions",
            metadata={"description": f"Batch with {len(lines)} lines."},
            completion_window="24h"
        )

        return {
            "id": batch_resp.id,
            "status": batch_resp.status,
            "input_file_id": file_id,
            "output_file_id": batch_resp.output_file_id,
            "request_count": len(lines),
            "skipped_rows": invalid_rows
        }
    except Exception as e:
        logging.error(f"Error creating batch: {str(e)}")
        raise

def check_and_retrieve_batch(batch_id: str, client: OpenAI) -> Dict[str, Any]:
    batch = client.batches.retrieve(batch_id)
    logging.info(f"Batch {batch_id} status: {batch.status}")
    
    # Construct a more detailed response including error information if available
    response = {
        "id": batch.id,
        "status": batch.status,
        "output_file_id": batch.output_file_id,
        "error_file_id": getattr(batch, "error_file_id", None),
        "num_completed": getattr(batch.request_counts, "completed", 0) if hasattr(batch, "request_counts") else 0,
        "num_total": getattr(batch.request_counts, "total", 0) if hasattr(batch, "request_counts") else 0
    }
    
    # Log more detailed stats if available
    if hasattr(batch, "request_counts") and batch.request_counts:
        logging.info(f"Batch {batch_id} completion: {batch.request_counts.completed}/{batch.request_counts.total}")
        
    return response

def download_batch_file(file_id: str, client: OpenAI) -> str:
    file_stream = client.files.content(file_id)
    return file_stream.read().decode("utf-8")

def download_error_file(error_file_id: str, client: OpenAI) -> Dict[str, Any]:
    try:
        if not error_file_id:
            return {"error": "No error file ID provided"}
        
        file_stream = client.files.content(error_file_id)
        error_content = file_stream.read().decode("utf-8")
        
        # Try to parse the error content as JSON
        try:
            return json.loads(error_content)
        except json.JSONDecodeError:
            # If it's not valid JSON, return as plain text
            return {"raw_error": error_content}
    except Exception as e:
        logging.error(f"Failed to download error file {error_file_id}: {str(e)}")
        return {"error": str(e)}

def analyze_batch_failures(tracking_data: Dict[str, Any], client: OpenAI, s3_client: boto3.client, bucket: str) -> Dict[str, Any]:
    """
    Analyze failed batches to identify patterns and potential causes of failures.
    
    Args:
        tracking_data: Tracking data containing batch information
        client: OpenAI client
        s3_client: MinIO client
        bucket: Target bucket for diagnostic reports
        
    Returns:
        Dictionary with analysis results
    """
    failed_batches = {batch_id: info for batch_id, info in tracking_data.get("batches", {}).items() 
                     if info.get("status") in ["failed", "failed_with_details"]}
    
    if not failed_batches:
        return {"status": "no_failures_found"}
    
    analysis = {
        "failed_count": len(failed_batches),
        "failure_types": {},
        "error_patterns": {},
        "failed_batch_ids": list(failed_batches.keys()),
        "generated_at": datetime.now().isoformat(),
        "recommendations": []
    }
    
    # Extract error details and categorize failures
    for batch_id, info in failed_batches.items():
        error_details = info.get("error_details", {})
        
        # Check if error_details is not populated yet
        if not error_details and info.get("error_file_id"):
            try:
                error_details = download_error_file(info["error_file_id"], client)
                tracking_data["batches"][batch_id]["error_details"] = error_details
            except Exception as e:
                logging.error(f"Failed to download error details for batch {batch_id}: {str(e)}")
                continue
        
        # Extract and categorize error
        error_type = "unknown"
        error_message = ""
        
        if isinstance(error_details, dict):
            if "error" in error_details:
                error_message = error_details["error"]
            elif "raw_error" in error_details:
                error_message = error_details["raw_error"][:500]  # Truncate for readability
            
            # Categorize common error types
            if "rate limit" in error_message.lower():
                error_type = "rate_limit"
            elif "invalid request" in error_message.lower():
                error_type = "invalid_request"
            elif "permission" in error_message.lower():
                error_type = "permission_denied"
            elif "token" in error_message.lower() and "limit" in error_message.lower():
                error_type = "token_limit"
            elif "timeout" in error_message.lower():
                error_type = "timeout"
            elif "model" in error_message.lower() and "unavailable" in error_message.lower():
                error_type = "model_unavailable"
        
        # Count failure types
        if error_type not in analysis["failure_types"]:
            analysis["failure_types"][error_type] = 0
        analysis["failure_types"][error_type] += 1
        
        # Track error messages to find patterns
        if error_message:
            # Use first 50 chars as a key to group similar errors
            error_key = error_message[:50]
            if error_key not in analysis["error_patterns"]:
                analysis["error_patterns"][error_key] = {
                    "count": 0,
                    "full_message": error_message,
                    "batch_ids": []
                }
            analysis["error_patterns"][error_key]["count"] += 1
            analysis["error_patterns"][error_key]["batch_ids"].append(batch_id)
    
    # Generate recommendations based on error types
    if "rate_limit" in analysis["failure_types"]:
        analysis["recommendations"].append(
            "Consider reducing batch size or spacing out batch submissions to avoid rate limits."
        )
    
    if "token_limit" in analysis["failure_types"]:
        analysis["recommendations"].append(
            "Prompt or response might be too long. Consider reducing prompt complexity or checking for unusually long content in your data."
        )
    
    if "invalid_request" in analysis["failure_types"]:
        analysis["recommendations"].append(
            "Check for malformed JSON or invalid parameters in the batch requests."
        )
    
    if "model_unavailable" in analysis["failure_types"]:
        analysis["recommendations"].append(
            "The model was temporarily unavailable. Consider retrying these batches."
        )
    
    # Look for patterns in batch sizes
    batch_sizes = [info.get("request_count", 0) for info in failed_batches.values()]
    avg_size = sum(batch_sizes) / len(batch_sizes) if batch_sizes else 0
    max_size = max(batch_sizes) if batch_sizes else 0
    
    if max_size > 500:
        analysis["recommendations"].append(
            f"Large batch sizes (max: {max_size}) may contribute to failures. Consider reducing batch size to 200-500."
        )
    
    # Save analysis to bucket
    try:
        analysis_key = f"batch_failure_analysis_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
        s3_client.put_object(
            Bucket=bucket,
            Key=analysis_key,
            Body=json.dumps(analysis, indent=2).encode("utf-8")
        )
        logging.info(f"Saved batch failure analysis to s3://{bucket}/{analysis_key}")
        analysis["report_path"] = analysis_key
    except Exception as e:
        logging.error(f"Failed to save batch failure analysis: {str(e)}")
    
    return analysis

# ------------------------------------------------------------------------------
#                                   main
# ------------------------------------------------------------------------------
def main(
    mode: str = "batch_submission",
    source_bucket: str = "profile-brightdata",
    target_bucket: str = "batch-enrichment",
    tracking_key: str = "batch_enrichment.json",
    specific_csv: str = ""
):
    MAX_BATCH_SIZE = 1000  # Reducing batch size for higher reliability

    
    # Two main modes:

    #   1) "batch_submission":
    #      - Lists CSV(s) in source_bucket (or uses `specific_csv` if provided).
    #      - Reads each CSV into a DataFrame.
    #      - Splits the DataFrame into chunks if needed (50k rows).
    #      - For each chunk, creates an OpenAI Batch job.
    #      - Saves each `batch_id` to tracking_data in MinIO.

    #   2) "batch_retrieval":
    #      - Reads tracking_data from MinIO.
    #      - For each batch that isn't "completed", calls `check_and_retrieve_batch(...)`.
    #      - If completed, downloads the results and saves them as GZ in `target_bucket`.
    #      - If failed, downloads and logs error information for diagnosis.

    #   3) "analyze_failures":
    #      - Reads tracking_data from MinIO.
    #      - Analyzes all failed batches to identify patterns and potential causes.
    #      - Generates recommendations for addressing failures.
    #      - Saves analysis report to target_bucket.

    # `tracking_key` is the JSON file in `target_bucket` where we store progress:
    #   tracking_data = {
    #     "batches": {
    #       batch_id: {
    #         "csv_file": <filename>,
    #         "chunk_number": <int>,
    #         "total_chunks": <int>,
    #         "status": ...,
    #         "input_file_id": ...,
    #         "output_file_id": ...,
    #         "error_file_id": ...,
    #         "error_details": ...,
    #         "created_at": ...,
    #         "skipped_rows": ...
    #       },
    #       ...
    #     }
    #   }
    
    try:
        client = OpenAI(api_key=wmill.get_resource("f/ai-enrichment/openai").get("api_key"))

        s3_client = get_minio_client(
            endpoint=wmill.get_resource("f/ai-enrichment/minio").get("endpoint"),
            access_key=wmill.get_resource("f/ai-enrichment/minio").get("access_key"),
            secret_key=wmill.get_resource("f/ai-enrichment/minio").get("secret_key")
        )

        tracking_data = read_tracking_data_from_minio(target_bucket, tracking_key, s3_client)
        if "batches" not in tracking_data:
            tracking_data["batches"] = {}

        if mode == "batch_submission":
            submission_stats = {
                "total_csv_files": 0,
                "total_chunks": 0,
                "total_rows": 0,
                "skipped_rows": 0,
                "batches_created": 0,
                "errors": []
            }
            
            csv_files = [specific_csv] if specific_csv else list_csv_files_in_minio(source_bucket, s3_client)
            if not csv_files:
                logging.info("No CSV files found in source_bucket.")
                return
                
            submission_stats["total_csv_files"] = len(csv_files)

            for csv_file in csv_files:
                try:
                    logging.info(f"Processing CSV: {csv_file}")
                    df = read_csv_from_minio(source_bucket, csv_file, s3_client)
                    logging.info(f"DataFrame size: {len(df)} rows.")
                    
                    submission_stats["total_rows"] += len(df)

                    df_chunks = chunk_dataframe(df, MAX_BATCH_SIZE)
                    total_chunks = len(df_chunks)
                    submission_stats["total_chunks"] += total_chunks

                    for chunk_idx, df_chunk in enumerate(df_chunks, start=1):
                        try:
                            logging.info(f"Creating batch for chunk {chunk_idx}/{total_chunks}, size={len(df_chunk)}")
                            batch_info = create_openai_batch_for_df(df_chunk, client)
                            batch_id = batch_info["id"]
                            
                            submission_stats["batches_created"] += 1
                            submission_stats["skipped_rows"] += batch_info.get("skipped_rows", 0)

                            tracking_data["batches"][batch_id] = {
                                "csv_file": csv_file,
                                "chunk_number": chunk_idx,
                                "total_chunks": total_chunks,
                                "status": batch_info["status"],
                                "input_file_id": batch_info["input_file_id"],
                                "output_file_id": batch_info["output_file_id"],
                                "created_at": datetime.now().isoformat(),
                                "skipped_rows": batch_info.get("skipped_rows", 0)
                            }
                            
                            # Save tracking data after each batch to prevent data loss
                            write_tracking_data_to_minio(tracking_data, target_bucket, tracking_key, s3_client)
                            
                        except Exception as e:
                            error_msg = f"Error creating batch for chunk {chunk_idx}/{total_chunks} of {csv_file}: {str(e)}"
                            logging.error(error_msg)
                            submission_stats["errors"].append(error_msg)
                            
                except Exception as e:
                    error_msg = f"Error processing CSV file {csv_file}: {str(e)}"
                    logging.error(error_msg)
                    submission_stats["errors"].append(error_msg)

            # Save submission stats for reference
            s3_client.put_object(
                Bucket=target_bucket,
                Key=f"submission_stats_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json",
                Body=json.dumps(submission_stats, indent=2).encode("utf-8")
            )
            
            write_tracking_data_to_minio(tracking_data, target_bucket, tracking_key, s3_client)
            logging.info(f"Batch submission complete. Created {submission_stats['batches_created']} batches from {submission_stats['total_rows']} rows.")

        elif mode == "batch_retrieval":
            failed_batches = []
            
            for batch_id, binfo in tracking_data["batches"].items():
                if binfo.get("status") in ["completed", "failed_with_details"]:
                    continue

                logging.info(f"Checking batch status for {batch_id}...")
                batch_status = check_and_retrieve_batch(batch_id, client)
                new_status = batch_status["status"]
                tracking_data["batches"][batch_id]["status"] = new_status
                
                # Add request count information to tracking data
                if "num_completed" in batch_status:
                    tracking_data["batches"][batch_id]["num_completed"] = batch_status["num_completed"]
                    tracking_data["batches"][batch_id]["num_total"] = batch_status["num_total"]

                if new_status == "completed":
                    output_file_id = batch_status["output_file_id"]
                    tracking_data["batches"][batch_id]["output_file_id"] = output_file_id

                    if output_file_id:
                        logging.info(f"Batch {batch_id} is completed. Downloading results...")
                        result_text = download_batch_file(output_file_id, client)
                        success = save_batch_results_to_minio(batch_id, result_text, target_bucket, s3_client)
                        if success:
                            logging.info(f"Batch {batch_id} results saved.")
                
                elif new_status == "failed":
                    error_file_id = batch_status.get("error_file_id")
                    tracking_data["batches"][batch_id]["error_file_id"] = error_file_id
                    failed_batches.append(batch_id)
                    
                    if error_file_id:
                        logging.error(f"Batch {batch_id} failed. Downloading error details...")
                        error_details = download_error_file(error_file_id, client)
                        tracking_data["batches"][batch_id]["error_details"] = error_details
                        tracking_data["batches"][batch_id]["status"] = "failed_with_details"
                        
                        # Log some key error information
                        if isinstance(error_details, dict):
                            if "error" in error_details:
                                logging.error(f"Error in batch {batch_id}: {error_details['error']}")
                            elif "raw_error" in error_details:
                                logging.error(f"Error in batch {batch_id}: {error_details['raw_error'][:500]}...")
                
            # Save a summary of failed batches to a separate file for easier review
            if failed_batches:
                failed_batches_summary = {
                    "failed_count": len(failed_batches),
                    "failed_batches": failed_batches,
                    "generated_at": datetime.now().isoformat()
                }
                s3_client.put_object(
                    Bucket=target_bucket,
                    Key=f"failed_batches_summary.json",
                    Body=json.dumps(failed_batches_summary, indent=2).encode("utf-8")
                )
                logging.info(f"Saved summary of {len(failed_batches)} failed batches to failed_batches_summary.json")

            write_tracking_data_to_minio(tracking_data, target_bucket, tracking_key, s3_client)
            logging.info("Batch retrieval complete.")

        elif mode == "analyze_failures":
            logging.info("Analyzing failed batches...")
            analysis = analyze_batch_failures(tracking_data, client, s3_client, target_bucket)
            
            # Log key findings
            logging.info(f"Found {analysis['failed_count']} failed batches")
            if "failure_types" in analysis:
                for failure_type, count in analysis["failure_types"].items():
                    logging.info(f"- {failure_type}: {count} batches")
            
            if "recommendations" in analysis:
                logging.info("Recommendations:")
                for i, rec in enumerate(analysis["recommendations"], 1):
                    logging.info(f"{i}. {rec}")
            
            # Save updated tracking data with any new error details
            write_tracking_data_to_minio(tracking_data, target_bucket, tracking_key, s3_client)
            logging.info("Failure analysis complete.")
            
            # Return the analysis for workflow usage
            return analysis

        else:
            logging.error(f"Unknown mode: {mode}. Must be 'batch_submission', 'batch_retrieval', or 'analyze_failures'.")

    except Exception as e:
        logging.error(f"Error in main function: {str(e)}")
        raise
