import os
import io
import json
import logging
import pandas as pd
import boto3
from botocore.config import Config
from datetime import datetime
from typing import Dict, Any, List, Tuple, Optional
from openai import OpenAI
import wmill
import matplotlib.pyplot as plt
from collections import Counter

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

def read_tracking_data_from_minio(bucket: str, key: str, s3_client: boto3.client) -> Dict[str, Any]:
    try:
        resp = s3_client.get_object(Bucket=bucket, Key=key)
        return json.loads(resp["Body"].read())
    except s3_client.exceptions.NoSuchKey:
        return {}
    except Exception as e:
        logging.error(f"Could not read tracking data: {e}")
        return {}

def save_analysis_to_minio(analysis: Dict[str, Any], bucket: str, key: str, s3_client: boto3.client) -> bool:
    try:
        s3_client.put_object(
            Bucket=bucket,
            Key=key,
            Body=json.dumps(analysis, indent=2).encode("utf-8")
        )
        logging.info(f"Saved analysis to s3://{bucket}/{key}")
        return True
    except Exception as e:
        logging.error(f"Failed to save analysis: {e}")
        return False

def save_figure_to_minio(fig, bucket: str, key: str, s3_client: boto3.client) -> bool:
    try:
        buf = io.BytesIO()
        fig.savefig(buf, format='png', dpi=300, bbox_inches='tight')
        buf.seek(0)
        s3_client.put_object(
            Bucket=bucket,
            Key=key,
            Body=buf.getvalue(),
            ContentType='image/png'
        )
        logging.info(f"Saved figure to s3://{bucket}/{key}")
        plt.close(fig)
        return True
    except Exception as e:
        logging.error(f"Failed to save figure: {e}")
        return False

# ------------------------------------------------------------------------------
#                       OpenAI Batch Analysis Functions
# ------------------------------------------------------------------------------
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

def get_batch_details(batch_id: str, client: OpenAI) -> Dict[str, Any]:
    try:
        batch = client.batches.retrieve(batch_id)
        
        # Extract all available information
        details = {
            "id": batch.id,
            "status": batch.status,
            "created_at": datetime.fromtimestamp(batch.created_at).isoformat() if hasattr(batch, "created_at") and isinstance(batch.created_at, (int, float)) else 
                          (batch.created_at.isoformat() if hasattr(batch, "created_at") and hasattr(batch.created_at, "isoformat") else None),
            "expires_at": datetime.fromtimestamp(batch.expires_at).isoformat() if hasattr(batch, "expires_at") and isinstance(batch.expires_at, (int, float)) else
                         (batch.expires_at.isoformat() if hasattr(batch, "expires_at") and hasattr(batch.expires_at, "isoformat") else None),
            "completion_window": batch.completion_window if hasattr(batch, "completion_window") else None,
            "input_file_id": batch.input_file_id if hasattr(batch, "input_file_id") else None,
            "output_file_id": batch.output_file_id if hasattr(batch, "output_file_id") else None,
            "error_file_id": batch.error_file_id if hasattr(batch, "error_file_id") else None,
            "request_counts": {
                "total": batch.request_counts.total if hasattr(batch, "request_counts") and hasattr(batch.request_counts, "total") else 0,
                "completed": batch.request_counts.completed if hasattr(batch, "request_counts") and hasattr(batch.request_counts, "completed") else 0,
                "failed": batch.request_counts.failed if hasattr(batch, "request_counts") and hasattr(batch.request_counts, "failed") else 0
            },
            "endpoint": batch.endpoint if hasattr(batch, "endpoint") else None,
            "error": batch.error if hasattr(batch, "error") else None
        }
        
        # Add metadata if it exists
        if hasattr(batch, "metadata") and batch.metadata:
            details["metadata"] = batch.metadata
            
        return details
    except Exception as e:
        logging.error(f"Failed to retrieve batch {batch_id}: {str(e)}")
        return {"id": batch_id, "error": str(e)}

def extract_error_patterns(error_details: Dict[str, Any]) -> Tuple[str, str]:
    """
    Extract error type and message from error details
    """
    error_type = "unknown"
    error_message = ""
    
    if isinstance(error_details, dict):
        if "error" in error_details:
            error_message = error_details["error"]
        elif "raw_error" in error_details:
            error_message = error_details["raw_error"][:500]
        
        # Categorize common error types with more specific patterns
        if "rate limit" in error_message.lower():
            error_type = "rate_limit"
        elif "exceeded your current quota" in error_message.lower():
            error_type = "quota_exceeded"
        elif "invalid request" in error_message.lower():
            error_type = "invalid_request"
        elif "malformed" in error_message.lower() and "json" in error_message.lower():
            error_type = "malformed_json"
        elif "permission" in error_message.lower():
            error_type = "permission_denied"
        elif "token" in error_message.lower() and "limit" in error_message.lower():
            error_type = "token_limit"
        elif "maximum context length" in error_message.lower():
            error_type = "context_length_exceeded"
        elif "timeout" in error_message.lower():
            error_type = "timeout"
        elif "model" in error_message.lower() and "unavailable" in error_message.lower():
            error_type = "model_unavailable"
        elif "input file" in error_message.lower() and ("missing" in error_message.lower() or "not found" in error_message.lower()):
            error_type = "input_file_missing"
        elif "batch" in error_message.lower() and "expired" in error_message.lower():
            error_type = "batch_expired"
        elif "internal server error" in error_message.lower():
            error_type = "internal_server_error"
    
    return error_type, error_message

def generate_error_fingerprint(error_message: str) -> str:
    """
    Generate a fingerprint for grouping similar errors
    This helps identify patterns by looking at the most unique parts of errors
    """
    if not error_message:
        return "empty_error_message"
    
    # For longer error messages, use a combination of the start and specific error indicators
    words = error_message.lower().split()
    if len(words) > 10:
        # Get first 5 words and look for key error indicators
        fingerprint = " ".join(words[:5])
        
        # Add key identifier phrases if found
        error_indicators = ["failed", "error:", "exception:", "invalid", "cannot", "unable to"]
        for indicator in error_indicators:
            if indicator in error_message.lower():
                # Get 3 words after the indicator
                idx = error_message.lower().find(indicator)
                if idx >= 0:
                    end_idx = error_message.find(".", idx)
                    if end_idx == -1:
                        end_idx = len(error_message)
                    fingerprint += " | " + error_message[idx:min(idx+50, end_idx)].strip()
                    break
        
        return fingerprint
    else:
        # For short messages, use the whole thing
        return error_message.lower()

def analyze_batch_error_times(failed_batches: Dict[str, Dict[str, Any]]) -> Dict[str, Any]:
    """
    Analyze failed batches by time to identify potential time-related patterns
    """
    time_analysis = {
        "by_hour": {},
        "by_day": {},
        "time_between_failures": []
    }
    
    # Sort batches by creation time
    sorted_batches = []
    for batch_id, info in failed_batches.items():
        if "created_at" in info and info["created_at"]:
            try:
                created_at = info["created_at"]
                if isinstance(created_at, (int, float)):
                    # Handle Unix timestamp
                    created_at = datetime.fromtimestamp(created_at)
                elif isinstance(created_at, str):
                    # Parse from ISO format if it's a string
                    created_at = datetime.fromisoformat(created_at.replace('Z', '+00:00'))
                sorted_batches.append((batch_id, info, created_at))
            except Exception as e:
                logging.warning(f"Could not parse timestamp for batch {batch_id}: {e}")
                continue
    
    if not sorted_batches:
        return time_analysis
        
    sorted_batches.sort(key=lambda x: x[2])
    
    # Count failures by hour and day
    for _, info, created_at in sorted_batches:
        hour = created_at.strftime("%Y-%m-%d %H:00")
        day = created_at.strftime("%Y-%m-%d")
        
        if hour not in time_analysis["by_hour"]:
            time_analysis["by_hour"][hour] = 0
        time_analysis["by_hour"][hour] += 1
        
        if day not in time_analysis["by_day"]:
            time_analysis["by_day"][day] = 0
        time_analysis["by_day"][day] += 1
    
    # Calculate time between successive failures
    for i in range(1, len(sorted_batches)):
        prev_time = sorted_batches[i-1][2]
        curr_time = sorted_batches[i][2]
        delta_seconds = (curr_time - prev_time).total_seconds()
        time_analysis["time_between_failures"].append(delta_seconds)
    
    # Find potential burst periods (many failures in short time)
    if time_analysis["time_between_failures"]:
        avg_time_between = sum(time_analysis["time_between_failures"]) / len(time_analysis["time_between_failures"])
        time_analysis["average_seconds_between_failures"] = avg_time_between
        
        # Identify bursts (clusters of failures with less than 5 min between them)
        burst_threshold = 5 * 60  # 5 minutes in seconds
        bursts = []
        current_burst = []
        
        for i, delta in enumerate(time_analysis["time_between_failures"]):
            if delta < burst_threshold:
                if not current_burst:
                    # Add the batch before this one as the start of the burst
                    current_burst.append(sorted_batches[i][0])
                # Add the current batch to the burst
                current_burst.append(sorted_batches[i+1][0])
            else:
                if current_burst and len(current_burst) >= 3:  # Consider it a burst if 3+ failures
                    bursts.append(current_burst)
                current_burst = []
        
        if current_burst and len(current_burst) >= 3:
            bursts.append(current_burst)
            
        time_analysis["failure_bursts"] = bursts
    
    return time_analysis

def generate_error_visualizations(analysis: Dict[str, Any], bucket: str, s3_client: boto3.client) -> List[str]:
    """
    Generate visualizations for error analysis and save to MinIO
    """
    saved_figures = []
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    
    # 1. Error types pie chart
    if "error_types" in analysis and analysis["error_types"]:
        try:
            fig, ax = plt.subplots(figsize=(10, 8))
            labels = list(analysis["error_types"].keys())
            sizes = list(analysis["error_types"].values())
            
            # Sort by frequency
            sorted_data = sorted(zip(labels, sizes), key=lambda x: x[1], reverse=True)
            labels = [x[0] for x in sorted_data]
            sizes = [x[1] for x in sorted_data]
            
            ax.pie(sizes, labels=labels, autopct='%1.1f%%', startangle=90)
            ax.axis('equal')
            plt.title('Failed Batches by Error Type')
            
            key = f"error_analysis/error_types_pie_{timestamp}.png"
            if save_figure_to_minio(fig, bucket, key, s3_client):
                saved_figures.append(key)
        except Exception as e:
            logging.error(f"Failed to create error types pie chart: {e}")
    
    # 2. Failures by day bar chart
    if "time_analysis" in analysis and "by_day" in analysis["time_analysis"]:
        try:
            time_data = analysis["time_analysis"]["by_day"]
            days = list(time_data.keys())
            counts = list(time_data.values())
            
            # Sort by date
            sorted_data = sorted(zip(days, counts))
            days = [x[0] for x in sorted_data]
            counts = [x[1] for x in sorted_data]
            
            fig, ax = plt.subplots(figsize=(12, 6))
            ax.bar(days, counts)
            plt.xticks(rotation=45, ha='right')
            plt.title('Failed Batches by Day')
            plt.xlabel('Date')
            plt.ylabel('Number of Failures')
            plt.tight_layout()
            
            key = f"error_analysis/failures_by_day_{timestamp}.png"
            if save_figure_to_minio(fig, bucket, key, s3_client):
                saved_figures.append(key)
        except Exception as e:
            logging.error(f"Failed to create failures by day chart: {e}")
    
    return saved_figures

def analyze_failed_batches(batch_ids: List[str], client: OpenAI, s3_client: boto3.client, bucket: str) -> Dict[str, Any]:
    """
    Analyze failed batches to identify detailed failure reasons and patterns
    
    Args:
        batch_ids: List of failed batch IDs to analyze
        client: OpenAI client
        s3_client: MinIO client
        bucket: Target bucket for diagnostic reports
        
    Returns:
        Dictionary with detailed analysis results
    """
    analysis = {
        "failed_count": len(batch_ids),
        "error_types": {},
        "error_patterns": {},
        "failed_batch_details": {},
        "generated_at": datetime.now().isoformat(),
        "recommendations": [],
        "next_steps": []
    }
    
    # Detailed error pattern tracking
    error_fingerprints = {}
    request_failures_by_batch = {}
    retrieval_errors = 0
    
    # Retrieve and analyze each batch in detail
    for batch_id in batch_ids:
        try:
            batch_details = get_batch_details(batch_id, client)
            
            # Check if we got an error during retrieval
            if "error" in batch_details and "id" in batch_details and len(batch_details) <= 2:
                retrieval_errors += 1
                logging.warning(f"Could not retrieve complete details for batch {batch_id}: {batch_details.get('error')}")
                
            analysis["failed_batch_details"][batch_id] = batch_details
            
            # Get error file if available
            error_details = {}
            if batch_details.get("error_file_id"):
                error_details = download_error_file(batch_details["error_file_id"], client)
                batch_details["error_details"] = error_details
            
            # Extract request failures if available
            if isinstance(error_details, dict) and "errors" in error_details and isinstance(error_details["errors"], list):
                request_failures = error_details["errors"]
                request_failures_by_batch[batch_id] = len(request_failures)
                
                # Analyze individual request failures for deeper insights
                for req_error in request_failures:
                    error_message = req_error.get("error", {}).get("message", "")
                    if error_message:
                        fingerprint = generate_error_fingerprint(error_message)
                        if fingerprint not in error_fingerprints:
                            error_fingerprints[fingerprint] = {
                                "count": 0,
                                "sample_message": error_message,
                                "batch_ids": set()
                            }
                        error_fingerprints[fingerprint]["count"] += 1
                        error_fingerprints[fingerprint]["batch_ids"].add(batch_id)
            
            # Extract overall batch error
            batch_error_type, batch_error_message = "unknown", ""
            
            # Check for error in batch.error first
            if batch_details.get("error"):
                batch_error_message = batch_details["error"]
                batch_error_type, _ = extract_error_patterns({"error": batch_error_message})
            # If not found, check error_details
            elif error_details:
                batch_error_type, batch_error_message = extract_error_patterns(error_details)
            
            # Track error types
            if batch_error_type not in analysis["error_types"]:
                analysis["error_types"][batch_error_type] = 0
            analysis["error_types"][batch_error_type] += 1
            
            # Track error patterns
            if batch_error_message:
                error_key = batch_error_message[:100].replace("\n", " ")
                if error_key not in analysis["error_patterns"]:
                    analysis["error_patterns"][error_key] = {
                        "count": 0,
                        "full_message": batch_error_message,
                        "batch_ids": [],
                        "error_type": batch_error_type
                    }
                analysis["error_patterns"][error_key]["count"] += 1
                analysis["error_patterns"][error_key]["batch_ids"].append(batch_id)
        
        except Exception as e:
            retrieval_errors += 1
            logging.error(f"Error analyzing batch {batch_id}: {str(e)}")
            analysis["failed_batch_details"][batch_id] = {"id": batch_id, "analysis_error": str(e)}
    
    # Check if all batches had retrieval errors
    if retrieval_errors == len(batch_ids):
        logging.error(f"All {retrieval_errors} batches failed during retrieval. Check API access and batch IDs.")
        analysis["critical_error"] = f"Failed to retrieve details for all {retrieval_errors} batches. Check OpenAI API access and batch IDs."
        analysis["recommendations"].append("Verify OpenAI API key permissions and that all batch IDs are valid")
        
        # Save basic error report
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        error_key = f"error_analysis/retrieval_errors_{timestamp}.json"
        save_analysis_to_minio(analysis, bucket, error_key, s3_client)
        analysis["report_path"] = error_key
        return analysis
    
    # If we had some retrieval errors but not all, add a note
    if retrieval_errors > 0:
        logging.warning(f"{retrieval_errors} out of {len(batch_ids)} batches had retrieval errors")
        analysis["retrieval_errors"] = retrieval_errors
    
    # Add detailed request failure patterns
    analysis["request_failure_fingerprints"] = {
        k: {"count": v["count"], "sample_message": v["sample_message"], "batch_count": len(v["batch_ids"])}
        for k, v in error_fingerprints.items()
    }
    
    # Sort fingerprints by count
    analysis["top_request_failures"] = sorted(
        analysis["request_failure_fingerprints"].items(),
        key=lambda x: x[1]["count"], 
        reverse=True
    )[:10]  # Top 10 most common
    
    # Analyze batch sizes
    batch_sizes = []
    for batch_id, details in analysis["failed_batch_details"].items():
        if "request_counts" in details and details["request_counts"].get("total"):
            batch_sizes.append(details["request_counts"]["total"])
    
    if batch_sizes:
        analysis["batch_size_stats"] = {
            "min": min(batch_sizes),
            "max": max(batch_sizes),
            "avg": sum(batch_sizes) / len(batch_sizes),
            "total_requests": sum(batch_sizes)
        }
    
    # Analyze timing patterns
    analysis["time_analysis"] = analyze_batch_error_times(analysis["failed_batch_details"])
    
    # Generate recommendations based on error types
    recommendations = []
    
    # Rate limit recommendations
    if analysis["error_types"].get("rate_limit", 0) > 0 or analysis["error_types"].get("quota_exceeded", 0) > 0:
        recommendations.append(
            "Rate limits encountered. Consider implementing exponential backoff and retry logic "
            "or reducing concurrent batch submissions."
        )
        
        # If we have burst failures, add specific recommendation
        if analysis["time_analysis"].get("failure_bursts", []):
            burst_count = len(analysis["time_analysis"]["failure_bursts"])
            recommendations.append(
                f"Detected {burst_count} burst failure periods where multiple batches failed in rapid succession. "
                "Space out batch submissions by at least 5-10 minutes between batches."
            )
    
    # Token limit recommendations
    if analysis["error_types"].get("token_limit", 0) > 0 or analysis["error_types"].get("context_length_exceeded", 0) > 0:
        recommendations.append(
            "Token or context length limits exceeded. Consider reducing prompt complexity, breaking down prompts, "
            "or using a model with larger context window."
        )
    
    # Invalid request recommendations
    if analysis["error_types"].get("invalid_request", 0) > 0 or analysis["error_types"].get("malformed_json", 0) > 0:
        recommendations.append(
            "Invalid requests detected. Check JSON formatting, ensure all required parameters are provided, "
            "and validate input data before submission."
        )
    
    # Timeouts
    if analysis["error_types"].get("timeout", 0) > 0:
        recommendations.append(
            "Request timeouts encountered. Consider breaking down large batch requests into smaller chunks, "
            "or check for complex prompts that may be causing processing delays."
        )
    
    # Model unavailability
    if analysis["error_types"].get("model_unavailable", 0) > 0:
        recommendations.append(
            "Model unavailability errors detected. These are typically temporary; "
            "implement retry logic with exponential backoff to handle these gracefully."
        )
    
    # Batch size recommendations based on analysis
    if "batch_size_stats" in analysis:
        if analysis["batch_size_stats"]["max"] > 500:
            recommendations.append(
                f"Large batch sizes (max: {analysis['batch_size_stats']['max']}) may contribute to failures. "
                f"Consider reducing batch size to 200-500 requests per batch."
            )
    
    # Add all recommendations
    analysis["recommendations"] = recommendations
    
    # Next steps
    analysis["next_steps"] = [
        "Implement robust error handling and retry logic for transient failures",
        "Consider reducing batch sizes to improve reliability",
        "Monitor API usage to prevent rate limit issues",
        "Validate input data before batch submission to prevent format errors",
        "For high-priority batches that need to be reprocessed, use the batch_ids provided in the failure report"
    ]
    
    # Generate visualizations
    charts = generate_error_visualizations(analysis, bucket, s3_client)
    if charts:
        analysis["visualization_files"] = charts
    
    # Save the complete analysis report
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    analysis_key = f"error_analysis/detailed_batch_failure_analysis_{timestamp}.json"
    save_analysis_to_minio(analysis, bucket, analysis_key, s3_client)
    analysis["report_path"] = analysis_key
    
    # Create simplified summary for quick review
    summary = {
        "total_failed_batches": len(batch_ids),
        "primary_error_types": {k: v for k, v in sorted(analysis["error_types"].items(), key=lambda x: x[1], reverse=True)},
        "top_error_patterns": [
            {"message": k[:100], "count": v["count"], "type": v["error_type"]}
            for k, v in sorted(analysis["error_patterns"].items(), key=lambda x: x[1]["count"], reverse=True)[:5]
        ],
        "batch_size_issues": "batch_size_stats" in analysis and analysis["batch_size_stats"]["max"] > 500,
        "rate_limit_issues": analysis["error_types"].get("rate_limit", 0) > 0 or analysis["error_types"].get("quota_exceeded", 0) > 0,
        "key_recommendations": recommendations[:3] if len(recommendations) > 3 else recommendations,
        "full_report_path": analysis_key,
        "visualization_files": analysis.get("visualization_files", []),
        "generated_at": analysis["generated_at"]
    }
    
    summary_key = f"error_analysis/batch_failure_summary_{timestamp}.json"
    save_analysis_to_minio(summary, bucket, summary_key, s3_client)
    analysis["summary_path"] = summary_key
    
    return analysis

def get_failing_batch_ids(tracking_data: Dict[str, Any], max_batches: Optional[int] = None) -> List[str]:
    """
    Get IDs of failed batches from tracking data
    
    Args:
        tracking_data: Tracking data containing batch information
        max_batches: Optional limit on number of batches to analyze
        
    Returns:
        List of failed batch IDs
    """
    failed_batches = [
        batch_id for batch_id, info in tracking_data.get("batches", {}).items()
        if info.get("status") in ["failed", "failed_with_details"]
    ]
    
    if max_batches and len(failed_batches) > max_batches:
        logging.info(f"Limiting analysis to {max_batches} of {len(failed_batches)} failed batches")
        return failed_batches[:max_batches]
    
    return failed_batches

def main(
    target_bucket: str = "batch-enrichment",
    tracking_key: str = "batch_enrichment.json",
    max_batches: Optional[int] = None,
    specific_batch_ids: Optional[List[str]] = None
):
    """
    Analyze failed OpenAI batches and generate detailed error report
    
    Args:
        target_bucket: MinIO bucket where tracking data and reports are stored
        tracking_key: JSON file in target_bucket with batch tracking data
        max_batches: Optional limit on number of batches to analyze
        specific_batch_ids: Optional list of specific batch IDs to analyze
        
    Returns:
        Dictionary with analysis results and report paths
    """
    try:
        client = OpenAI(api_key=wmill.get_resource("f/ai-enrichment/openai").get("api_key"))

        s3_client = get_minio_client(
            endpoint=wmill.get_resource("f/ai-enrichment/minio").get("endpoint"),
            access_key=wmill.get_resource("f/ai-enrichment/minio").get("access_key"),
            secret_key=wmill.get_resource("f/ai-enrichment/minio").get("secret_key")
        )

        # Get batch IDs to analyze
        if specific_batch_ids:
            logging.info(f"Analyzing {len(specific_batch_ids)} specific batches")
            batch_ids = specific_batch_ids
        else:
            logging.info("Reading tracking data to find failed batches")
            tracking_data = read_tracking_data_from_minio(target_bucket, tracking_key, s3_client)
            batch_ids = get_failing_batch_ids(tracking_data, max_batches)
            
            if not batch_ids:
                logging.info("No failed batches found in tracking data")
                return {"status": "no_failures_found"}
                
            logging.info(f"Found {len(batch_ids)} failed batches to analyze")

        # Analyze failed batches
        analysis = analyze_failed_batches(batch_ids, client, s3_client, target_bucket)
        
        # Log summary of findings
        logging.info(f"Analysis complete for {analysis['failed_count']} batches")
        logging.info("Primary error types:")
        for error_type, count in sorted(analysis["error_types"].items(), key=lambda x: x[1], reverse=True):
            logging.info(f"  - {error_type}: {count} batches")
            
        if analysis.get("recommendations"):
            logging.info("Top recommendations:")
            for i, rec in enumerate(analysis["recommendations"][:3], 1):
                logging.info(f"  {i}. {rec}")
                
        logging.info(f"Full report saved to: {analysis['report_path']}")
        if "summary_path" in analysis:
            logging.info(f"Summary report saved to: {analysis['summary_path']}")
            
        return {
            "status": "analysis_complete",
            "failed_count": analysis["failed_count"],
            "report_path": analysis["report_path"],
            "summary_path": analysis.get("summary_path"),
            "visualization_files": analysis.get("visualization_files", [])
        }
            
    except Exception as e:
        logging.error(f"Error in main function: {str(e)}")
        raise
