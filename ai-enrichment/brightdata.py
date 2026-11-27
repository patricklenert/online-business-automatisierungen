import requests
import csv
import time
import os
import io
import logging
from datetime import datetime
import boto3
from botocore.client import Config
import wmill

# Set up logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(f"linkedin_scraping_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"),
        logging.StreamHandler()
    ]
)

# Brightdata API configuration
BRIGHTDATA_API_URL = "https://api.brightdata.com/datasets/v3/trigger"

def get_minio_client(minio_config):
    """Create and return a MinIO/S3 client."""
    endpoint = minio_config.get("endpoint")
    if not endpoint:
        raise ValueError("MinIO endpoint is missing in the configuration")
    
    # Ensure the endpoint has a proper URL scheme
    if not endpoint.startswith(('http://', 'https://')):
        endpoint = f"https://{endpoint}"
        logging.info(f"Added https:// prefix to MinIO endpoint: {endpoint}")
    
    try:
        client = boto3.client(
            's3',
            endpoint_url=endpoint,
            aws_access_key_id=minio_config.get("access_key"),
            aws_secret_access_key=minio_config.get("secret_key"),
            config=Config(signature_version='s3v4'),
            region_name='us-east-1'  # This can be any region for MinIO
        )
        
        # Test the connection with a simple operation
        client.list_buckets()
        return client
    except Exception as e:
        logging.error(f"Failed to connect to MinIO at {endpoint}: {str(e)}")
        raise ValueError(f"MinIO connection failed: {str(e)}")

def read_linkedin_urls_from_minio(bucket_name, object_key, s3_client):
    """Read LinkedIn profile URLs from a CSV file stored in MinIO."""
    urls = []
    try:
        # Get the CSV file from MinIO
        response = s3_client.get_object(Bucket=bucket_name, Key=object_key)
        csv_content = response['Body'].read().decode('utf-8')
        
        # Parse CSV content
        csv_file = io.StringIO(csv_content)
        reader = csv.reader(csv_file)
        
        # Skip header if it exists
        header = next(reader, None)
        
        # Determine which column contains the URLs
        url_column = 0  # Default to first column
        if header:
            for i, col in enumerate(header):
                if 'linkedin profile' in col.lower():
                    url_column = i
                    break
        
        for row in reader:
            if row and len(row) > url_column:
                url = row[url_column].strip()
                if url and 'linkedin.com/in/' in url:
                    urls.append(url)
    except Exception as e:
        logging.error(f"Error reading CSV file from MinIO: {e}")
    
    logging.info(f"Found {len(urls)} LinkedIn profile URLs in the CSV file")
    return urls

def list_csv_files_in_minio(bucket_name, s3_client):
    """List all CSV files in the specified MinIO bucket."""
    try:
        response = s3_client.list_objects_v2(Bucket=bucket_name)
        
        if 'Contents' not in response:
            return []
        
        csv_files = [obj['Key'] for obj in response['Contents'] 
                    if obj['Key'].lower().endswith('.csv')]
        return csv_files
    except Exception as e:
        logging.error(f"Error listing CSV files in MinIO bucket: {e}")
        return []

def get_progress_tracker(bucket_name, tracker_file, s3_client):
    """Get the progress tracker that records which files and URLs have been processed."""
    try:
        response = s3_client.get_object(Bucket=bucket_name, Key=tracker_file)
        content = response['Body'].read().decode('utf-8')
        progress = {
            "files": {},
            "global_batch": 0
        }
        
        for line in content.splitlines():
            if not line.strip() or line.startswith('#'):
                continue
            
            # Special line for global batch counter
            if line.startswith("GLOBAL_BATCH:"):
                try:
                    progress["global_batch"] = int(line.split(':')[1])
                    continue
                except (ValueError, IndexError):
                    pass
            
            parts = line.strip().split(':')
            if len(parts) >= 3:
                file_name = parts[0]
                try:
                    last_index = int(parts[1])
                    processed_count = int(parts[2])
                    progress["files"][file_name] = {
                        "last_index": last_index,
                        "processed_count": processed_count
                    }
                except ValueError:
                    # If we can't parse the values, assume file is complete
                    progress["files"][file_name] = {
                        "last_index": -1,
                        "processed_count": 0
                    }
            else:
                # Legacy format - just filename means fully processed
                progress["files"][parts[0]] = {
                    "last_index": -1,
                    "processed_count": 0
                }
        
        return progress
    except Exception as e:
        # If the tracker file doesn't exist yet, return an empty dict
        logging.info(f"No progress tracker file found or error reading it: {e}")
        
        # Create an empty tracker file with a proper header so it exists for future operations
        try:
            initial_content = "# LinkedIn profile scraping progress tracker\n# format: filename:last_processed_index:processed_row_count\n# GLOBAL_BATCH:0 tracks the global batch counter\n# -1 index means file is fully processed\nGLOBAL_BATCH:0\n"
            s3_client.put_object(
                Bucket=bucket_name,
                Key=tracker_file,
                Body=initial_content.encode('utf-8'),
                ContentType='text/plain'
            )
            logging.info(f"Created empty progress tracker file: {tracker_file}")
        except Exception as create_error:
            logging.error(f"Failed to create progress tracker file: {create_error}")
        
        return {"files": {}, "global_batch": 0}

def update_progress_tracker(bucket_name, tracker_file, file_name, last_index, s3_client, processed_count=0, global_batch=None):
    """Update the progress tracker with the latest processing information."""
    try:
        # Get existing progress
        progress = get_progress_tracker(bucket_name, tracker_file, s3_client)
        
        # Update the global batch counter if provided
        if global_batch is not None:
            progress["global_batch"] = global_batch
        
        # Update the progress for this file
        if file_name in progress["files"]:
            # If we already have an entry for this file, update it
            current_entry = progress["files"][file_name]
            current_processed = current_entry.get("processed_count", 0)
            # Only increase the processed count if we're processing more
            if processed_count > 0:
                new_processed_count = current_processed + processed_count
            else:
                new_processed_count = current_processed
                
            progress["files"][file_name] = {
                "last_index": last_index,
                "processed_count": new_processed_count
            }
        else:
            # New file entry
            progress["files"][file_name] = {
                "last_index": last_index,
                "processed_count": processed_count
            }
        
        # Convert to string format
        content_lines = [f"GLOBAL_BATCH:{progress['global_batch']}"]
        for file, data in progress["files"].items():
            line = f"{file}:{data['last_index']}:{data['processed_count']}"
            content_lines.append(line)
        
        content = "# LinkedIn profile scraping progress tracker\n# format: filename:last_processed_index:processed_row_count\n# GLOBAL_BATCH:X tracks the global batch counter\n# -1 index means file is fully processed\n" + "\n".join(content_lines)
        
        # Write back to MinIO
        s3_client.put_object(
            Bucket=bucket_name,
            Key=tracker_file,
            Body=content.encode('utf-8'),
            ContentType='text/plain'
        )
        
        if last_index == -1:
            logging.info(f"Updated progress tracker: {file_name} is fully processed, total rows processed: {progress['files'][file_name]['processed_count']}, global batch: {progress['global_batch']}")
        else:
            logging.info(f"Updated progress tracker: {file_name} processed up to index {last_index}, total rows processed: {progress['files'][file_name]['processed_count']}, global batch: {progress['global_batch']}")
        
        return True
    except Exception as e:
        logging.error(f"Error updating progress tracker: {e}")
        return False

def process_batch(urls_batch, batch_num, brightdata_config, sftp_config, current_file=None):
    """Process a batch of LinkedIn profile URLs using Brightdata API with SFTP delivery."""
    headers = {
        "Authorization": f"Bearer {brightdata_config.get('api_key')}",
        "Content-Type": "application/json",
    }
    
    params = {
        "dataset_id": brightdata_config.get("dataset_id"),
        "include_errors": "true",
    }
    
    # Format input data for the API
    input_data = [{"url": url} for url in urls_batch]
    
    # Add file name to batch identifier if available
    batch_identifier = f"{current_file}_batch{batch_num}" if current_file else f"batch{batch_num}"
    
    # SFTP delivery configuration
    data = {
        "deliver": {
            "type": "sftp",
            "filename": {
                "template": "{[snapshot_id]}_" + batch_identifier,
                "extension": "json"
            },
            "path": sftp_config.get("host"),
            "port": sftp_config.get("port", "2022"),
            "credentials": {
                "username": sftp_config.get("username"),
                "password": sftp_config.get("password"),
            },
            "directory": sftp_config.get("directory", ""),
            "compress": sftp_config.get("compress", True)
        },
        "input": input_data,
    }
    
    try:
        logging.info(f"Sending batch {batch_identifier} with {len(urls_batch)} URLs to Brightdata API")
        response = requests.post(BRIGHTDATA_API_URL, headers=headers, params=params, json=data)
        response_data = response.json()
        
        if response.status_code == 200:
            logging.info(f"Batch {batch_identifier} successfully submitted. Response: {response_data}")
            return True, response_data
        else:
            logging.error(f"Batch {batch_identifier} failed. Status code: {response.status_code}. Response: {response_data}")
            return False, response_data
    
    except Exception as e:
        logging.error(f"Error processing batch {batch_identifier}: {e}")
        return False, str(e)

def main(test_limit: int = None):
    """
    Main function to process LinkedIn profile URLs with budget constraints.
    This is the entry point for Windmill.dev.
    
    Args:
        wmill: Windmill module (automatically injected by Windmill)
        test_limit: Optional integer to limit the number of rows to process (for testing)
    
    Returns:
        dict: Summary of the processing results
    """
    
    try:
        # Get configurations from Windmill resources
        brightdata_config = wmill.get_resource("f/ai-enrichment/brightdata")
        minio_config = wmill.get_resource("f/ai-enrichment/minio")
        linkedin_config = wmill.get_resource("f/ai-enrichment/linkedin_scraper")
        sftp_config = wmill.get_resource("f/ai-enrichment/sftp")
        
        # Validate required configurations
        if not brightdata_config or not brightdata_config.get("api_key") or not brightdata_config.get("dataset_id"):
            error_msg = "Brightdata configuration missing or incomplete in 'f/ai-enrichment/brightdata' resource"
            logging.error(error_msg)
            return {"error": error_msg, "status": "failed"}
        
        if not minio_config or not minio_config.get("access_key") or not minio_config.get("secret_key") or not minio_config.get("endpoint"):
            error_msg = "MinIO configuration missing or incomplete in 'f/ai-enrichment/minio' resource"
            logging.error(error_msg)
            return {"error": error_msg, "status": "failed"}
        
        if not linkedin_config:
            error_msg = "LinkedIn configuration missing in 'f/ai-enrichment/linkedin_scraper' resource"
            logging.error(error_msg)
            return {"error": error_msg, "status": "failed"}
            
        if not sftp_config or not sftp_config.get("host") or not sftp_config.get("username") or not sftp_config.get("password"):
            error_msg = "SFTP configuration missing or incomplete in 'f/ai-enrichment/sftp' resource"
            logging.error(error_msg)
            return {"error": error_msg, "status": "failed"}
        
        # Extract configuration values
        input_bucket = linkedin_config.get("input_bucket", "linkedin-urls")
        output_directory = linkedin_config.get("output_directory", "")
        batch_size = int(linkedin_config.get("batch_size", 100))
        batch_delay = int(linkedin_config.get("batch_delay", 5))
        max_profiles_per_run = int(linkedin_config.get("max_profiles_per_run", 1000))
        tracker_file = linkedin_config.get("tracker_file", ".progress_tracker.txt")
        
        # Update SFTP config with output directory if specified
        if output_directory:
            sftp_config["directory"] = output_directory
        
        # Create MinIO client
        s3_client = get_minio_client(minio_config)
        
        # Get all CSV files from the input bucket
        all_csv_files = list_csv_files_in_minio(input_bucket, s3_client)
        if not all_csv_files:
            error_msg = f"No CSV files found in the MinIO bucket '{input_bucket}'"
            logging.error(error_msg)
            return {"error": error_msg, "status": "failed"}
        
        # Get progress tracker
        progress = get_progress_tracker(input_bucket, tracker_file, s3_client)
        
        # Get global batch counter
        global_batch = progress.get("global_batch", 0)
        logging.info(f"Current global batch counter: {global_batch}")
        
        # Count fully processed files
        fully_processed = [f for f, data in progress["files"].items() if data.get("last_index", 0) == -1]
        partially_processed = [f for f, data in progress["files"].items() if f in progress["files"] and data.get("last_index", 0) >= 0]
        
        logging.info(f"Found {len(all_csv_files)} CSV files, {len(fully_processed)} fully processed, {len(partially_processed)} partially processed")
        
        # Determine which file to process
        current_file = None
        start_index = 0
        
        # First check for partially processed files
        for file in partially_processed:
            if file in all_csv_files:
                current_file = file
                file_progress = progress["files"][file]
                start_index = file_progress["last_index"] + 1  # Start from the next unprocessed URL
                logging.info(f"Continuing partially processed file: {file} from index {start_index}")
                break
        
        # If no partially processed file, find the first unprocessed file
        if not current_file:
            unprocessed_files = [f for f in all_csv_files if f not in progress["files"]]
            if not unprocessed_files:
                message = f"All {len(all_csv_files)} CSV files have been processed"
                logging.info(message)
                return {
                    "status": "completed",
                    "message": message,
                    "total_files": len(all_csv_files),
                    "processed_files": len(fully_processed),
                    "remaining_files": 0
                }
            
            current_file = unprocessed_files[0]
            logging.info(f"Starting new file: {current_file} ({len(unprocessed_files)} files remaining)")
        
        # Read all URLs from the current file
        all_urls = read_linkedin_urls_from_minio(input_bucket, current_file, s3_client)
        total_urls_in_file = len(all_urls)
        
        # Apply test limit if specified
        if test_limit is not None and isinstance(test_limit, int) and test_limit > 0:
            logging.info(f"Test mode: Limiting to {test_limit} URLs")
            all_urls = all_urls[:test_limit]
        
        if not all_urls:
            logging.warning(f"No valid LinkedIn profile URLs found in file {current_file}")
            # Mark as fully processed
            update_progress_tracker(input_bucket, tracker_file, current_file, -1, s3_client, 0, global_batch)
            return {
                "status": "completed",
                "message": f"File {current_file} contained no valid LinkedIn URLs",
                "file": current_file,
                "urls_processed": 0,
                "remaining_in_file": 0,
                "remaining_files": len(all_csv_files) - len(fully_processed) - 1
            }
        
        # Calculate how many URLs we can process in this run
        if start_index >= len(all_urls):
            logging.warning(f"Start index {start_index} is beyond the end of file {current_file} with {len(all_urls)} URLs")
            # Mark as fully processed
            update_progress_tracker(input_bucket, tracker_file, current_file, -1, s3_client, 0, global_batch)
            return {
                "status": "completed",
                "message": f"File {current_file} is already fully processed",
                "file": current_file,
                "urls_processed": 0,
                "remaining_in_file": 0,
                "remaining_files": len(all_csv_files) - len(fully_processed) - 1
            }
        
        remaining_urls = all_urls[start_index:]
        urls_to_process = remaining_urls[:max_profiles_per_run]
        end_index = start_index + len(urls_to_process) - 1  # Last index that will be processed
        
        logging.info(f"Processing {len(urls_to_process)} URLs from file {current_file} (indices {start_index}-{end_index})")
        logging.info(f"Remaining in file after this run: {len(remaining_urls) - len(urls_to_process)}")
        
        # Process the selected URLs in batches
        total_batches = (len(urls_to_process) + batch_size - 1) // batch_size
        successful_batches = 0
        failed_batches = 0
        
        for i in range(0, len(urls_to_process), batch_size):
            # Increment global batch counter
            global_batch += 1
            batch_num = global_batch
            urls_batch = urls_to_process[i:i+batch_size]
            
            logging.info(f"Processing file {current_file} - global batch #{batch_num} ({len(urls_batch)} URLs)")
            success, response = process_batch(
                urls_batch, 
                batch_num,  # Use global batch number
                brightdata_config,
                sftp_config,
                current_file
            )
            
            # Update the progress tracker with the new global batch number after each batch
            # This ensures we don't lose track of batch numbers in case of script interruption
            update_progress_tracker(input_bucket, tracker_file, current_file, 
                                  start_index + i + len(urls_batch) - 1, 
                                  s3_client, len(urls_batch), global_batch)
            
            if success:
                successful_batches += 1
            else:
                failed_batches += 1
            
            # Add delay between batches to avoid rate limiting
            if i + batch_size < len(urls_to_process):
                logging.info(f"Waiting {batch_delay} seconds before next batch...")
                time.sleep(batch_delay)
        
        # Update progress tracker one final time
        file_completed = False
        # Determine if the file is fully processed
        if end_index >= total_urls_in_file - 1:
            # Truly completed the entire file
            file_completed = True
            update_progress_tracker(input_bucket, tracker_file, current_file, -1, s3_client, len(urls_to_process), global_batch)
            logging.info(f"File {current_file} fully processed, global batch: {global_batch}")
        else:
            # Not yet completed - already updated with the latest batch
            logging.info(f"File {current_file} partially processed up to index {end_index}, global batch: {global_batch}")
        
        # Calculate remaining files and URLs
        remaining_in_file = total_urls_in_file - end_index - 1
        remaining_files = len(all_csv_files) - len(fully_processed)
        if file_completed:
            remaining_files -= 1
        
        result_message = f"Processing batch from file {current_file} completed. URLs: {len(urls_to_process)}, Successful batches: {successful_batches}, Failed batches: {failed_batches}, Last global batch: {global_batch}"
        logging.info(result_message)
        
        return {
            "status": "completed",
            "file": current_file,
            "urls_processed": len(urls_to_process),
            "total_batches": total_batches,
            "successful_batches": successful_batches,
            "failed_batches": failed_batches,
            "start_index": start_index,
            "end_index": end_index,
            "global_batch": global_batch,
            "file_completed": file_completed,
            "remaining_in_file": remaining_in_file,
            "remaining_files": remaining_files,
            "input_bucket": input_bucket,
            "output_directory": output_directory,
            "total_urls_in_file": total_urls_in_file
        }
    
    except Exception as e:
        error_msg = f"Error in main function: {str(e)}"
        logging.error(error_msg)
        return {"error": error_msg, "status": "failed"}

# This block will only run when the script is executed directly (not through Windmill)
if __name__ == "__main__":
    print("This script is designed to run in Windmill.dev environment")
    print("It requires the following Windmill resources:")
    print("- f/ai-enrichment/brightdata: Brightdata API credentials")
    print("- f/ai-enrichment/minio: MinIO/S3 credentials")
    print("- f/ai-enrichment/linkedin_scraper: LinkedIn scraping configuration")
    print("- f/ai-enrichment/sftp: SFTP configuration")
