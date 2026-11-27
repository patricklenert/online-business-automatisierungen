import os
import requests
from typing import Dict, List, Optional
from datetime import datetime
import json
import io
import gzip
import wmill
from minio import Minio
import pandas as pd

class TheirStackAPI:
    BASE_URL = "https://api.theirstack.com/v1"
    
    def __init__(self, api_key: str):
        self.api_key = api_key
        self.headers = {
            "Content-Type": "application/json",
            "Authorization": f"Bearer {api_key}"
        }
    
    def search_jobs(
        self,
        page: int = 0,
        limit: int = 2,
        posted_at_max_age_days: int = 1,
        job_description_patterns: Optional[List[str]] = None,
        country_codes: Optional[List[str]] = None,
        company_tags: Optional[List[str]] = None
    ) -> Dict:
        """
        Search for jobs using the TheirStack API.
        
        Args:
            page: Page number for pagination
            limit: Number of results per page
            posted_at_max_age_days: Maximum age of job postings in days
            job_description_patterns: List of patterns to search for in job descriptions
            country_codes: List of country codes to search for
            company_tags: List of company tags to search for
        Returns:
            Dict containing the API response
        """
        if job_description_patterns is None or len(job_description_patterns) == 0:
            job_description_patterns = ["flutter", "javascript"]
        if country_codes is None or len(country_codes) == 0:
            country_codes = ["DE"]
        
        if company_tags is None or len(company_tags) == 0:
            company_tags = [""]
            
        payload = {
            "page": page,
            "limit": limit,
            "posted_at_max_age_days": posted_at_max_age_days,
            "job_country_code_or": country_codes,
            "job_description_pattern_or": job_description_patterns,
            "company_description_pattern_or": company_tags,
            "job_seniority_or": ["c_level", "staff", "senior", "mid_level"],
            "job_description_pattern_not": ["intern", "internship", "ausbildung"],
            "company_type": "direct_employer"
        }

        print(payload)
        
        try:
            response = requests.post(
                f"{self.BASE_URL}/jobs/search",
                headers=self.headers,
                json=payload
            )
            response.raise_for_status()
            return response.json()
        except requests.exceptions.RequestException as e:
            print(f"Error making API request: {e}")
            # Check if it's a rate limit error (status code 429 or specific error message)
            if hasattr(e, 'response') and e.response is not None:
                if e.response.status_code == 429 or "limit" in str(e).lower():
                    print("Rate limit detected, will try backup API key")
                    return {"rate_limit_error": True}
            return {}

def save_to_minio(jobs_data: Dict) -> Dict:
    """Save the jobs data to Minio and return the object details"""
    
    # Get Minio credentials from Windmill resources
    minio_config = wmill.get_resource("f/ai-enrichment/minio")
    
    # Initialize Minio client
    minio_client = Minio(
        minio_config["endpoint"],
        access_key=minio_config["access_key"],
        secret_key=minio_config["secret_key"],
        secure=minio_config.get("secure", True)
    )
    
    bucket_name = minio_config.get("bucket", "jobs-data")
    
    # Create bucket if it doesn't exist
    if not minio_client.bucket_exists(bucket_name):
        minio_client.make_bucket(bucket_name)
    
    # Convert jobs data to DataFrame
    jobs_df = pd.DataFrame(jobs_data.get("data", []))
    
    # Convert dataframe to JSONL and compress with gzip
    buffer = io.BytesIO()
    
    with gzip.GzipFile(fileobj=buffer, mode='w') as gz:
        jobs_df.to_json(gz, orient='records', lines=True)
    
    buffer.seek(0)
    compressed_data = buffer.getvalue()
    
    # Generate a unique object name
    object_name = f"theirstack_jobs_{datetime.now().strftime('%Y%m%d_%H%M%S')}.jsonl.gz"
    
    # Upload to Minio
    minio_client.put_object(
        bucket_name, 
        object_name, 
        io.BytesIO(compressed_data), 
        length=len(compressed_data),
        content_type='application/gzip'
    )
    
    print(f"Saved {len(jobs_df)} jobs to Minio: {bucket_name}/{object_name}")
    
    # Return object details
    return {
        "bucket": bucket_name,
        "object_name": object_name,
        "record_count": len(jobs_df)
    }

def main(limit: int = 5, posted_at_max_age_days: int = 1, country_codes: Optional[List[str]] = None, company_tags: Optional[List[str]] = None, job_description_patterns: Optional[List[str]] = None):
    # Get API keys from resource (stored as array)
    theirstack_resource = wmill.get_resource("u/patricklenert/theirstack")
    api_keys = theirstack_resource.get("api_key", [])
    
    if not api_keys or len(api_keys) == 0:
        print("No API keys found in resource")
        return None
    
    # Use first key as primary, second key as backup (if available)
    primary_key = api_keys[0]
    backup_key = api_keys[1] if len(api_keys) > 1 else None
    
    # Initialize API client with primary key
    client = TheirStackAPI(primary_key)
    
    # Search for jobs with primary API key
    jobs = client.search_jobs(job_description_patterns=job_description_patterns, limit=limit, posted_at_max_age_days=posted_at_max_age_days, country_codes=country_codes, company_tags=company_tags)
    
    # If rate limit error occurred and we have a backup key, try with backup key
    if jobs.get("rate_limit_error") and backup_key:
        print(f"Primary API key hit rate limit, trying with backup API key")
        client = TheirStackAPI(backup_key)
        jobs = client.search_jobs(job_description_patterns=job_description_patterns, limit=limit, posted_at_max_age_days=posted_at_max_age_days, country_codes=country_codes, company_tags=company_tags)
        
        if jobs.get("rate_limit_error"):
            print("Both API keys have hit their rate limits")
            return None
    elif jobs.get("rate_limit_error") and not backup_key:
        print("Primary API key hit rate limit but no backup API key available")
        return None
    
    if jobs and not jobs.get("rate_limit_error"):
        # Save jobs to Minio
        minio_info = save_to_minio(jobs)
        print(f"Successfully saved {minio_info['record_count']} jobs to Minio")
        return minio_info
    else:
        print("No jobs found or error occurred")
        return None