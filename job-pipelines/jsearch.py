import requests
import io
import gzip
import wmill
from minio import Minio
import pandas as pd
from datetime import datetime, timedelta
from typing import Dict, Optional, Literal

class JSearchAPI:
    BASE_URL = "https://jsearch.p.rapidapi.com/search"

    def __init__(self):
        self.rapidapi_config = wmill.get_resource("u/patricklenert/rapid_api")
        self.api_tokens = self.rapidapi_config["api_token"]

    def get_headers(self, token):
        return {
            "x-rapidapi-key": token,
            "x-rapidapi-host": "jsearch.p.rapidapi.com",
            "Content-Type": "application/json"
        }

    def search_jobs(
        self,
        query: Optional[str] = None,
        num_pages: Optional[int] = 1,
        country: Optional[str] = None,
        date_posted: Optional[Literal["all", "today", "3days", "week", "month"]] = None,
        job_requirements: Optional[str] = None,
    ) -> Dict:
        params = {
            "exclude_job_publishers": "BeeBe,Dice",
            "employment_types": "FULLTIME,CONTRACTOR,PARTTIME"
        }
        
        if query:
            params["query"] = query
        if num_pages:
            params["num_pages"] = num_pages
        if country:
            params["country"] = country
        if date_posted:
            params["date_posted"] = date_posted
        if job_requirements:
            # Can be a comma separated list of "under_3_years_experience", "more_than_3_years_experience", "no_experience", "no_degree"
            params["job_requirements"] = job_requirements

        # Try each API key in sequence
        for i, token in enumerate(self.api_tokens):
            print(f"Trying API key {i + 1}/{len(self.api_tokens)}")
            headers = self.get_headers(token)
            
            try:
                response = requests.get(self.BASE_URL, headers=headers, params=params)
                response.raise_for_status()
                print(f"Successfully used API key {i + 1}")
                return response.json()
            except requests.exceptions.RequestException as e:
                print(f"API key {i + 1} failed: {e}")
                # If this is not the last key, continue to the next one
                if i < len(self.api_tokens) - 1:
                    print(f"Retrying with next API key...")
                    continue
        
        # If we get here, all API keys failed
        print("All API keys failed")
        return {}

def save_to_minio(jobs_data: Dict) -> Dict:
    minio_config = wmill.get_resource("f/ai-enrichment/minio")
    minio_client = Minio(
        minio_config["endpoint"],
        access_key=minio_config["access_key"],
        secret_key=minio_config["secret_key"],
        secure=minio_config.get("secure", True)
    )
    bucket_name = minio_config.get("bucket", "jobs-data")
    if not minio_client.bucket_exists(bucket_name):
        minio_client.make_bucket(bucket_name)
    
    jobs_df = pd.DataFrame(jobs_data.get("data", []))
    buffer = io.BytesIO()
    with gzip.GzipFile(fileobj=buffer, mode='w') as gz:
        jobs_df.to_json(gz, orient='records', lines=True)
    buffer.seek(0)
    compressed_data = buffer.getvalue()
    
    object_name = f"jsearch_jobs_{datetime.now().strftime('%Y%m%d_%H%M%S')}.jsonl.gz"
    minio_client.put_object(
        bucket_name,
        object_name,
        io.BytesIO(compressed_data),
        length=len(compressed_data),
        content_type='application/gzip'
    )
    print(f"Saved {len(jobs_df)} jobs to Minio: {bucket_name}/{object_name}")
    return {
        "bucket": bucket_name,
        "object_name": object_name,
        "record_count": len(jobs_df)
    }

def main(
    query: Optional[str] = None,
    num_pages: Optional[int] = 1,
    country: Optional[str] = "us",
    date_posted: Optional[Literal["all", "today", "3days", "week", "month"]] = "3days",
    job_requirements: Optional[str] = None,
):
    client = JSearchAPI()
    jobs = client.search_jobs(
        query=query,
        num_pages=num_pages,
        country=country,
        date_posted=date_posted,
        job_requirements=job_requirements,
    )
    print(jobs)
    if jobs and jobs.get("data"):
        minio_info = save_to_minio(jobs)
        print(f"Successfully saved {minio_info['record_count']} jobs to Minio")
        return minio_info
    else:
        print("No jobs found or error occurred")
        return None
