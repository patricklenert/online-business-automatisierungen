import requests
import io
import gzip
import wmill
from minio import Minio
import pandas as pd
from datetime import datetime, timedelta
from typing import Dict, Optional

class TechmapAPI:
    BASE_URL = "https://daily-international-job-postings.p.rapidapi.com/api/v2/jobs/search"

    def __init__(self):
        self.rapidapi_config = wmill.get_resource("u/patricklenert/rapid_api")
        self.api_tokens = self.rapidapi_config["api_token"]

    def get_headers(self, token):
        return {
            "x-rapidapi-key": token,
            "x-rapidapi-host": "daily-international-job-postings.p.rapidapi.com",
            "Content-Type": "application/json"
        }

    def search_jobs(
        self,
        title: Optional[str] = None,
        skills: Optional[str] = None,
        industry: Optional[str] = None,
        days_back: Optional[int] = None,
        country_code: Optional[str] = None,
    ) -> Dict:
        params = {
            "isRecruiter": False
        }
        if title:
            params["title"] = title
        if skills:
            params["skills"] = skills
        if industry:
            params["industry"] = industry
        if days_back is not None:
            today = datetime.now()
            date_min = (today - timedelta(days=days_back)).strftime("%Y-%m-%d")
            date_max = today.strftime("%Y-%m-%d")
            params["dateCreatedMin"] = date_min
            params["dateCreatedMax"] = date_max
        if country_code:
            params["countryCode"] = country_code
        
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
    jobs_df = pd.DataFrame(jobs_data.get("result", []))
    buffer = io.BytesIO()
    with gzip.GzipFile(fileobj=buffer, mode='w') as gz:
        jobs_df.to_json(gz, orient='records', lines=True)
    buffer.seek(0)
    compressed_data = buffer.getvalue()
    object_name = f"techmap_jobs_{datetime.now().strftime('%Y%m%d_%H%M%S')}.jsonl.gz"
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

def main(title: Optional[str] = None, skills: Optional[str] = None, industry: Optional[str] = None, days_back: Optional[int] = None, country_code: Optional[str] = None):
    client = TechmapAPI()
    jobs = client.search_jobs(title=title, skills=skills, industry=industry, days_back=days_back, country_code=country_code)
    print(jobs)
    if jobs and jobs.get("result"):
        minio_info = save_to_minio(jobs)
        print(f"Successfully saved {minio_info['record_count']} jobs to Minio")
        return minio_info
    else:
        print("No jobs found or error occurred")
        return None
