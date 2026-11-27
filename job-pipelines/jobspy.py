#extra_requirements:
#python-jobspy

import csv
import pandas as pd
import requests
from sqlalchemy import create_engine
from jobspy import scrape_jobs
import wmill
import io
import json
from minio import Minio

# ----------------------------
# Config
# ----------------------------
DATABASE_URL = "postgresql://user:password@localhost:5432/jobs_db"  # Adjust to your DB credentials

# ----------------------------
# Helper: Fetch job params from Windmill
# ----------------------------
def fetch_job_parameters(resource_url: str) -> dict:
    response = requests.get(resource_url)
    response.raise_for_status()
    return response.json()

# ----------------------------
# Helper: Scrape jobs
# ----------------------------
def scrape_jobs_with_params(params: dict) -> pd.DataFrame:
    jobs = scrape_jobs(
        site_name=params.get("site_name", []),
        search_term=params.get("search_term", ""),
        google_search_term=params.get("google_search_term", ""),
        location=params.get("location", ""),
        results_wanted=params.get("results_wanted", 20),
        hours_old=params.get("hours_old", 72),
        country_indeed=params.get("country_indeed", "UK"),
        linkedin_fetch_description=str(params.get("linkedin_fetch_description", False)).lower() == "true",
        proxies=params.get("proxies", []),
    )
    return jobs

# ----------------------------
# Helper: Save to Minio
# ----------------------------
def save_to_minio(jobs_df: pd.DataFrame) -> str:
    """Save the jobs dataframe to Minio and return the object name"""
    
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
    
    # Convert dataframe to JSONL and compress with gzip
    import gzip
    buffer = io.BytesIO()
    
    with gzip.GzipFile(fileobj=buffer, mode='w') as gz:
        jobs_df.to_json(gz, orient='records', lines=True)
    
    buffer.seek(0)
    compressed_data = buffer.getvalue()
    
    # Generate a unique object name
    import datetime
    object_name = f"jobs_data_{datetime.datetime.now().strftime('%Y%m%d_%H%M%S')}.jsonl.gz"
    
    # Upload to Minio
    minio_client.put_object(
        bucket_name, 
        object_name, 
        io.BytesIO(compressed_data), 
        length=len(compressed_data),
        content_type='application/gzip'
    )
    
    print(f"Saved {len(jobs_df)} jobs to Minio: {bucket_name}/{object_name}")
    
    # Return object details for the next function to use
    return {
        "bucket": bucket_name,
        "object_name": object_name,
        "record_count": len(jobs_df)
    }

# ----------------------------
# Helper: Save to Postgres
# ----------------------------
def save_jobs_to_db(jobs_df: pd.DataFrame, table_name: str = "jobs"):
    engine = create_engine(DATABASE_URL)
    jobs_df.to_sql(table_name, con=engine, if_exists='append', index=False)

# ----------------------------
# Main logic
# ----------------------------
def main(
    site_name=['indeed', 'linkedin', 'zip_recruiter', 'glassdoor', 'google'],
    search_term="",
    google_search_term="",
    location="",
    results_wanted=20,
    hours_old=72,
    country_indeed="UK",
    linkedin_fetch_description=True,
    proxies=['']
):
    print("Processing job search parameters...")
    
    job_search_params = {
        "site_name": site_name,
        "search_term": search_term,
        "google_search_term": google_search_term,
        "location": location,
        "results_wanted": results_wanted,
        "hours_old": hours_old,
        "country_indeed": country_indeed,
        "linkedin_fetch_description": linkedin_fetch_description,
        "proxies": proxies
    }
    
    print("Scraping jobs...")
    jobs_df = scrape_jobs_with_params(job_search_params)
    requests.post("https://ntfy.example.com/jobs-leads-notification", data=f"Found {len(jobs_df)} jobs".encode(encoding='utf-8'))
    print(f"Found {len(jobs_df)} jobs")

    # print("Saving jobs to Postgres...")
    # save_jobs_to_db(jobs_df)

    # Save to Minio instead of returning large DataFrame
    print("Saving jobs to Minio storage...")
    minio_info = save_to_minio(jobs_df)
    
    print("All done.")
    return minio_info
