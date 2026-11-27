import requests
import pandas as pd
import wmill
import io
import json
import gzip
from minio import Minio
from datetime import datetime
from dateutil import parser

# API Configuration
url = "https://active-jobs-db.p.rapidapi.com/active-ats-24h"

def fetch_jobs(query_params):
    """Fetch jobs from the RapidAPI endpoint"""
    print("Fetching jobs from RapidAPI...")

    rapidapi_resource = wmill.get_resource("u/patricklenert/rapid_api")
    api_tokens = rapidapi_resource.get("api_token")
    rapidapi_host = rapidapi_resource.get("host")

    # Try each API key in sequence
    for i, token in enumerate(api_tokens):
        print(f"Trying API key {i + 1}/{len(api_tokens)}")
        
        headers = {
            "x-rapidapi-key": token,
            "x-rapidapi-host": rapidapi_host
        }
        
        response = requests.get(url, headers=headers, params=query_params)
        
        if response.status_code == 200:
            jobs_data = response.json()
            print(f"Found {len(jobs_data)} jobs from RapidAPI using API key {i + 1}")
            return jobs_data
        else:
            print(f"API key {i + 1} failed: {response.status_code} - {response.text}")
            # If this is not the last key, continue to the next one
            if i < len(api_tokens) - 1:
                print(f"Retrying with next API key...")
                continue
    
    # If we get here, all API keys failed
    print("All API keys failed")
    return []

def transform_jobs(jobs_data):
    """Transform RapidAPI job data to match jobspy format"""
    print("Transforming job data to match jobspy format...")
    
    transformed_jobs = []
    
    for job in jobs_data:
        # Extract location data
        location = None
        if job.get("locations_derived") and len(job["locations_derived"]) > 0:
            location = job["locations_derived"][0]
        elif job.get("locations_raw") and len(job["locations_raw"]) > 0:
            location_obj = job["locations_raw"][0]
            address = location_obj.get("address", {})
            location_parts = []
            for field in ["addressLocality", "addressRegion", "addressCountry"]:
                if address.get(field):
                    location_parts.append(address[field])
            if location_parts:
                location = ", ".join(location_parts)
        
        # Extract detailed location information
        city = None
        region = None
        country = None
        if job.get("cities_derived") and len(job["cities_derived"]) > 0:
            city = job["cities_derived"][0]
        if job.get("regions_derived") and len(job["regions_derived"]) > 0:
            region = job["regions_derived"][0]
        if job.get("countries_derived") and len(job["countries_derived"]) > 0:
            country = job["countries_derived"][0]
            
        # Extract geo coordinates for potential mapping
        latitude = None
        longitude = None
        if job.get("lats_derived") and len(job["lats_derived"]) > 0:
            latitude = job["lats_derived"][0]
        if job.get("lngs_derived") and len(job["lngs_derived"]) > 0:
            longitude = job["lngs_derived"][0]
        
        # Extract salary info
        salary = ""
        salary_min = None
        salary_max = None
        salary_currency = None
        salary_period = None
        
        if job.get("salary_raw"):
            salary_obj = job["salary_raw"]
            if isinstance(salary_obj, dict):
                salary_currency = salary_obj.get("currency", "")
                
                if salary_obj.get("value", {}).get("minValue") and salary_obj.get("value", {}).get("maxValue"):
                    min_value = salary_obj["value"]["minValue"]
                    max_value = salary_obj["value"]["maxValue"]
                    unit = salary_obj["value"].get("unitText", "")
                    
                    # Store individual components
                    salary_min = min_value
                    salary_max = max_value
                    salary_period = unit
                    
                    # Format for display
                    salary = f"{salary_currency} {min_value}-{max_value} {unit}"
        
        # Extract company details
        company = job.get("organization", "")
        company_url = job.get("organization_url") or job.get("linkedin_org_url", "")
        company_industry = job.get("linkedin_org_industry", "")
        company_num_employees = job.get("linkedin_org_employees", None)
        company_logo = job.get("organization_logo", None)
        company_size = job.get("linkedin_org_size", None)
        company_headquarters = job.get("linkedin_org_headquarters", None)
        company_type = job.get("linkedin_org_type", None)
        company_founded_date = job.get("linkedin_org_foundeddate", None)
        company_description = job.get("linkedin_org_description", None)
        
        # Enrich with LinkedIn specialties if available
        company_specialties = None
        if job.get("linkedin_org_specialties") and len(job["linkedin_org_specialties"]) > 0:
            company_specialties = ", ".join(job["linkedin_org_specialties"])
        
        # Format date_posted
        date_posted = None
        date_posted_iso = None
        if job.get("date_posted"):
            try:
                parsed_date = parser.parse(job["date_posted"])
                # Convert to milliseconds timestamp (what jobspy uses)
                date_posted = int(parsed_date.timestamp() * 1000)
                date_posted_iso = parsed_date.strftime("%Y-%m-%d")
            except Exception as e:
                print(f"Error parsing date: {e}")
        
        # Extract source information
        source_type = job.get("source_type", "")
        source_name = job.get("source", "")
        source_domain = job.get("source_domain", "")
        
        # Create job entry in jobspy-compatible format
        transformed_job = {
            # Core fields for compatibility with jobspy
            "job_url": job.get("url", ""),
            "job_url_direct": job.get("url", ""),
            "title": job.get("title", ""),
            "company": company,
            "company_name": company,  # For compatibility with jobspy_ai.py
            "location": location,
            "date_posted": date_posted,
            "description": job.get("description_text", ""),
            "is_remote": job.get("remote_derived", False),
            "job_type": job.get("employment_type", ""),
            "salary": salary,
            "company_url": company_url,
            "company_url_direct": company_url,
            "company_industry": company_industry,
            "company_num_employees": company_num_employees,
            
            # Standard fields used by jobspy_ai.py
            "site_name": "rapidapi",
            "emails": None,
            
            # Enhanced fields from RapidAPI 
            "rapidapi_id": job.get("id", ""),
            "date_posted_iso": date_posted_iso,
            "company_logo": company_logo,
            "company_size": company_size,
            "company_headquarters": company_headquarters,
            "company_type": company_type,
            "company_founded_date": company_founded_date,
            "company_description": company_description,
            "company_specialties": company_specialties,
            
            # Location details
            "city": city,
            "region": region,
            "country": country,
            "latitude": latitude,
            "longitude": longitude,
            
            # Salary details
            "salary_min": salary_min,
            "salary_max": salary_max,
            "salary_currency": salary_currency,
            "salary_period": salary_period,
            
            # Source details
            "source_type": source_type,
            "source_name": source_name,
            "source_domain": source_domain,
        }
        
        transformed_jobs.append(transformed_job)
    
    # Convert to DataFrame (what jobspy returns)
    jobs_df = pd.DataFrame(transformed_jobs)
    return jobs_df

def save_to_minio(jobs_df):
    """Save the jobs dataframe to Minio and return the object name"""
    print("Saving jobs to Minio storage...")
    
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
    buffer = io.BytesIO()
    
    with gzip.GzipFile(fileobj=buffer, mode='w') as gz:
        jobs_df.to_json(gz, orient='records', lines=True)
    
    buffer.seek(0)
    compressed_data = buffer.getvalue()
    
    # Generate a unique object name with same format as jobspy.py
    object_name = f"fantastic_jobs_{datetime.now().strftime('%Y%m%d_%H%M%S')}.jsonl.gz"
    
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

def main(
    search_term="'Flutter Developer' | 'Javascript Engineer'",
    location="\"Germany\"",
    job_type="FULL_TIME",
    experience_level="2-5,5-10,10+",
    include_linkedin=True,
    results_offset=0
):
    """Main function to fetch and process jobs from RapidAPI"""
    print("Processing job search parameters...")
    
    query_params = {
        "offset": str(results_offset),
        "advanced_title_filter": search_term,
        "location_filter": location,
        "description_type": "text",
        "ai_employment_type_filter": job_type,
        "ai_experience_level_filter": experience_level,
        "include_li": str(include_linkedin).lower()
    }
    
    # Fetch jobs from RapidAPI
    jobs_data = fetch_jobs(query_params)
    
    if not jobs_data:
        print("No jobs found")
        return {}
    
    # Transform to jobspy format
    jobs_df = transform_jobs(jobs_data)
    
    if jobs_df.empty:
        print("No jobs found after transformation")
        return {}
        
    # Save to Minio
    minio_info = save_to_minio(jobs_df)
    
    # Send notification with same format as jobspy.py
    try:
        requests.post("https://ntfy.example.com/jobs-leads-notification", 
                     data=f"Found {len(jobs_df)} jobs".encode(encoding='utf-8'))
    except Exception as e:
        print(f"Error sending notification: {e}")
    
    print("All done.")
    return minio_info