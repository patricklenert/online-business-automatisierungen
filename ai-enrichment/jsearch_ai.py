import pandas as pd
import requests
import json
import wmill
import io
from minio import Minio
import gzip
import numpy as np
from datetime import datetime, timezone, timedelta
from dateutil import parser
import re

def parse_german_relative_date(relative_date: str):
    """
    Parses a German relative date string (e.g., "vor 1 Tag", "vor 22 Tagen") and returns a date object.
    """
    if not isinstance(relative_date, str):
        return None

    now = datetime.now(timezone.utc)
    relative_date = relative_date.lower().strip()

    if any(s in relative_date for s in ["heute", "today"]):
        return now.date()
    if any(s in relative_date for s in ["gestern", "yesterday"]):
        return (now - timedelta(days=1)).date()

    # Handle "vor X [time unit]" pattern (e.g., "vor 22 tagen", "vor 1 tag")
    vor_match = re.search(r'vor\s+(\d+)\s+(\w+)', relative_date)
    if vor_match:
        value = int(vor_match.group(1))
        unit = vor_match.group(2)
        delta = None
        
        if any(time_unit in unit for time_unit in ['stunde', 'stunden', 'hour']):
            delta = timedelta(hours=value)
        elif any(time_unit in unit for time_unit in ['tag', 'tagen', 'day']):
            delta = timedelta(days=value)
        elif any(time_unit in unit for time_unit in ['woche', 'wochen', 'week']):
            delta = timedelta(weeks=value)
        elif any(time_unit in unit for time_unit in ['monat', 'monaten', 'month']):
            delta = timedelta(days=value * 30)  # Approximation
        
        if delta:
            return (now - delta).date()

    # Fallback to original logic for other patterns
    match = re.search(r'(\d+)', relative_date)
    if not match:
        return None

    value = int(match.group(1))
    delta = None

    if any(unit in relative_date for unit in ['stunde', 'stunden', 'hour']):
        delta = timedelta(hours=value)
    elif any(unit in relative_date for unit in ['tag', 'tagen', 'day']):
        delta = timedelta(days=value)
    elif any(unit in relative_date for unit in ['woche', 'wochen', 'week']):
        delta = timedelta(weeks=value)
    elif any(unit in relative_date for unit in ['monat', 'monaten', 'month']):
        delta = timedelta(days=value * 30)  # Approximation

    if delta:
        return (now - delta).date()

    return None

def evaluate_job_opportunity(job_details, api_key, custom_prompt=None):
    company = job_details.get('employer_name', '') if not pd.isna(job_details.get('employer_name', '')) else "Unknown company"
    location = job_details.get('job_location', '')
    print(f"Company: {company}, Location: {location}")
    
    # Get company description if available
    company_description = ""
    if job_details.get('employer_website'):
        company_description = f"Website: {job_details['employer_website']}"
    
    # Use custom prompt if provided, otherwise use default
    if custom_prompt:
        prompt = f"""
    Job Details:
    Title: {job_details['job_title']}
    Job Description: {job_details.get('job_description', '')}
    Company: {company}
    Company Description: {company_description}
    Location: {location}

    {custom_prompt}
    """
    else:
        prompt = f"""
    Job Details:
    Title: {job_details['job_title']}
    Job Description: {job_details.get('job_description', '')}
    Company: {company}
    Company Description: {company_description}
    Location: {location}

    Evaluate this job posting and determine if it has a good chance of being fulfilled by a Tech Recruitment Company. It specializes in finding the best tech professionals in Germany.
    
    Consider:
    1. Is the job related to robotics, ROS development, or other robotics-related roles?
    2. What's the likelihood this is a good opportunity for a tech recruitment company?
    3. Does the company work with tech recruiters?

    When the job posting is from another recruitment company, the score should be 0.


    Return a JSON object with:
    - score (0-10): likelihood this is a good tech recruitment opportunity
    - reasoning: brief explanation for the score
    """
    
    try:
        response = requests.post(
            "https://openrouter.ai/api/v1/chat/completions",
            headers={"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"},
            json={
                "model": "meta-llama/llama-4-maverick",
                "messages": [{"role": "user", "content": prompt}],
                "response_format": {"type": "json_object"}
            }
        )
        response.raise_for_status()
        result = response.json()
        if 'choices' in result and len(result['choices']) > 0:
            return json.loads(result['choices'][0]['message']['content'])
        return {"score": 0, "reasoning": "Failed to evaluate job"}
    except Exception as e:
        print(f"Error calling OpenRouter API: {e}")
        return {"score": 0, "reasoning": f"Error: {str(e)}"}

def get_jobs_from_minio(minio_info):
    minio_config = wmill.get_resource("f/ai-enrichment/minio")
    minio_client = Minio(
        minio_config["endpoint"],
        access_key=minio_config["access_key"],
        secret_key=minio_config["secret_key"],
        secure=minio_config.get("secure", True)
    )
    
    object_name = minio_info.get("object_name")
    
    # Validate that this is a JSearch file
    if not object_name or "jsearch" not in object_name.lower():
        raise ValueError(f"Invalid file for JSearch processing. Expected file name to contain 'jsearch', got: {object_name}")
    
    print(f"Retrieving JSearch jobs from: {minio_info.get('bucket')}/{object_name}")
    response = minio_client.get_object(minio_info.get("bucket"), object_name)
    
    with gzip.GzipFile(fileobj=io.BytesIO(response.read()), mode='r') as gz:
        # Read the gzipped content line by line (JSONL format)
        content = gz.read().decode('utf-8')
        jobs_list = []
        
        for line in content.splitlines():
            if line.strip():  # Skip empty lines
                try:
                    job_data = json.loads(line)
                    # Extract the data array from the JSearch API response
                    if 'data' in job_data:
                        jobs_list.extend(job_data['data'])
                    else:
                        jobs_list.append(job_data)
                except json.JSONDecodeError as e:
                    print(f"Error parsing JSON line: {e}")
        
        print(f"Retrieved {len(jobs_list)} jobs")
        return pd.DataFrame(jobs_list)

def process_jobs(jobs_df, custom_prompt=None):
    openrouter_api_key = wmill.get_resource("f/ai-enrichment/openrouter").get("api_key")
    
    if isinstance(jobs_df, dict) and 'data' in jobs_df:
        # Handle JSearch API schema
        jobs_df = pd.DataFrame(jobs_df['data'])
    elif isinstance(jobs_df, list):
        jobs_df = pd.DataFrame(jobs_df)
        
    if jobs_df.empty:
        print("No jobs found to process")
        return pd.DataFrame()
        
    print(f"Processing {len(jobs_df)} jobs")
    results = []
    
    for index, job in jobs_df.iterrows():
        print(f"Evaluating job {index+1}/{len(jobs_df)}: {job.get('job_title', 'Unknown')}")
        
        if pd.isna(job.get('job_title')) or pd.isna(job.get('job_description', '')):
            print(f"Skipping job with missing title or description")
            continue
            
        try:
            # Convert job to dict with NaN values as None
            job_dict = {}
            for k, v in job.items():
                # Safer handling of NaN values for both scalar and array-like objects
                if isinstance(v, (list, dict)) or (hasattr(v, 'size') and v.size > 0):
                    job_dict[k] = v
                elif pd.isna(v):
                    job_dict[k] = None
                else:
                    job_dict[k] = v
            
            # Evaluate job with custom prompt
            evaluation = evaluate_job_opportunity(job_dict, openrouter_api_key, custom_prompt)
            
            # Check if the evaluation was incomplete (missing reasoning)
            retry_count = 0
            while (not evaluation.get("reasoning") or (evaluation.get("score", 0) == 0 and "manufacturing" in str(job_dict.get('job_title', '')).lower())) and retry_count < 2:
                print(f"Retrying evaluation - incomplete response or potential manufacturing role with score 0")
                retry_count += 1
                evaluation = evaluate_job_opportunity(job_dict, openrouter_api_key, custom_prompt)
            
            # Add evaluation to job data
            job_dict["score"] = int(evaluation.get("score", 0)) if evaluation.get("score") is not None else 0
            job_dict["evaluation_reasoning"] = evaluation.get("reasoning", "")
            
            # If still missing reasoning after retries, provide a default one
            if not job_dict["evaluation_reasoning"]:
                if job_dict["score"] > 0:
                    job_dict["evaluation_reasoning"] = "Job appears to be relevant to pharmaceutical or manufacturing industries"
                else:
                    job_dict["evaluation_reasoning"] = "Unable to determine relevance to CDMO space"
            
            results.append(job_dict)
        except Exception as e:
            print(f"Error processing job {index}: {str(e)}")
            job_dict = {k: None if pd.isna(v) else v for k, v in job.items()}
            job_dict.update({
                "score": 0,
                "evaluation_reasoning": f"Error: {str(e)}",
            })
            results.append(job_dict)
    
    results_df = pd.DataFrame(results)
    
    if not results_df.empty:
        # Ensure score is numeric
        results_df['score'] = pd.to_numeric(results_df['score'], errors='coerce').fillna(0).astype(int)
        
        # Sort by score and identify best opportunities
        results_df = results_df.sort_values(by="score", ascending=False)
        print(f"Found {len(results_df[results_df['score'] > 70])} good CDMO staffing opportunities")
        
    return results_df

def get_nocodb_records(api_token, table_id, base_url):
    try:
        print("Fetching existing job URLs from NocoDB")
        api_url = f"{base_url}/api/v2/tables/{table_id}/records"
        headers = {"xc-token": api_token, "Content-Type": "application/json"}
        
        # Try with date filter first
        where_condition = "(date_posted,isWithin,pastNumberOfDays,10)"
        params = {"fields": "job_url", "where": where_condition, "pageSize": 100}
        
        # Test if date filtering works
        try:
            response = requests.get(api_url, headers=headers, params={"page": 1, **params})
            if response.status_code != 200:
                print("Date filtering failed, fetching all records")
                params.pop("where", None)
        except Exception:
            params.pop("where", None)
        
        # Paginate through results
        all_job_urls = set()
        page = 1
        
        while True:
            response = requests.get(api_url, headers=headers, params={"page": page, **params})
            if response.status_code != 200:
                break
                
            data = response.json()
            records = data.get("list", [])
            
            if not records:
                break
                
            # Add job URLs to set
            all_job_urls.update(r.get("job_url") for r in records if r.get("job_url"))
            
            # Check if we're on the last page
            if data.get("pageInfo", {}).get("isLastPage", True):
                break
                
            page += 1
            
        print(f"Found {len(all_job_urls)} existing job URLs")
        return all_job_urls
    except Exception as e:
        print(f"Error fetching NocoDB records: {str(e)}")
        return set()

def save_to_nocodb(df, api_token, table_id, base_url):
    print(api_token)
    print(table_id)
    print(base_url)
    try:
        # Filter by score and employment status
        df = df[df['score'] > 0].copy()
        
        if df.empty:
            print("No valid jobs after filtering")
            return False
        
        # Map fields from JSearch schema
        df_mapped = df.copy()
        df_mapped['job_title'] = df_mapped['job_title']
        df_mapped['job_url'] = df_mapped['job_apply_link']
        df_mapped['location'] = df_mapped['job_location']
        
        # Parse date posted
        df_mapped['date_posted'] = df_mapped['job_posted_at']
        
        # Determine remote status
        df_mapped['remote'] = df_mapped['job_is_remote']
        
        # Use job description directly
        df_mapped['description'] = df_mapped['job_description']
        
        # Extract company info
        def extract_company_info(row):
            row['company_object'] = {
                'name': row.get('employer_name'),
                'website': row.get('employer_website'),
            }
            
            row['company_industry'] = None  # Not provided in JSearch schema
            row['company_url'] = row.get('employer_website')
            row['company_url_direct'] = row.get('employer_website')
            row['company_num_employees'] = None  # Not provided in JSearch schema
            row['company_description'] = None  # Not provided in JSearch schema
            row['company_size_range'] = None  # Not provided in JSearch schema
            row['company_funding'] = None  # Not provided in JSearch schema
            row['company_revenue'] = None  # Not provided in JSearch schema
            return row
        
        df_mapped = df_mapped.apply(extract_company_info, axis=1)
        
        # Check for duplicates
        existing_job_urls = get_nocodb_records(api_token, table_id, base_url)
        df_new = df_mapped[~df_mapped['job_url'].isin(existing_job_urls)].copy()
        
        if df_new.empty:
            print("All jobs already exist in NocoDB")
            return True
            
        print(f"Found {len(df_new)} new jobs to add (filtered {len(df_mapped) - len(df_new)} duplicates)")
        
        # Upload to NocoDB in batches
        api_url = f"{base_url}/api/v2/tables/{table_id}/records"
        headers = {"xc-token": api_token, "Content-Type": "application/json"}
        
        batch_size = 20
        success_count = 0
        
        for i in range(0, len(df_new), batch_size):
            batch = df_new.iloc[i:i+batch_size]
            records = []
            
            for _, row in batch.iterrows():
                # Format date
                date_posted_iso = None
                date_posted_str = row.get("date_posted")
                if pd.notna(date_posted_str):
                    parsed_date = parse_german_relative_date(str(date_posted_str))
                    if parsed_date:
                        date_posted_iso = parsed_date.strftime("%Y-%m-%d")

                # Extract salary if available
                salary_info = ""
                min_salary = row.get('job_min_salary')
                max_salary = row.get('job_max_salary')
                salary_period = row.get('job_salary_period')
                
                if min_salary and max_salary:
                    period_text = f" per {salary_period}" if salary_period else ""
                    salary_info = f"Salary: {min_salary}-{max_salary}{period_text}"
                elif min_salary:
                    period_text = f" per {salary_period}" if salary_period else ""
                    salary_info = f"Salary: {min_salary}+{period_text}"
                
                # Build record
                record = {
                    "job_url": row.get("job_url"),
                    "job_url_direct": row.get("job_url"),
                    "title": row.get("job_title"),
                    "company": row.get("employer_name"),
                    "enrichment": salary_info,
                    "location": row.get("location"),
                    "date_posted": date_posted_iso,
                    "score": int(row.get("score", 0)),
                    "is_remote": bool(row.get("remote", False)),
                    "description": row.get("description"),
                    "job_type": row.get('job_employment_type', 'Full-time'),
                    "company_industry": row.get("company_industry"),
                    "company_url": row.get("company_url"),
                    "company_url_direct": row.get("company_url_direct"),
                    "company_num_employees": row.get("company_num_employees"),
                    "evaluation_reasoning": row.get("evaluation_reasoning"),
                }
                
                # Clean record
                clean_record = {k: v for k, v in record.items() if v is not None}
                
                # Ensure JSON serializable
                for key, value in list(clean_record.items()):
                    # Priority 1: Handle empty array-like objects (e.g., numpy arrays, pandas series)
                    if hasattr(value, 'size') and getattr(value, 'size', -1) == 0:
                        clean_record[key] = []
                    # Priority 2: Handle numpy/pandas scalar types that have .item()
                    elif hasattr(value, 'item'):
                        try:
                            clean_record[key] = value.item()
                        except (ValueError, AttributeError):
                            clean_record[key] = str(value)
                    # Priority 3: Handle other non-basic types
                    elif not isinstance(value, (str, int, float, bool, list, dict, type(None))):
                        clean_record[key] = str(value)
                    # Priority 4: Handle non-finite floats (NaN, Inf)
                    elif isinstance(value, float) and (not np.isfinite(value)):
                        clean_record[key] = None

                print(clean_record)
                records.append(clean_record)
            
            # Verify JSON serialization
            try:
                json.dumps(records)
            except Exception as e:
                print(f"JSON error: {str(e)}")
                for i, record in enumerate(records):
                    try:
                        json.dumps(record)
                    except Exception:
                        records[i] = {k: str(v) for k, v in record.items()}
            
            # Send batch
            response = requests.post(api_url, headers=headers, json=records)
            
            if response.status_code in [200, 201]:
                success_count += len(records)
                print(f"Batch {i//batch_size + 1} sent, {success_count}/{len(df_new)} processed")
            else:
                print(f"Batch {i//batch_size + 1} error: {response.status_code}")
        
        print(f"Successfully sent {success_count}/{len(df_new)} records")
        return success_count > 0
    except Exception as e:
        print(f"Error saving to NocoDB: {str(e)}")
        return False

def main(minio_info, nocodb_resource="", prompt="", nocodb_table=""):
    jobs_df = get_jobs_from_minio(minio_info)
    results = process_jobs(jobs_df, prompt)
    
    if isinstance(results, pd.DataFrame) and not results.empty:
        # Display top opportunities
        top_opportunities = results.head(5)
        print(top_opportunities)
        
        # Save to NocoDB
        try:
            nocodb_resource = "u/patricklenert/nocodb_projects"
            nocodb_config = wmill.get_resource(nocodb_resource)
            # Use custom table if provided, otherwise use table from resource
            table_id = nocodb_table if nocodb_table else nocodb_config.get("table")
            save_to_nocodb(results, nocodb_config.get("xc_token"), table_id, nocodb_config.get("apiUrl"))
        except Exception as e:
            print(f"NocoDB error: {str(e)}")
        
        return top_opportunities.to_dict(orient="records")
    
    return []
