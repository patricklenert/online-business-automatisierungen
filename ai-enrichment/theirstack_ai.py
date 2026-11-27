import pandas as pd
import requests
import json
import wmill
import io
from minio import Minio
import gzip
import numpy as np
from datetime import datetime, timezone
from dateutil import parser

def safe_bool_conversion(value):
    """Safely convert value to boolean, handling array-like objects"""
    if value is None:
        return False
    # Handle empty array-like objects
    if hasattr(value, 'size') and value.size == 0:
        return False
    # Handle scalar array-like objects (e.g., numpy scalars)
    if hasattr(value, 'item'):
        try:
            return bool(value.item())
        except (ValueError, AttributeError):
            return False
    # Handle regular values
    try:
        return bool(value)
    except ValueError:
        # If bool() fails on an array, return False
        return False

def evaluate_job_opportunity(job_details, api_key, custom_prompt):
    # Safely get company name
    company_value = job_details.get('company', '')
    if company_value is None or (hasattr(company_value, 'size') and company_value.size == 0) or pd.isna(company_value):
        company = "Unknown company"
    else:
        company = str(company_value)
    
    # Safely get location
    location_value = job_details.get('location', '')
    if location_value is None or (hasattr(location_value, 'size') and location_value.size == 0) or pd.isna(location_value):
        location = "Unknown location"
    else:
        location = str(location_value)
    
    print(f"Company: {company}, Location: {location}")
    
    # Get company description if available
    company_description = ""
    company_desc_value = job_details.get('company_description')
    if (company_desc_value is not None and 
        not (hasattr(company_desc_value, 'size') and company_desc_value.size == 0) and 
        not pd.isna(company_desc_value)):
        company_description = str(company_desc_value)
    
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

def format_hiring_team(hiring_team):
    if not isinstance(hiring_team, list) or len(hiring_team) == 0:
        return ""
        
    summary_parts = ["Open to view!"]
    summary_parts.append("\nHiring Team:")
    
    for member in hiring_team:
        member_info = f"• {member.get('full_name', 'Unknown')}"
        if member.get('role'):
            member_info += f", {member.get('role')}"
        if member.get('linkedin_url'):
            member_info += f" - {member.get('linkedin_url')}"
        summary_parts.append(member_info)
    
    return "\n".join(summary_parts)

def get_jobs_from_minio(minio_info):
    minio_config = wmill.get_resource("f/ai-enrichment/minio")
    minio_client = Minio(
        minio_config["endpoint"],
        access_key=minio_config["access_key"],
        secret_key=minio_config["secret_key"],
        secure=minio_config.get("secure", True)
    )
    
    object_name = minio_info.get("object_name")
    
    # Validate that this is a TheirStack file
    if not object_name or "theirstack" not in object_name.lower():
        raise ValueError(f"Invalid file for TheirStack processing. Expected file name to contain 'theirstack', got: {object_name}")
    
    print(f"Retrieving TheirStack jobs from: {minio_info.get('bucket')}/{object_name}")
    response = minio_client.get_object(minio_info.get("bucket"), object_name)
    
    with gzip.GzipFile(fileobj=io.BytesIO(response.read()), mode='r') as gz:
        # Read the gzipped content line by line (JSONL format)
        content = gz.read().decode('utf-8')
        jobs_list = []
        
        for line in content.splitlines():
            if line.strip():  # Skip empty lines
                try:
                    jobs_list.append(json.loads(line))
                except json.JSONDecodeError as e:
                    print(f"Error parsing JSON line: {e}")
        
        print(f"Retrieved {len(jobs_list)} jobs")
        return pd.DataFrame(jobs_list)

def process_jobs(jobs_df, prompt):
    openrouter_api_key = wmill.get_resource("f/ai-enrichment/openrouter").get("api_key")
    
    if isinstance(jobs_df, dict) and 'data' in jobs_df:
        # Handle TheirStack API schema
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
        
        # Safely check for missing title or description
        job_title = job.get('job_title')
        description = job.get('description')
        
        # Handle both scalar and array-like values
        title_missing = job_title is None or (hasattr(job_title, 'size') and job_title.size == 0) or (isinstance(job_title, str) and not job_title.strip()) or pd.isna(job_title)
        desc_missing = description is None or (hasattr(description, 'size') and description.size == 0) or (isinstance(description, str) and not description.strip()) or pd.isna(description)
        
        if title_missing or desc_missing:
            print(f"Skipping job with missing title or description")
            continue
            
        try:
            # Convert job to dict with NaN values as None
            job_dict = {}
            for k, v in job.items():
                # Safer handling of NaN values for both scalar and array-like objects
                if isinstance(v, (list, dict)):
                    job_dict[k] = v
                elif hasattr(v, 'size'):
                    # Handle array-like objects
                    if v.size > 0:
                        job_dict[k] = v
                    else:
                        job_dict[k] = None
                elif pd.isna(v):
                    job_dict[k] = None
                else:
                    job_dict[k] = v
            
            # Evaluate job
            evaluation = evaluate_job_opportunity(job_dict, openrouter_api_key, prompt)
            
            # Check if the evaluation was incomplete (missing reasoning)
            retry_count = 0
            while (not evaluation.get("reasoning") or (evaluation.get("score", 0) == 0 and "manufacturing" in str(job_dict.get('job_title', '')).lower())) and retry_count < 2:
                print(f"Retrying evaluation - incomplete response or potential manufacturing role with score 0")
                retry_count += 1
                evaluation = evaluate_job_opportunity(job_dict, openrouter_api_key, prompt)
            
            # Add evaluation to job data
            job_dict["score"] = int(evaluation.get("score", 0)) if evaluation.get("score") is not None else 0
            job_dict["evaluation_reasoning"] = evaluation.get("reasoning", "")
            
            # If still missing reasoning after retries, provide a default one
            if not job_dict["evaluation_reasoning"]:
                if job_dict["score"] > 0:
                    job_dict["evaluation_reasoning"] = "Job appears to be relevant to pharmaceutical or manufacturing industries"
                else:
                    job_dict["evaluation_reasoning"] = "Unable to determine relevance to CDMO space"
            
            # Format hiring team info
            if job_dict.get('hiring_team'):
                job_dict["hiring_team_summary"] = format_hiring_team(job_dict.get('hiring_team'))
            
            results.append(job_dict)
        except Exception as e:
            print(f"Error processing job {index}: {str(e)}")
            # Safely convert job to dict, handling array-like objects
            job_dict = {}
            for k, v in job.items():
                if isinstance(v, (list, dict)):
                    job_dict[k] = v
                elif hasattr(v, 'size'):
                    if v.size > 0:
                        job_dict[k] = v
                    else:
                        job_dict[k] = None
                elif pd.isna(v):
                    job_dict[k] = None
                else:
                    job_dict[k] = v
            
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
    try:
        # Filter by score and employment status
        df = df[df['score'] > 0].copy()
        
        if df.empty:
            print("No valid jobs after filtering")
            return False
        
        # Map fields
        df_mapped = df.copy()
        df_mapped['title'] = df_mapped['job_title']
        df_mapped['job_url'] = df_mapped['url']
        df_mapped['job_url_direct'] = df_mapped['final_url']
        df_mapped['is_remote'] = df_mapped['remote']
        
        # Process company object
        def extract_company_info(row):
            if pd.notna(row.get('company_object')) and isinstance(row.get('company_object'), dict):
                company_obj = row.get('company_object')
                row['company_industry'] = company_obj.get('industry')
                row['company_url'] = company_obj.get('url')
                row['company_url_direct'] = company_obj.get('domain')
                row['company_num_employees'] = company_obj.get('employee_count')
                row['company_description'] = company_obj.get('long_description')
                # Add additional company fields
                row['company_size_range'] = company_obj.get('employee_count_range')
                row['company_funding'] = company_obj.get('total_funding_usd')
                row['company_revenue'] = company_obj.get('annual_revenue_usd')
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
                if not pd.isna(row.get("date_posted")):
                    try:
                        if isinstance(row.get("date_posted"), (int, float)) and row.get("date_posted") > 1000000000000:
                            date_posted_iso = datetime.fromtimestamp(row.get("date_posted") / 1000, tz=timezone.utc).strftime("%Y-%m-%d")
                        elif isinstance(row.get("date_posted"), str):
                            date_posted_iso = parser.parse(row.get("date_posted")).strftime("%Y-%m-%d")
                    except Exception:
                        pass
                
                # Build record
                record = {
                    "job_url": row.get("job_url"),
                    "job_url_direct": row.get("job_url_direct"),
                    "title": row.get("title"),
                    "company": row.get("company"),
                    "enrichment": row.get("hiring_team_summary"),
                    "location": row.get("location"),
                    "date_posted": date_posted_iso,
                    "score": int(row.get("score", 0)),
                    "is_remote": safe_bool_conversion(row.get("is_remote", False)),
                    "description": row.get("description"),
                    "job_type": "fulltime",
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
                    if hasattr(value, 'size') and getattr(value, 'size', -1) == 0: # Safely check size, assumes size is int and >=0
                        clean_record[key] = []
                    # Priority 2: Handle numpy/pandas scalar types that have .item()
                    elif hasattr(value, 'item'):
                        try:
                            clean_record[key] = value.item()
                        except (ValueError, AttributeError):
                            # If .item() fails (e.g., it was a non-empty array/series not caught above)
                            # or if it's an object that has .item but it's not what we expect.
                            clean_record[key] = str(value) # Fallback to string representation
                    # Priority 3: Handle other non-basic types
                    elif not isinstance(value, (str, int, float, bool, list, dict, type(None))):
                        clean_record[key] = str(value)
                    # Priority 4: Handle non-finite floats (NaN, Inf)
                    elif isinstance(value, float) and (not np.isfinite(value)):
                        clean_record[key] = None
                    # Else: value is already a basic JSON-serializable type or None, no change needed.
                        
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
