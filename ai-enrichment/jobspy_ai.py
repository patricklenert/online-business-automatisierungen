#extra_requirements:
#psycopg2-binary
#sqlalchemy

import pandas as pd
import requests
import json
import wmill
import io
from minio import Minio
import gzip
import re
from sqlalchemy import create_engine, Integer
from sqlalchemy import text
from urllib.parse import urlparse
import numpy as np

# Configuration

def evaluate_job_opportunity(job_details, api_key, custom_prompt):
    # Replace N/A values with empty strings for non-essential fields
    company = job_details.get('company', '') if not pd.isna(job_details.get('company', '')) else "Unknown company"
    print(f"Company: {company}")
    location = job_details.get('location', '') if not pd.isna(job_details.get('location', '')) else "Unknown location"
    print(f"Location: {location}")
    
    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
    }

    # Use custom prompt if provided, otherwise use default
    if custom_prompt:
        prompt = f"""
    Job Details:
    Title: {job_details['title']}
    Company: {company}
    Location: {location}
    Description: {job_details['description']}

    {custom_prompt}
    """
    else:
        prompt = f"""
    Job Details:
    Title: {job_details['title']}
    Company: {company}
    Location: {location}
    Description: {job_details['description']}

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
    
    payload = {
        "model": "openai/gpt-4.1-mini",
        "messages": [
            {"role": "user", "content": prompt}
        ],
        "response_format": {"type": "json_object"}
    }
    
    try:
        response = requests.post("https://openrouter.ai/api/v1/chat/completions", headers=headers, json=payload)
        response.raise_for_status()
        result = response.json()
        
        if 'choices' in result and len(result['choices']) > 0:
            content = result['choices'][0]['message']['content']
            return json.loads(content)
        else:
            return {
                "score": 0,
                "reasoning": "Failed to evaluate job",
            }
    except Exception as e:
        print(f"Error calling OpenRouter API: {e}")
        return {
            "score": 0,
            "reasoning": f"Error: {str(e)}",
        }

def enrich_with_hunter(job_data, api_key, openrouter_api_key=None):
    """
    Enrich job data with company information from Hunter.io API.
    
    Args:
        job_data: Dictionary containing job information
        api_key: Hunter.io API key
        openrouter_api_key: Optional OpenRouter API key for domain discovery
        
    Returns:
        dict: Original job_data with added hunter_info field containing enrichment data
    """
    try:
        print(f"Enriching job data for {job_data.get('title', 'Unknown job')} at {job_data.get('company', 'Unknown company')}")
        
        # Extract domain from company_url_direct
        domain = None
        if job_data.get('company_url_direct'):
            # Parse the URL and extract domain without www.
            parsed_url = urlparse(job_data.get('company_url_direct'))
            if parsed_url.netloc:
                domain = parsed_url.netloc
                # Remove www. prefix if present
                if domain.startswith('www.'):
                    domain = domain[4:]
        
        # If domain not found but OpenRouter API key is provided, try to discover it
        if not domain and openrouter_api_key and job_data.get('company'):
            print(f"No direct URL found, attempting to discover domain for {job_data.get('company', 'Unknown company')}")
            domain = discover_company_domain(job_data.get('company'), openrouter_api_key)
        
        if not domain:
            print(f"Unable to find domain for {job_data.get('company', 'Unknown company')}")
            return job_data
        
        print(f"Found domain: {domain}, querying Hunter.io API")
        
        # Query Hunter.io API
        hunter_url = f"https://api.hunter.io/v2/domain-search?domain={domain}&api_key={api_key}"
        response = requests.get(hunter_url)
        
        if response.status_code != 200:
            print(f"Error from Hunter.io API: {response.status_code} - {response.text}")
            return job_data
        
        # Parse response
        hunter_data = response.json().get('data', {})
        
        # Extract relevant information
        city = hunter_data.get('city')
        headcount = hunter_data.get('headcount')
        company_type = hunter_data.get('company_type')
        emails = hunter_data.get('emails', [])
        
        # Format emails information
        formatted_emails = []
        for email in emails:
            # Ensure all values are JSON serializable
            confidence = email.get('confidence')
            # Convert confidence to integer if it's a float to avoid JSON compliance issues
            if isinstance(confidence, float):
                confidence = int(confidence)
                
            email_info = {
                'email': email.get('value'),
                'name': f"{email.get('first_name', '')} {email.get('last_name', '')}".strip(),
                'position': email.get('position'),
                'department': email.get('department'),
                'confidence': confidence
            }
            formatted_emails.append(email_info)
        
        # Create enrichment data
        enrichment = {
            'city': city,
            'headcount': headcount,
            'company_type': company_type,
            'emails': formatted_emails
        }
        
        # Create a formatted summary for NocoDB long text field
        summary_parts = []
        
        summary_parts.append("Open to view!")
        if city:
            summary_parts.append(f"City: {city}")
        if headcount:
            summary_parts.append(f"Headcount: {headcount}")
        if company_type:
            summary_parts.append(f"Company Type: {company_type}")
        
        if formatted_emails:
            summary_parts.append("\nEmails:")
            for email_info in formatted_emails:
                email_summary = f"• {email_info['email']} - {email_info['name']}"
                if email_info.get('position'):
                    email_summary += f", {email_info['position']}"
                if email_info.get('department'):
                    email_summary += f" ({email_info['department']})"
                summary_parts.append(email_summary)
        
        # Join all parts with newlines
        enrichment_summary = "\n".join(summary_parts)
        
        # Add enrichment data to job_data
        job_data['hunter_info'] = enrichment
        job_data['hunter_summary'] = enrichment_summary
        
        print(f"Successfully enriched job data for {job_data.get('company', 'Unknown company')}")
        return job_data
    
    except Exception as e:
        print(f"Error enriching job data: {str(e)}")
        return job_data

def discover_company_domain(company_name, api_key):
    """
    Use OpenRouter to discover the domain of a company.
    
    Args:
        company_name: Name of the company
        api_key: OpenRouter API key
        
    Returns:
        str: Company domain or None if not found
    """
    print(f"Discovering domain for {company_name}")
    if not company_name or not api_key:
        return None
    
    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
    }
    
    prompt = f"""
    What is the official website domain (just the domain, not the full URL) for the company "{company_name}"?
    
    Return only the domain name in the format "example.com" without any http://, https://, or www. prefixes.
    Do not include any explanations or other text in your response.
    """
    
    payload = {
        "model": "perplexity/sonar",
        "messages": [
            {"role": "user", "content": prompt}
        ]
    }
    
    try:
        response = requests.post("https://openrouter.ai/api/v1/chat/completions", headers=headers, json=payload)
        response.raise_for_status()
        result = response.json()
        print(f"Domain discovery result: {result}")
        if 'choices' in result and len(result['choices']) > 0:
            domain = result['choices'][0]['message']['content'].strip()
            print(f"Domain: {domain}")
            # Simple validation to ensure we have a domain-like string
            if re.match(r'^[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$', domain):
                return domain
            
        return None
    except Exception as e:
        print(f"Error discovering company domain: {str(e)}")
        return None

def get_jobs_from_minio(minio_info):
    """Retrieve jobs data from Minio storage"""
    # Get Minio credentials from Windmill resources
    minio_config = wmill.get_resource("f/ai-enrichment/minio")
    
    # Initialize Minio client
    minio_client = Minio(
        minio_config["endpoint"],
        access_key=minio_config["access_key"],
        secret_key=minio_config["secret_key"],
        secure=minio_config.get("secure", True)
    )
    
    bucket_name = minio_info.get("bucket")
    object_name = minio_info.get("object_name")
    
    # Get object
    response = minio_client.get_object(bucket_name, object_name)
    
    # Read compressed JSONL data
    compressed_data = response.read()
    
    # Decompress and load as DataFrame
    with gzip.GzipFile(fileobj=io.BytesIO(compressed_data), mode='r') as gz:
        jobs_df = pd.read_json(gz, lines=True)
    
    print(f"Retrieved {len(jobs_df)} jobs from Minio")
    return jobs_df

def process_jobs(jobs_df, prompt):
    """Main function to process jobs"""
    # Get OpenRouter API key from Windmill resources
    print("Fetching OpenRouter API key from Windmill resources...")
    openrouter_api_key = wmill.get_resource("f/ai-enrichment/openrouter").get("api_key")
    
    # Convert jobs_df to DataFrame if it's a list
    if isinstance(jobs_df, list):
        print("Converting jobs list to DataFrame...")
        jobs_df = pd.DataFrame(jobs_df)
    
    if jobs_df.empty:
        print("No jobs found to process")
        return []
    
    print(f"Processing {len(jobs_df)} jobs")
    
    # Process each job
    results = []
    for index, job in jobs_df.iterrows():
        print(f"Evaluating job {index+1}/{len(jobs_df)}: {job.get('title', 'Unknown')}")
        try:
            # Check if essential fields are present
            if pd.isna(job.get('title')) or pd.isna(job.get('description')):
                print(f"Skipping job {index+1} with missing essential data (title or description)")
                continue
                
            # Create normalized job dictionary with consistent keys
            job_dict = {}
            for key in job.index:
                # Convert NaN values to None
                value = job[key]
                if pd.isna(value):
                    job_dict[key] = None
                else:
                    job_dict[key] = value
            
            evaluation = evaluate_job_opportunity(job_dict, openrouter_api_key, prompt)
            
            # Add evaluation results to the job data
            job_with_evaluation = job_dict.copy()
            # Ensure score is an integer
            try:
                job_with_evaluation["score"] = int(evaluation.get("score", 0))
            except (ValueError, TypeError):
                job_with_evaluation["score"] = 0
                
            job_with_evaluation["evaluation_reasoning"] = evaluation.get("reasoning", "")

            results.append(job_with_evaluation)
        except Exception as e:
            print(f"Error processing job {index}: {str(e)}")
            # Add job with default evaluation values
            job_dict = {}
            for key in job.index:
                value = job[key]
                if pd.isna(value):
                    job_dict[key] = None
                else:
                    job_dict[key] = value
                
            job_with_evaluation = job_dict.copy()
            job_with_evaluation["score"] = 0
            job_with_evaluation["evaluation_reasoning"] = f"Error during evaluation: {str(e)}"

            results.append(job_with_evaluation)
    
    # Convert results to DataFrame and ensure score is present
    results_df = pd.DataFrame(results)
    
    # If somehow score is still missing, add it with default values
    if 'score' not in results_df.columns and not results_df.empty:
        results_df['score'] = 0
    
    # Ensure score is numeric before sorting
    if not results_df.empty:
        # Convert score to numeric, errors='coerce' will convert non-numeric values to NaN
        results_df['score'] = pd.to_numeric(results_df['score'], errors='coerce')
        # Replace NaN with 0
        results_df['score'] = results_df['score'].fillna(0)
        # Convert to integer
        results_df['score'] = results_df['score'].astype(int)
        
        # Sort by score (highest first)
        sorted_results = results_df.sort_values(by="score", ascending=False)
        
        # Get the best opportunities
        best_opportunities = sorted_results[sorted_results["score"] > 70]
        print(f"Found {len(best_opportunities)} good staffing opportunities")
        return sorted_results
    else:
        print("No results found")
        return results_df

def save_to_postgres(df, table_name="job_leads"):
    """Save DataFrame to PostgreSQL database"""
    try:
        # Filter jobs to only include those with score > 0
        df = df[df['score'] > 0].copy()
        
        # Filter out jobs that are ONLY parttime (keep those with combinations or empty/null)
        df = df[~(df['job_type'].notna() & ((df['job_type'] == 'parttime') | (df['job_type'] == 'part-time')))].copy()
        
        if df.empty:
            print("No valid jobs found after filtering, skipping PostgreSQL save")
            return False
            
        print(f"Saving {len(df)} valid jobs to PostgreSQL")
        
        # Get database credentials from Windmill resources
        db_config = wmill.get_resource("f/ai-enrichment/postgres")
        
        # Map the resource field names to SQLAlchemy connection parameters
        # Based on the resource field names: dbname, host, password, port, user
        db_url = f"postgresql://{db_config['user']}:{db_config['password']}@{db_config['host']}:{db_config['port']}/{db_config['dbname']}"
        engine = create_engine(db_url)
        
        # Set schema explicitly to 'public'
        schema_name = 'public'
        
        # Create a copy of the dataframe to avoid modifying the original
        df_copy = df.copy()
        
        # Store original id if it exists
        if 'id' in df_copy.columns:
            df_copy['original_id'] = df_copy['id']
            df_copy = df_copy.drop('id', axis=1)
        
        # Add a sequential numeric id column for primary key
        df_copy = df_copy.reset_index(drop=True)
        df_copy.insert(0, 'id', range(1, len(df_copy) + 1))
        
        # Create table with id column as Integer type
        df_copy.to_sql(
            table_name, 
            con=engine, 
            if_exists='replace', 
            index=False, 
            schema=schema_name,
            dtype={'id': Integer()}
        )
        
        # Execute raw SQL to add primary key constraint
        with engine.begin() as conn:
            conn.execute(text(f"ALTER TABLE {schema_name}.{table_name} ADD PRIMARY KEY (id)"))
        
        print(f"Successfully saved {len(df_copy)} records to {schema_name}.{table_name} with primary key")
        return True
    except Exception as e:
        print(f"Error saving to PostgreSQL: {str(e)}")
        return False

def get_nocodb_records(api_token, table_id, base_url):
    """
    Fetch job_url field from existing records in NocoDB table posted within the last week.
    
    Args:
        api_token: NocoDB API token
        table_id: NocoDB table ID
    
    Returns:
        set: Set of all job_urls from the NocoDB table for recent jobs
    """
    try:
        print("Fetching existing job URLs from recent posts in NocoDB table...")
        
        # Calculate date range - two weeks ago to today
        from datetime import datetime, timedelta
        today = datetime.now()
        one_week_ago = today - timedelta(days=14)
        
        # Format dates in YYYY-MM-DD format (current year, not future year)
        today_str = today.strftime("%Y-%m-%d")
        one_week_ago_str = one_week_ago.strftime("%Y-%m-%d")
        
        print(f"Checking for jobs posted between {one_week_ago_str} and {today_str}")
        
        # NocoDB API endpoint for listing records
        api_url = f"{base_url}/api/v2/tables/{table_id}/records"
        
        # Headers required for NocoDB API
        headers = {
            "xc-token": api_token,
            "Content-Type": "application/json"
        }
        
        # Restore where condition with proper date format
        # Format: where=(date_posted,ge,2023-05-01)~and(date_posted,le,2023-05-08)
        where_condition = f"(date_posted,ge,{one_week_ago_str})~and(date_posted,le,{today_str})"
        
        # Try with the where condition first
        params = {
            "fields": "job_url",
            "where": where_condition,
            "pageSize": 100  # Maximum page size
        }
        
        all_job_urls = set()
        page = 1
        
        # First attempt with where condition
        try:
            # Test first page with where condition
            test_params = params.copy()
            test_params["page"] = 1
            
            response = requests.get(api_url, headers=headers, params=test_params)
            
            # If there's an error with the where condition, fallback to no filtering
            if response.status_code != 200:
                print(f"Date filtering error: {response.status_code} - {response.text}")
                print("Falling back to fetching all records without date filtering")
                # Remove where condition
                params.pop("where", None)
        except Exception as e:
            print(f"Error with date filtering: {str(e)}")
            # Remove where condition
            params.pop("where", None)
        
        # Pagination: fetch records page by page
        while True:
            # Update page parameter
            params["page"] = page
            
            # Send request to NocoDB API
            response = requests.get(api_url, headers=headers, params=params)
            
            if response.status_code != 200:
                print(f"Error fetching job URLs: {response.status_code} - {response.text}")
                break
                
            # Parse response
            data = response.json()
            records = data.get("list", [])
            
            if not records:
                break
            
            # Extract job_urls from this page
            for record in records:
                if record.get("job_url"):
                    all_job_urls.add(record["job_url"])
            
            # Check pagination info
            page_info = data.get("pageInfo", {})
            if page_info.get("isLastPage", True):
                break
                
            # Go to next page
            page += 1
        
        print(f"Found {len(all_job_urls)} unique job URLs in recent records")
        return all_job_urls
            
    except Exception as e:
        print(f"Error fetching NocoDB job URLs: {str(e)}")
        return set()

def save_to_nocodb(df, api_token, table_id, base_url):
    """
    Send job data to NocoDB API.
    
    Args:
        df: DataFrame containing job data
        api_token: NocoDB API token
        table_id: NocoDB table ID
    
    Returns:
        bool: Success/failure of the operation
    """
    try:
        # Filter jobs to only include those with score > 0
        df = df[df['score'] > 0].copy()
        
        # Filter out jobs that are ONLY parttime (keep those with combinations or empty/null)
        df = df[~(df['job_type'].notna() & ((df['job_type'] == 'parttime') | (df['job_type'] == 'part-time')))].copy()
        
        if df.empty:
            print("No valid jobs found after filtering, skipping NocoDB save")
            return False
        
        # Get existing job URLs to check for duplicates
        existing_job_urls = get_nocodb_records(api_token, table_id, base_url)
        
        # Filter out jobs that already exist in the database
        df_new = df[~df['job_url'].isin(existing_job_urls)].copy()
        
        if df_new.empty:
            print("All jobs already exist in NocoDB table, skipping upload")
            return True
            
        print(f"Found {len(df_new)} new jobs to add to NocoDB (filtered out {len(df) - len(df_new)} duplicates)")
        
        # Now that we know which jobs will be added, enrich high-scoring jobs with Hunter.io data
        try:
            # Get Hunter API key from Windmill resources
            hunter_api_key = wmill.get_resource("f/ai-enrichment/hunter").get("api_key")
            openrouter_api_key = wmill.get_resource("f/ai-enrichment/openrouter").get("api_key")
            
            if hunter_api_key:
                # Create a copy to avoid modifying the original dataframe
                df_new_enriched = df_new.copy()
                # Only enrich jobs with score >= 80
                high_score_indices = df_new_enriched['score'] >= 80
                
                if high_score_indices.any():
                    print(f"Enriching {high_score_indices.sum()} high-scoring jobs with Hunter.io data")
                    
                    # Apply enrichment to each high-scoring job
                    for idx in df_new_enriched[high_score_indices].index:
                        job_row = df_new_enriched.loc[idx].to_dict()
                        print(f"Enriching job: {job_row.get('title', 'Unknown')}")
                        enriched_job = enrich_with_hunter(job_row, hunter_api_key, openrouter_api_key)
                        
                        # Update the dataframe with enriched data
                        for key, value in enriched_job.items():
                            if key not in df_new_enriched.columns:
                                df_new_enriched[key] = None
                            df_new_enriched.at[idx, key] = value
                    
                    # Use the enriched dataframe for the rest of the process
                    df_copy = df_new_enriched.copy()
                else:
                    print("No high-scoring jobs to enrich")
                    df_copy = df_new.copy()
            else:
                print("Hunter API key not found, skipping enrichment")
                df_copy = df_new.copy()
        except Exception as e:
            print(f"Error during enrichment: {str(e)}")
            df_copy = df_new.copy()
            
        # NocoDB API endpoint for creating records
        api_url = f"{base_url}/api/v2/tables/{table_id}/records"
        
        # Headers required for NocoDB API
        headers = {
            "xc-token": api_token,
            "Content-Type": "application/json"
        }
        
        # Process data in batches to avoid large requests
        batch_size = 20
        success_count = 0
        
        # Process dataframe in batches
        for i in range(0, len(df_copy), batch_size):
            batch = df_copy.iloc[i:i+batch_size]
            
            # Convert batch to list of dictionaries for API
            records = []
            
            for _, row in batch.iterrows():
                # Convert date_posted (timestamp in milliseconds) to ISO datetime string if present
                date_posted_iso = None
                if not pd.isna(row.get("date_posted")):
                    try:
                        # Check if it's a millisecond timestamp (common format in job data)
                        if isinstance(row.get("date_posted"), (int, float)) and row.get("date_posted") > 1000000000000:
                            # Convert milliseconds to seconds for datetime
                            from datetime import datetime, timezone
                            date_posted_iso = datetime.fromtimestamp(row.get("date_posted") / 1000, tz=timezone.utc).strftime("%Y-%m-%d")
                        elif isinstance(row.get("date_posted"), str):
                            # Parse string date if in standard format
                            from dateutil import parser
                            date_posted_iso = parser.parse(row.get("date_posted")).strftime("%Y-%m-%d")
                    except Exception as e:
                        print(f"Error converting date_posted: {e}")
                
                # Create a clean record with appropriate field names for NocoDB
                record = {
                    "job_url": row.get("job_url"),
                    "job_url_direct": row.get("job_url_direct"),
                    "title": row.get("title"),
                    "company": row.get("company"),
                    "enrichment": row.get("hunter_summary"),
                    "location": row.get("location"),
                    "date_posted": date_posted_iso,
                    "score": int(row.get("score", 0)),
                    "is_remote": row.get("is_remote", False),
                    "description": row.get("description"),
                    "job_type": row.get("job_type"),
                    "company_industry": row.get("company_industry"),
                    "company_url": row.get("company_url"),
                    "company_url_direct": row.get("company_url_direct"),
                    "company_num_employees": row.get("company_num_employees"),
                    "emails": row.get("emails"),
                    "evaluation_reasoning": row.get("evaluation_reasoning"),
                }
                
                # Remove None values to avoid NocoDB issues
                clean_record = {k: v for k, v in record.items() if v is not None}
                
                # Ensure all values are JSON serializable
                for key, value in list(clean_record.items()):
                    # Convert numpy or pandas types to standard Python types
                    if hasattr(value, 'item'):
                        try:
                            # Handle numpy/pandas numeric types
                            clean_record[key] = value.item()
                        except (ValueError, AttributeError):
                            # If conversion fails, convert to string
                            clean_record[key] = str(value)
                    # Handle other non-JSON serializable objects
                    elif not isinstance(value, (str, int, float, bool, list, dict, type(None))):
                        clean_record[key] = str(value)
                    # Ensure floats are not NaN or Infinity
                    elif isinstance(value, float) and (not np.isfinite(value)):
                        clean_record[key] = None
                
                records.append(clean_record)
            
            # Verify JSON serialization works before sending
            try:
                # Test JSON serialization
                json.dumps(records)
            except Exception as e:
                print(f"JSON serialization error: {str(e)}")
                # Try more aggressive approach to fix records
                for i, record in enumerate(records):
                    try:
                        json.dumps(record)
                    except Exception as e:
                        print(f"Record {i} has JSON serialization issues")
                        # Replace problematic record with a safer version
                        safe_record = {}
                        for k, v in record.items():
                            try:
                                json.dumps({k: v})
                                safe_record[k] = v
                            except:
                                safe_record[k] = str(v)
                        records[i] = safe_record
            
            # Send batch to NocoDB API
            response = requests.post(api_url, headers=headers, json=records)
            
            # Check if request was successful
            if response.status_code in [200, 201]:
                success_count += len(records)
                print(f"Successfully sent batch {i//batch_size + 1}, {success_count}/{len(df_copy)} records processed")
            else:
                print(f"Error sending batch {i//batch_size + 1}: {response.status_code} - {response.text}")
        
        print(f"Successfully sent {success_count}/{len(df_copy)} new records to NocoDB")
        return success_count > 0
    except Exception as e:
        print(f"Error sending data to NocoDB: {str(e)}")
        return False

def main(minio_info, nocodb_resource="", prompt="", nocodb_table=""):
    """
    Main function that takes Minio storage info (not the large DataFrame)
    and processes the jobs data
    """
    # Get jobs data from Minio
    jobs_df = get_jobs_from_minio(minio_info)
    
    results = process_jobs(jobs_df, prompt)
    if isinstance(results, pd.DataFrame) and not results.empty:
        # Display top 5 opportunities
        top_opportunities = results.head(5)
        print(top_opportunities)
        
        # Save all results to PostgreSQL
        save_to_postgres(results)
        
        # Get NocoDB API token from Windmill resources
        try:
            nocodb_resource = "u/patricklenert/nocodb_projects"
            nocodb_config = wmill.get_resource(nocodb_resource)
            nocodb_api_token = nocodb_config.get("xc_token")
            # Use custom table if provided, otherwise use table from resource
            table_id = nocodb_table if nocodb_table else nocodb_config.get("table")
            nocodb_base_url = nocodb_config.get("apiUrl")
            # Save to NocoDB if token is available
            if nocodb_api_token:
                save_to_nocodb(results, nocodb_api_token, table_id, nocodb_base_url)
        except Exception as e:
            print(f"Error getting NocoDB token: {str(e)}")
        
        # Return the top opportunities for Windmill to handle
        return top_opportunities.to_dict(orient="records")
    return []