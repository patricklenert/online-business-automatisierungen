import wmill
from typing import List, Optional, Dict, Any
from datetime import datetime
import requests

def main(
    # Unified search parameters
    search_term: str = "Python Developer",
    location: str = "Germany", 
    country_code: str = "DE",
    
    # Time/freshness parameters
    max_age_days: int = 3,
    
    # Result limits
    max_results_per_source: int = 20,
    
    # Job requirements/filters
    job_type: str = "FULL_TIME", 
    experience_level: str = "2-5,5-10",
    
    # Source selection
    enable_jobspy: bool = True,
    enable_jsearch: bool = True, 
    enable_techmap: bool = True,
    enable_theirstack: bool = True,
    enable_fantastic_jobs: bool = True,
    
    # Advanced parameters
    skills: Optional[str] = None,
    industry: Optional[str] = None,
    company_tags: Optional[List[str]] = None,
    include_linkedin: bool = True,
    
    # AI Evaluation
    prompt: str = "",
    
    # NocoDB configuration
    nocodb_table: str = "",
) -> Dict[str, Any]:
    """
    Unified job database script that triggers multiple job-scraping flows
    with standardized parameters mapped to each API's requirements.
    
    The prompt parameter allows custom AI evaluation prompts to be passed
    to flows that support AI-based job evaluation (like techmap_ai).
    """
    
    print(f"Starting unified job search for: {search_term} in {location}")
    
    # Store job IDs from async flows
    triggered_jobs = {}
    
    # 1. JobSpy Flow
    if enable_jobspy:
        try:
            # Map country codes to JobSpy expected country names
            jobspy_country_map = {
                "DE": "germany",
                "US": "united states", 
                "GB": "united kingdom",
                "FR": "france",
                "IT": "italy",
                "ES": "spain",
                "NL": "netherlands",
                "BE": "belgium",
                "AT": "austria",
                "CH": "switzerland",
                "PL": "poland",
                "CZ": "czechia",
                "SE": "sweden",
                "NO": "norway",
                "DK": "denmark",
                "FI": "finland",
                "CA": "canada",
                "AU": "australia",
                "IN": "india",
                "JP": "japan",
                "BR": "brazil",
                "MX": "mexico",
                "AR": "argentina",
                "CL": "chile",
                "CO": "colombia",
                "PE": "peru",
                "UY": "uruguay",
                "VE": "venezuela",
                # Add more mappings as needed
            }
            
            # Get JobSpy country name or fallback to "worldwide"
            jobspy_country = jobspy_country_map.get(country_code.upper(), "worldwide")
            print(f"Mapping country code '{country_code}' to JobSpy country '{jobspy_country}'")
            
            jobspy_params = {
                "site_name": ['indeed', 'linkedin', 'zip_recruiter', 'glassdoor', 'google'],
                "search_term": search_term,
                "location": location,
                "results_wanted": max_results_per_source,
                "hours_old": max_age_days * 24,  # Convert days to hours
                "country_indeed": jobspy_country,
                "linkedin_fetch_description": True,
                "proxies": [''],
                "nocodb_table": nocodb_table,
                "prompt": prompt
            }
            
            job_id = wmill.run_flow_async(
                path="u/patricklenert/job_leads",
                args=jobspy_params
            )
            triggered_jobs["jobspy"] = job_id
            print(f"Triggered JobSpy flow: {job_id}")
            
        except Exception as e:
            print(f"Failed to trigger JobSpy: {e}")
    
    # 2. JSearch Flow
    if enable_jsearch:
        try:
            # Map job_type to JSearch date_posted format
            date_posted_map = {
                1: "today",
                2: "today", 
                3: "3days",
                7: "week",
                30: "month"
            }
            date_posted = "3days"  # default
            for days, jsearch_period in date_posted_map.items():
                if max_age_days <= days:
                    date_posted = jsearch_period
                    break
            
            jsearch_params = {
                "query": search_term,
                "num_pages": max(1, max_results_per_source // 10),  # JSearch returns ~10 per page
                "country": country_code.lower(),
                "date_posted": date_posted,
                "job_requirements": None,  # Could map experience_level here if needed
                "nocodb_table": nocodb_table,
                "prompt": prompt
            }
            
            job_id = wmill.run_flow_async(
                path="u/patricklenert/JSearch", 
                args=jsearch_params
            )
            triggered_jobs["jsearch"] = job_id
            print(f"Triggered JSearch flow: {job_id}")
            
        except Exception as e:
            print(f"Failed to trigger JSearch: {e}")
    
    # 3. Techmap Flow  
    if enable_techmap:
        try:
            techmap_params = {
                "title": search_term,
                "skills": skills,
                "industry": industry, 
                "days_back": max_age_days,
                "country_code": country_code,
                "nocodb_table": nocodb_table,
                "prompt": prompt
            }
            
            job_id = wmill.run_flow_async(
                path="u/patricklenert/techmap",
                args=techmap_params
            )
            triggered_jobs["techmap"] = job_id
            print(f"Triggered Techmap flow: {job_id}")
            
        except Exception as e:
            print(f"Failed to trigger Techmap: {e}")
    
    # 4. TheirStack Flow
    if enable_theirstack:
        try:
            # Parse search_term into job_description_patterns
            job_description_patterns = [search_term]
            if "," in search_term:
                job_description_patterns = [term.strip() for term in search_term.split(",")]
            
            theirstack_params = {
                "limit": min(max_results_per_source, 100),  # TheirStack has limits
                "posted_at_max_age_days": max_age_days,
                "country_codes": [country_code],
                "company_tags": company_tags or [""],
                "job_description_patterns": job_description_patterns,
                "nocodb_table": nocodb_table,
                "prompt": prompt
            }
            
            job_id = wmill.run_flow_async(
                path="u/patricklenert/theirstack",
                args=theirstack_params  
            )
            triggered_jobs["theirstack"] = job_id
            print(f"Triggered TheirStack flow: {job_id}")
            
        except Exception as e:
            print(f"Failed to trigger TheirStack: {e}")
    
    # 5. Fantastic Jobs Flow
    if enable_fantastic_jobs:
        try:
            fantastic_params = {
                "search_term": f"'{search_term}'",  # Wrap in quotes for API
                "location": f'"{location}"',  # Wrap in quotes for API
                "job_type": job_type,
                "experience_level": experience_level,
                "include_linkedin": include_linkedin,
                "results_offset": 0,
                "nocodb_table": nocodb_table,
                "prompt": prompt
            }
            
            job_id = wmill.run_flow_async(
                path="u/patricklenert/fantastic_jobs",
                args=fantastic_params
            )
            triggered_jobs["fantastic_jobs"] = job_id  
            print(f"Triggered Fantastic Jobs flow: {job_id}")
            
        except Exception as e:
            print(f"Failed to trigger Fantastic Jobs: {e}")
    
    # Summary
    total_triggered = len(triggered_jobs)
    print(f"\nSuccessfully triggered {total_triggered} job-scraping flows:")
    for source, job_id in triggered_jobs.items():
        print(f"  - {source}: {job_id}")
    
    # Send notification
    try:
        message = f"Triggered {total_triggered} job flows for '{search_term}' in {location}"
        requests.post("https://ntfy.example.com/jobs-leads-notification", 
                     data=message.encode(encoding='utf-8'))
    except Exception as e:
        print(f"Failed to send notification: {e}")
    
    return {
        "triggered_jobs": triggered_jobs,
        "search_parameters": {
            "search_term": search_term,
            "location": location,
            "country_code": country_code,
            "max_age_days": max_age_days,
            "max_results_per_source": max_results_per_source,
            "prompt": prompt
        },
        "total_flows_triggered": total_triggered,
        "timestamp": datetime.now().isoformat()
    }
