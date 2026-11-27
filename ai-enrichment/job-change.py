import requests
import json
import time
import logging
import os
from datetime import datetime
from typing import List, Dict, Any, Optional, Tuple
import resend  # pip install resend

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler("cdmo_job_monitor.log"),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger("CDMOJobMonitor")

# ======= CONFIGURATION =======
# changedetection.io settings
CHANGEDETECTION_URL = "https://change.pagestats.win"
API_KEY = "your-changedetection-api-key"  # Update this

# Resend email settings
RESEND_API_KEY = "re_yourresendapikey"  # Update this
EMAIL_FROM = "cdmo-monitor@yourdomain.com"  # Update this
EMAIL_TO = "your-email@example.com"  # Update this

# OpenRouter LLM settings
OPENROUTER_API_KEY = "your-openrouter-api-key"  # Update this
OPENROUTER_MODEL = "anthropic/claude-3-opus-20240229-v1:0"  # o3-mini model

# Undb database settings
UNDB_URL = "https://database.example.com"
UNDB_API_KEY = "your-undb-api-key"  # Update this
UNDB_TABLE_ID = "your-cdmo-table-id"  # Update this
class UndbClient:
    """Client for retrieving data from Undb database"""
    
    # List of known job boards - will be used to determine site source
    JOB_BOARDS = [
        "indeed.com",
        "stepstone.de",
        "stepstone.com",
        "linkedin.com",
        "monster.com",
        "glassdoor.com",
        "simplyhired.com",
        "ziprecruiter.com",
        "careerbuilder.com",
        "dice.com",
        "jobserve.com",
        "reed.co.uk",
        "totaljobs.com",
        "xing.com"
    ]
    
    def __init__(self, base_url: str, api_key: str, table_id: str):
        """
        Initialize the Undb client
        
        Args:
            base_url: Base URL for the Undb instance
            api_key: API key for authentication
            table_id: ID of the table containing CDMO data
        """
        self.base_url = base_url.rstrip('/')
        self.api_key = api_key
        self.table_id = table_id
        self.headers = {
            "Content-Type": "application/json",
            "Authorization": f"Bearer {self.api_key}"
        }
    
    def get_watch_configurations(self) -> List[Dict[str, Any]]:
        """
        Retrieve watch configurations from Undb
        
        Returns:
            List of watch configurations for monitoring
        """
        try:
            # Call Undb API to get records from the table
            response = requests.get(
                f"{self.base_url}/api/v1/tables/{self.table_id}/records",
                headers=self.headers
            )
            response.raise_for_status()
            records = response.json().get("data", {}).get("records", [])
            
            # Transform Undb records to the format required by our application
            watch_configs = []
            
            for record in records:
                fields = record.get("fields", {})
                
                # Get watch type - 'company' or 'keyword'
                watch_type = fields.get("type", "company").lower()
                
                if watch_type == "company":
                    # Process as company watch
                    if not fields.get("name") or not fields.get("sites"):
                        continue
                    
                    # Process the sites from a simple string field
                    sites_str = fields.get("sites", "")
                    sites = self._parse_sites(sites_str, fields.get("name", ""))
                    
                    watch_config = {
                        "type": "company",
                        "name": fields.get("name", ""),
                        "sites": sites,
                        "tags": self._parse_tags(fields.get("tags", ""))
                    }
                    
                    watch_configs.append(watch_config)
                    
                elif watch_type == "keyword":
                    # Process as keyword watch
                    if not fields.get("keywords") or not fields.get("sites"):
                        continue
                    
                    # Process the sites with the keywords
                    sites_str = fields.get("sites", "")
                    keywords = fields.get("keywords", "")
                    sites = self._parse_keyword_sites(sites_str, keywords)
                    
                    # Create a recognizable name for the watch
                    keywords_display = keywords.replace(",", " ").strip()
                    if len(keywords_display) > 30:
                        keywords_display = keywords_display[:27] + "..."
                    
                    watch_config = {
                        "type": "keyword",
                        "name": f"Keywords: {keywords_display}",
                        "keywords": keywords,
                        "sites": sites,
                        "tags": self._parse_tags(fields.get("tags", ""))
                    }
                    
                    if fields.get("name"):
                        watch_config["name"] = fields.get("name")
                    
                    watch_configs.append(watch_config)
            
            logger.info(f"Retrieved {len(watch_configs)} watch configurations from Undb")
            return watch_configs
        
        except Exception as e:
            logger.error(f"Failed to retrieve watch configurations from Undb: {str(e)}")
            # Return an empty list as fallback
            return []
    
    def _parse_tags(self, tags_str: str) -> List[str]:
        """Parse comma-separated tags into a list"""
        if not tags_str:
            return []
        return [tag.strip().lower() for tag in tags_str.split(",") if tag.strip()]
    
    def _parse_sites(self, sites_str: str, company_name: str) -> List[Dict[str, str]]:
        """
        Parse site URLs from a string and determine their source type
        
        Args:
            sites_str: Newline or comma-separated list of URLs
            company_name: Name of the company for job board searches
            
        Returns:
            List of site dictionaries with url and source fields
        """
        # Split by newlines or commas
        if '\n' in sites_str:
            urls = [url.strip() for url in sites_str.split('\n') if url.strip()]
        else:
            urls = [url.strip() for url in sites_str.split(',') if url.strip()]
        
        sites = []
        for url in urls:
            # Determine if this is a job board or company site
            source = "company"  # Default to company site
            
            for job_board in self.JOB_BOARDS:
                if job_board in url:
                    source = job_board.split('.')[0]  # Use the domain name as the source
                    
                    # For job boards, ensure the company name is in the search query if not already
                    if company_name.lower() not in url.lower():
                        # Different job boards have different URL patterns
                        if "indeed.com" in url:
                            # Add company to indeed search if not already there
                            if "?q=" in url:
                                url = url.replace("?q=", f"?q={company_name}+")
                            else:
                                url = f"{url}?q={company_name}"
                        elif "linkedin.com" in url:
                            # Add company to LinkedIn search
                            if "keywords=" not in url:
                                url = f"{url}&keywords={company_name}"
                        else:
                            # Generic approach for other job boards
                            if "?" in url:
                                url = f"{url}&q={company_name}"
                            else:
                                url = f"{url}?q={company_name}"
                    break
            
            sites.append({
                "url": url,
                "source": source
            })
        
        return sites
    
    def _parse_keyword_sites(self, sites_str: str, keywords: str) -> List[Dict[str, str]]:
        """
        Parse site URLs from a string and add keywords to job board searches
        
        Args:
            sites_str: Newline or comma-separated list of URLs
            keywords: Keywords to add to job board searches
            
        Returns:
            List of site dictionaries with url and source fields
        """
        # Format keywords for URL inclusion
        # Replace spaces and commas with appropriate URL encoding
        url_keywords = keywords.replace(" ", "+").replace(",", "+")
        
        # Split by newlines or commas
        if '\n' in sites_str:
            urls = [url.strip() for url in sites_str.split('\n') if url.strip()]
        else:
            urls = [url.strip() for url in sites_str.split(',') if url.strip()]
        
        sites = []
        for url in urls:
            # Determine if this is a job board or generic site
            source = "custom"  # Default to custom site
            
            for job_board in self.JOB_BOARDS:
                if job_board in url:
                    source = job_board.split('.')[0]  # Use the domain name as the source
                    
                    # Add keywords to job board URLs
                    if "indeed.com" in url:
                        if "?q=" in url:
                            # Check if keywords are already in the query
                            if not any(kw.lower() in url.lower() for kw in keywords.split()):
                                url = url.replace("?q=", f"?q={url_keywords}+")
                        else:
                            url = f"{url}?q={url_keywords}"
                    elif "linkedin.com" in url:
                        if "keywords=" in url:
                            # Add keywords if not already present
                            if not any(kw.lower() in url.lower() for kw in keywords.split()):
                                url = url.replace("keywords=", f"keywords={url_keywords}+")
                        else:
                            url = f"{url}&keywords={url_keywords}"
                    else:
                        # Generic approach for other job boards
                        if "?" in url and not any(kw.lower() in url.lower() for kw in keywords.split()):
                            url = f"{url}&q={url_keywords}"
                        elif "?" not in url:
                            url = f"{url}?q={url_keywords}"
                    break
            
            sites.append({
                "url": url,
                "source": source
            })
        
        return sites


class ChangeDetectionAPI:
    """Client for interacting with the changedetection.io API"""

    def __init__(self, base_url: str, api_key: str):
        """
        Initialize the changedetection.io API client
        
        Args:
            base_url: Base URL for the changedetection.io instance
            api_key: API key for authentication
        """
        self.base_url = base_url.rstrip('/')
        self.api_key = api_key
        self.headers = {
            "Content-Type": "application/json",
            "X-Api-Key": self.api_key
        }
        self._test_connection()
    
    def _test_connection(self) -> None:
        """Test connection to changedetection.io API"""
        try:
            response = requests.get(f"{self.base_url}/api/v1/watches", headers=self.headers)
            response.raise_for_status()
            logger.info("Successfully connected to changedetection.io API")
        except Exception as e:
            logger.error(f"Failed to connect to changedetection.io: {str(e)}")
            raise
    
    def add_watch(self, url: str, title: str, tags: List[str] = None, 
                 include_filters: List[str] = None, check_interval: int = 21600) -> str:
        """
        Add a new URL to monitor for changes.
        
        Args:
            url: URL to monitor
            title: Title for the watch
            tags: Optional list of tags to categorize the watch
            include_filters: Optional list of terms to focus on
            check_interval: Seconds between checks
            
        Returns:
            Watch UUID if successful
        """
        if tags is None:
            tags = []
            
        if include_filters is None:
            include_filters = []
        
        watch_data = {
            "url": url,
            "title": title,
            "tags": tags,
            "include_filters": include_filters,
            "extract_title": True,
            "check_interval": check_interval
        }
        
        try:
            response = requests.post(
                f"{self.base_url}/api/v1/watch",
                headers=self.headers,
                json=watch_data
            )
            response.raise_for_status()
            watch_uuid = response.json().get("uuid")
            logger.info(f"Added watch for {title}: {url} (UUID: {watch_uuid})")
            return watch_uuid
        except Exception as e:
            logger.error(f"Failed to add watch for {url}: {str(e)}")
            raise
    
    def get_all_watches(self) -> List[Dict[str, Any]]:
        """Get all configured watches"""
        try:
            # Using the correct endpoint: GET /api/v1/watch
            response = requests.get(f"{self.base_url}/api/v1/watch", headers=self.headers)
            response.raise_for_status()
            watches = response.json()
            logger.info(f"Retrieved {len(watches)} watches")
            return watches
        except Exception as e:
            logger.error(f"Failed to get watches: {str(e)}")
            raise
    
    def get_changes(self, watch_uuid: str, limit: int = 10) -> List[Dict[str, Any]]:
        """
        Get recent changes for a specific watch.
        
        Args:
            watch_uuid: UUID of the watch to check
            limit: Maximum number of changes to retrieve
            
        Returns:
            List of changes
        """
        try:
            # Using the correct endpoint: GET /api/v1/watch/<string:uuid>/history
            response = requests.get(
                f"{self.base_url}/api/v1/watch/{watch_uuid}/history?limit={limit}",
                headers=self.headers
            )
            response.raise_for_status()
            changes = response.json()
            logger.info(f"Retrieved {len(changes)} changes for watch {watch_uuid}")
            return changes
        except Exception as e:
            logger.error(f"Failed to get changes for watch {watch_uuid}: {str(e)}")
            raise
    
    def delete_watch(self, watch_uuid: str) -> bool:
        """Delete a watch by UUID"""
        try:
            # Correct endpoint: DELETE /api/v1/watch/:uuid
            response = requests.delete(
                f"{self.base_url}/api/v1/watch/{watch_uuid}",
                headers=self.headers
            )
            response.raise_for_status()
            logger.info(f"Deleted watch {watch_uuid}")
            return True
        except Exception as e:
            logger.error(f"Failed to delete watch {watch_uuid}: {str(e)}")
            return False

    def trigger_check(self, watch_uuid: str) -> bool:
        """Manually trigger a check for a specific watch"""
        try:
            # Using the correct endpoint: GET /api/v1/watch/:uuid
            # Add a query parameter to trigger a check
            response = requests.get(
                f"{self.base_url}/api/v1/watch/{watch_uuid}?recheck=true",
                headers=self.headers
            )
            response.raise_for_status()
            logger.info(f"Triggered check for watch {watch_uuid}")
            return True
        except Exception as e:
            logger.error(f"Failed to trigger check for watch {watch_uuid}: {str(e)}")
            return False
    
    def get_watch_diff(self, watch_uuid: str, change_uuid: str) -> str:
        """
        Get the diff content for a specific change
        
        Args:
            watch_uuid: UUID of the watch
            change_uuid: UUID of the change
            
        Returns:
            Diff text as provided by changedetection.io
        """
        try:
            # This is not directly available in the API
            # We'll use GET /api/v1/watch/<string:uuid>/history/<int:timestamp>
            # and try to extract the diff information from there
            response = requests.get(
                f"{self.base_url}/api/v1/watch/{watch_uuid}/history/{change_uuid}",
                headers=self.headers
            )
            response.raise_for_status()
            
            # The response might contain the actual HTML diff content
            # or we might need to parse it further
            return response.text
        except Exception as e:
            logger.error(f"Failed to get diff for watch {watch_uuid}, change {change_uuid}: {str(e)}")
            return "Unable to retrieve difference information."

    def get_snapshot_content(self, watch_uuid: str, snapshot_id: str) -> str:
        """
        Get the content of a specific snapshot
        
        Args:
            watch_uuid: UUID of the watch
            snapshot_id: UUID of the snapshot
            
        Returns:
            Snapshot content as provided by changedetection.io
        """
        try:
            # Using the correct endpoint: GET /api/v1/watch/<string:uuid>/history/<int:timestamp>
            response = requests.get(
                f"{self.base_url}/api/v1/watch/{watch_uuid}/history/{snapshot_id}",
                headers=self.headers
            )
            response.raise_for_status()
            
            # The response should contain the snapshot content
            return response.text
        except Exception as e:
            logger.error(f"Failed to get snapshot content for watch {watch_uuid}, snapshot {snapshot_id}: {str(e)}")
            return "Unable to retrieve snapshot content."



# ======= END CONFIGURATION =======


class OpenRouterLLM:
    """Client for interacting with OpenRouter LLM API"""
    
    def __init__(self, api_key: str, model: str, referer: str):
        """
        Initialize the OpenRouter client
        
        Args:
            api_key: API key for OpenRouter
            model: Model ID to use
            referer: HTTP Referer header (required by OpenRouter)
        """
        self.api_key = api_key
        self.model = model
        self.referer = referer
        self.base_url = "https://openrouter.ai/api/v1/chat/completions"
    
    def evaluate_change_significance(self, company: str, source: str, difference_text: str) -> Tuple[bool, str]:
        """
        Evaluate if a change is significant enough for a sales employee to reach out.
        
        Args:
            company: Company name
            source: Source of job posting
            difference_text: Text describing the difference found
            
        Returns:
            Tuple containing:
             - Boolean indicating if the change is significant
             - Explanation from the LLM
        """
        if not self.api_key or not self.model:
            logger.warning("OpenRouter API key or model not configured. Skipping LLM evaluation.")
            return True, "LLM evaluation skipped - assuming change is significant"
            
        try:
            # Prepare prompt for the LLM
            prompt = f"""You are an expert in analyzing job postings from CDMO (Contract Development and Manufacturing Organizations) companies.

The following job posting change was detected for {company} (from {source}):

{difference_text}

Analyze this change and determine if it is significant enough that a sales employee should reach out to the company. 
Consider the following factors:
- Does the change suggest a new R&D project or manufacturing campaign?
- Is there potential for new equipment or service purchases?
- Does it indicate expansion, new capabilities, or strategic shift?
- Are there new leadership roles being created?
- Does it mention specific technologies or therapeutic areas?

Respond with YES if the change is significant enough for a sales outreach, or NO if it's routine or not commercially relevant.
After your YES/NO answer, provide a brief explanation of your reasoning.
"""

            # Call OpenRouter API
            headers = {
                "Content-Type": "application/json",
                "Authorization": f"Bearer {self.api_key}",
                "HTTP-Referer": self.referer
            }
            
            payload = {
                "model": self.model,
                "messages": [
                    {"role": "system", "content": "You analyze job posting changes to determine sales opportunities."},
                    {"role": "user", "content": prompt}
                ]
            }
            
            response = requests.post(
                self.base_url,
                headers=headers,
                json=payload
            )
            response.raise_for_status()
            
            llm_response = response.json().get("choices", [{}])[0].get("message", {}).get("content", "")
            logger.info(f"LLM Response: {llm_response}")
            
            # Parse the response
            is_significant = llm_response.strip().upper().startswith("YES")
            explanation = llm_response.replace("YES", "", 1).replace("NO", "", 1).strip()
            
            return is_significant, explanation
            
        except Exception as e:
            logger.error(f"Error evaluating change significance with LLM: {str(e)}")
            # Default to sending notification if LLM evaluation fails
            return True, f"LLM evaluation failed: {str(e)}"


class EmailNotifier:
    """Send notifications via email using Resend"""
    
    def __init__(self, api_key: str, from_email: str, to_email: str):
        """
        Initialize the email notifier
        
        Args:
            api_key: Resend API key
            from_email: Email address to send from
            to_email: Email address to send to
        """
        self.api_key = api_key
        self.from_email = from_email
        self.to_email = to_email
        resend.api_key = self.api_key
    
    def send_notification(self, subject: str, html_content: str) -> bool:
        """
        Send an email notification
        
        Args:
            subject: Email subject
            html_content: HTML content for the email body
            
        Returns:
            True if successful, False otherwise
        """
        try:
            params = {
                "from": self.from_email,
                "to": self.to_email,
                "subject": subject,
                "html": html_content
            }
            
            response = resend.Emails.send(params)
            logger.info(f"Sent email notification: {subject}")
            return True
        except Exception as e:
            logger.error(f"Failed to send email notification: {str(e)}")
            return False


class CDMOJobMonitor:
    """Main class to monitor CDMO job postings"""
    
    def __init__(self, 
                 changedetection_api: ChangeDetectionAPI,
                 llm: Optional[OpenRouterLLM] = None,
                 email_notifier: Optional[EmailNotifier] = None):
        """
        Initialize the CDMO Job Monitor.
        
        Args:
            changedetection_api: Initialized ChangeDetectionAPI client
            llm: Optional OpenRouterLLM client for evaluating changes
            email_notifier: Optional EmailNotifier for sending notifications
        """
        self.cd_api = changedetection_api
        self.llm = llm
        self.email_notifier = email_notifier
    
    def setup_company_watches(self, companies: List[Dict]) -> None:
        """
        Set up watches for a list of companies
        
        Args:
            companies: List of company configurations
        """
        for company in companies:
            company_name = company["name"]
            for site in company["sites"]:
                try:
                    tags = company.get("tags", []).copy()
                    tags.extend([company_name.lower(), site["source"], "cdmo", "jobs"])
                    tags = list(set([tag.lower() for tag in tags]))
                    
                    watch_uuid = self.cd_api.add_watch(
                        url=site["url"],
                        title=f"{company_name} - {site['source']} Jobs",
                        tags=tags,
                        include_filters=["job", "career", "position", "opening"]
                    )
                    
                    # Trigger an initial check
                    self.cd_api.trigger_check(watch_uuid)
                except Exception as e:
                    logger.error(f"Failed to set up monitor for {company_name} on {site['source']}: {str(e)}")
        
        # List all configured watches
        all_watches = self.cd_api.get_all_watches()
        logger.info(f"Total configured watches: {len(all_watches)}")
    
    def check_and_process_changes(self) -> None:
        """
        Check all watches for changes, evaluate significance,
        and send notifications for significant changes.
        """
        watches = self.cd_api.get_all_watches()
        if not watches:
            logger.info("No watches configured. Nothing to check.")
            return
        
        significant_changes_found = False
        email_content = []
        email_content.append("<h1>CDMO Job Posting Changes</h1>")
        email_content.append("<p>The following <strong>significant</strong> changes have been detected:</p>")
        
        for watch in watches:
            watch_uuid = watch.get("uuid")
            watch_title = watch.get("title")
            watch_url = watch.get("url")
            
            if not watch_uuid:
                continue
                
            changes = self.cd_api.get_changes(watch_uuid, limit=5)
            
            if changes:
                # Extract company and source from title
                title_parts = watch_title.split(" - ")
                company = title_parts[0] if len(title_parts) > 0 else "Unknown Company"
                source = title_parts[1].replace(" Jobs", "") if len(title_parts) > 1 else "Unknown Source"
                
                watch_significant_changes = []
                
                for i, change in enumerate(changes):
                    # Skip if this isn't the first change (we need a previous snapshot to compare)
                    if i == len(changes) - 1:
                        continue
                        
                    current_snapshot_id = change.get("uuid")
                    next_change = changes[i+1]
                    previous_snapshot_id = next_change.get("uuid")
                    
                    # Get the snapshot contents
                    current_content = self.cd_api.get_snapshot_content(watch_uuid, current_snapshot_id)
                    previous_content = self.cd_api.get_snapshot_content(watch_uuid, previous_snapshot_id)
                    
                    # Get the diff directly from changedetection.io
                    difference_text = self.cd_api.get_watch_diff(watch_uuid, current_snapshot_id)
                    
                    # Evaluate significance with LLM if available
                    is_significant = True
                    explanation = "Not evaluated"
                    
                    if self.llm:
                        is_significant, explanation = self.llm.evaluate_change_significance(
                            company, source, difference_text
                        )
                    
                    if is_significant:
                        timestamp = datetime.fromtimestamp(change.get("timestamp", 0)).strftime("%Y-%m-%d %H:%M:%S")
                        watch_significant_changes.append({
                            "timestamp": timestamp,
                            "url": watch_url,
                            "explanation": explanation,
                            "difference": difference_text
                        })
                
                # If significant changes found for this watch, add to email
                if watch_significant_changes:
                    significant_changes_found = True
                    email_content.append(f"<h2>{watch_title}</h2>")
                    email_content.append("<ul>")
                    
                    for change_info in watch_significant_changes:
                        email_content.append(f"<li><strong>{change_info['timestamp']}</strong>: <a href='{change_info['url']}'>View job postings</a></li>")
                        email_content.append(f"<li><em>Why this matters:</em> {change_info['explanation']}</li>")
                        # Use email-compatible approach instead of <details>/<summary>
                        email_content.append(f"<li><strong><a href='#changes-{len(email_content)}' style='color:#0066cc;'>View changes</a></strong></li>")
                        email_content.append(f"<li><div id='changes-{len(email_content)}' style='margin:10px 0;padding:10px;background-color:#f8f8f8;border-left:4px solid #ccc;font-family:monospace;white-space:pre-wrap;font-size:12px;'>{change_info['difference']}</div></li>")
                        email_content.append("<li><hr></li>")
                    
                    email_content.append("</ul>")
        
        if significant_changes_found and self.email_notifier:
            html_content = "\n".join(email_content)
            self.email_notifier.send_notification(
                subject="Significant CDMO Job Posting Changes Detected - Sales Opportunity",
                html_content=html_content
            )
            logger.info("Sent notification email for significant changes")
        else:
            logger.info("No significant changes detected or no email notifier configured.")


def create_services(config: Dict[str, Any]) -> Tuple[ChangeDetectionAPI, Optional[OpenRouterLLM], Optional[EmailNotifier], Optional[UndbClient]]:
    """
    Create service instances from configuration
    
    Args:
        config: Configuration dictionary
        
    Returns:
        Tuple of service instances
    """
    # Create ChangeDetectionAPI instance
    cd_api = ChangeDetectionAPI(
        base_url=config["changedetection_url"],
        api_key=config["api_key"]
    )
    
    # Create OpenRouterLLM instance if API key is provided
    llm = None
    if config.get("openrouter_api_key"):
        llm = OpenRouterLLM(
            api_key=config["openrouter_api_key"],
            model=config.get("openrouter_model", "anthropic/claude-3-opus-20240229-v1:0"),
            referer=config["changedetection_url"]
        )
    
    # Create EmailNotifier instance if API key is provided
    email_notifier = None
    if config.get("resend_api_key"):
        email_notifier = EmailNotifier(
            api_key=config["resend_api_key"],
            from_email=config["email_from"],
            to_email=config["email_to"]
        )
    
    # Create UndbClient instance if API key is provided
    undb_client = None
    if config.get("undb_api_key") and config.get("undb_table_id"):
        undb_client = UndbClient(
            base_url=config["undb_url"],
            api_key=config["undb_api_key"],
            table_id=config["undb_table_id"]
        )
    
    return cd_api, llm, email_notifier, undb_client


def run_windmill_job():
    """
    Main function to be executed by Windmill.
    You can set environment variables in Windmill to override the default configuration.
    """
    logger.info("Starting CDMO Job Monitor...")
    
    # Load configuration with environment variable overrides
    config = {
        "changedetection_url": os.environ.get('CHANGEDETECTION_URL', CHANGEDETECTION_URL),
        "api_key": os.environ.get('API_KEY', API_KEY),
        "resend_api_key": os.environ.get('RESEND_API_KEY', RESEND_API_KEY),
        "email_from": os.environ.get('EMAIL_FROM', EMAIL_FROM),
        "email_to": os.environ.get('EMAIL_TO', EMAIL_TO),
        "openrouter_api_key": os.environ.get('OPENROUTER_API_KEY', OPENROUTER_API_KEY),
        "openrouter_model": os.environ.get('OPENROUTER_MODEL', OPENROUTER_MODEL),
        "undb_url": os.environ.get('UNDB_URL', UNDB_URL),
        "undb_api_key": os.environ.get('UNDB_API_KEY', UNDB_API_KEY),
        "undb_table_id": os.environ.get('UNDB_TABLE_ID', UNDB_TABLE_ID)
    }
    
    # Create service instances
    cd_api, llm, email_notifier, undb_client = create_services(config)
    
    # Create monitor instance
    monitor = CDMOJobMonitor(
        changedetection_api=cd_api,
        llm=llm,
        email_notifier=email_notifier
    )
    
    try:
        # First-time setup mode - create watches for all companies
        if os.environ.get('SETUP_MODE', 'false').lower() == 'true':
            logger.info("Running in SETUP mode - creating watches for all companies")
            
            # Get CDMO companies from Undb
            if undb_client:
                companies = undb_client.get_cdmo_companies()
                if companies:
                    monitor.setup_company_watches(companies)
                    logger.info(f"CDMO Job Monitor setup complete with {len(companies)} companies from Undb")
                else:
                    logger.error("Failed to retrieve companies from Undb")
                    raise Exception("No companies retrieved from Undb database")
            else:
                logger.error("Undb client not configured properly")
                raise Exception("Undb client configuration missing or invalid")
                
            return {"status": "success", "message": "Setup complete", "timestamp": datetime.now().isoformat()}
        
        # Regular check mode - check for changes
        else:
            logger.info("Running in CHECK mode - checking for changes")
            monitor.check_and_process_changes()
            logger.info("CDMO Job Monitor check complete")
        
    except Exception as e:
        logger.error(f"Failed to run CDMO Job Monitor: {str(e)}")
        raise

    return {"status": "success", "timestamp": datetime.now().isoformat()}


if __name__ == "__main__":
    # When running directly
    run_windmill_job()