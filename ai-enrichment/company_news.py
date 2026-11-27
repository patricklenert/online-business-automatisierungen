import json
import gzip
import asyncio
import aiohttp
import paramiko
import wmill
from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple
from dataclasses import dataclass
from io import BytesIO
import requests
import time


@dataclass
class Post:
    post_id: str
    company_name: str
    post_text: str
    date_posted: str
    url: str
    hashtags: List[str]
    num_likes: int
    num_comments: int
    user_followers: int
    tagged_companies: List[Dict]
    tagged_people: List[Dict]
    images: List[str]
    relevance_score: Optional[float] = None
    ai_analysis: Optional[str] = None
    outreach_recommendations: Optional[str] = None


class SFTPDownloader:
    def __init__(self, hostname: str, username: str, password: str, port: int = 2022):
        self.hostname = hostname
        self.username = username
        self.password = password
        self.port = port
    
    def get_latest_file_content(self, remote_dir: str = "/linkedin-company-news") -> Tuple[bytes, str]:
        transport = paramiko.Transport((self.hostname, self.port))
        transport.connect(username=self.username, password=self.password)
        sftp = paramiko.SFTPClient.from_transport(transport)
        
        files = sftp.listdir_attr(remote_dir)
        json_files = [f for f in files if f.filename.endswith(('.json', '.json.gz'))]
        latest_file = sorted(json_files, key=lambda x: x.st_mtime, reverse=True)[0]
        
        remote_path = f"{remote_dir}/{latest_file.filename}"
        file_buffer = BytesIO()
        sftp.getfo(remote_path, file_buffer)
        file_buffer.seek(0)
        content = file_buffer.read()
        
        sftp.close()
        transport.close()
        print(f"Downloaded {len(content)} bytes from: {latest_file.filename}")
        return content, latest_file.filename


class NocoDBManager:
    def __init__(self, base_url: str, api_token: str, table_id: str):
        self.base_url = base_url.rstrip('/')
        self.table_id = table_id
        self.headers = {'xc-token': api_token, 'Content-Type': 'application/json'}
        self.existing_post_ids = set()  # Will store existing post_ids
    
    def load_all_records(self):
        """Load all existing post_ids once to avoid repeated API calls"""
        url = f"{self.base_url}/api/v2/tables/{self.table_id}/records"
        response = requests.get(url, headers=self.headers)
        if response.status_code < 400:
            data = response.json()
            self.existing_post_ids = {record.get('post_id') for record in data.get('list', []) if record.get('post_id')}
            print(f"Loaded {len(self.existing_post_ids)} existing post_ids")
    
    def create_record(self, data: Dict) -> bool:
        url = f"{self.base_url}/api/v2/tables/{self.table_id}/records"
        response = requests.post(url, headers=self.headers, json=data)
        return response.status_code < 400
    
    def update_record(self, record_id: str, data: Dict) -> bool:
        url = f"{self.base_url}/api/v2/tables/{self.table_id}/records/{record_id}"
        response = requests.patch(url, headers=self.headers, json=data)
        return response.status_code < 400
    
    def record_exists(self, post_id: str) -> bool:
        return post_id in self.existing_post_ids


class OpenRouterAnalyzer:
    def __init__(self, api_key: str, model: str = "x-ai/grok-3-mini"):
        self.api_key = api_key
        self.model = model
        self.headers = {"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"}
    
    async def analyze_post(self, post: Post) -> Tuple[int, str, str]:
        prompt = f"""As an AI analyst for a recruitment company, analyze this LinkedIn post for business indicators that suggest potential recruitment opportunities:

Company: {post.company_name}
Post: {post.post_text}

Look for indicators such as:
- Business expansion, new facilities, or capacity increases
- New partnerships, contracts, or client acquisitions  
- Regulatory approvals, milestones, or product launches
- Technology investments or equipment purchases
- Leadership changes or organizational restructuring
- Financial performance, funding rounds, or growth metrics
- Industry challenges or market opportunities they're addressing
- Any signs of scaling operations or increased business activity

Provide a relevance score (0-10) where:
- 8-10: Strong growth/expansion indicators, likely hiring needs
- 5-7: Moderate business activity, potential opportunities  
- 2-4: Standard business updates, minimal recruitment relevance
- 0-1: Irrelevant for recruitment purposes

Do not mention Linkedin or the company again, go straight to the point.
Write in easy to understand english, do not use technical jargon.

Return a JSON object with:
1. "relevance_score": <integer>, 
2. "analysis": "<text analyzing business indicators and company momentum>", 
3. "outreach_recommendations": "<specific recommendations for recruitment approach based on the post content. Include a short cold direct message based on the post content to a hiring manager>"""
        
        payload = {
            "model": self.model,
            "messages": [{"role": "user", "content": prompt}],
            "temperature": 0.7,
            "max_tokens": 1000,
            "response_format": {"type": "json_object"}
        }
        
        async with aiohttp.ClientSession() as session:
            async with session.post("https://openrouter.ai/api/v1/chat/completions", headers=self.headers, json=payload) as response:
                if response.status == 200:
                    result = await response.json()
                    content = result['choices'][0]['message']['content']
                    try:
                        data = json.loads(content)
                        return int(data['relevance_score']), data['analysis'], data['outreach_recommendations']
                    except:
                        return 5, content, "Review manually"
                return 5, "Analysis failed", "Manual review required"


def load_config(vertical: str) -> Dict:
    sftp_resource = wmill.get_resource("f/ai-enrichment/sftp")
    if vertical == "cdmo":
        nocodb_resource = wmill.get_resource("f/ai-enrichment/nocodb")
    elif vertical == "tech":
        nocodb_resource = wmill.get_resource("u/patricklenert/nocodb_crm")
    openrouter_resource = wmill.get_resource("f/ai-enrichment/openrouter")
    
    return {
        'sftp': {
            'hostname': sftp_resource['host'],
            'username': sftp_resource['username'],
            'password': sftp_resource['password'],
            'port': int(sftp_resource.get('port', 2022))
        },
        'nocodb': {
            'base_url': nocodb_resource['apiUrl'],
            'api_token': nocodb_resource['xc_token'],
            'table_id': "mnezxoqrww0tkct" if vertical == "cdmo" else "m5ojv9i2mud32bb"
        },
        'openrouter': {
            'api_key': openrouter_resource['api_key'],
            'model': openrouter_resource.get('model', 'google/gemini-2.5-flash-preview-05-20')
        }
    }


def load_json_data(file_content: bytes, filename: str) -> List[Dict]:
    if filename.endswith('.gz'):
        content = gzip.decompress(file_content).decode('utf-8')
    else:
        content = file_content.decode('utf-8')
    
    data = json.loads(content)
    print(f"Loaded {len(data)} posts from {filename}")
    return data


def parse_post(post_data: Dict) -> Post:
    return Post(
        post_id=post_data.get('id', '') or '',
        company_name=post_data.get('user_id', '') or '',
        post_text=post_data.get('post_text', '') or '',
        date_posted=post_data.get('date_posted', '') or '',
        url=post_data.get('url', '') or '',
        hashtags=post_data.get('hashtags', []) or [],
        num_likes=post_data.get('num_likes', 0) or 0,
        num_comments=post_data.get('num_comments', 0) or 0,
        user_followers=post_data.get('user_followers', 0) or 0,
        tagged_companies=post_data.get('tagged_companies', '') or '',
        tagged_people=post_data.get('tagged_people', '') or '',
        images=post_data.get('images', '') or ''
    )


async def process_post(post: Post, nocodb: NocoDBManager, ai_analyzer: OpenRouterAnalyzer) -> bool:
    exists = nocodb.record_exists(post.post_id)
    
    # Skip if record already exists
    if exists:
        print(f"Skipping post {post.post_id} - already exists")
        return True
    
    # Skip posts with no content
    if not post.post_text or post.post_text.strip() == '':
        print(f"Skipping post {post.post_id} - no content")
        return False
    
    relevance_score, analysis, recommendations = await ai_analyzer.analyze_post(post)
    
    record_data = {
        'company': post.company_name or '',
        'content': (post.post_text or '')[:5000],
        'date': post.date_posted or '',
        'score': relevance_score,
        'analysis': analysis or '',
        'recommendations': recommendations or '',
        'url': post.url or '',
        'likes': post.num_likes or 0,
        'comments': post.num_comments or 0,
        'followers': post.user_followers or 0,
        'tagged_companies': post.tagged_companies or '',
        'tagged_people': post.tagged_people or '',
        'images': post.images or '',
        'post_id': post.post_id or '',
    }
    
    success = nocodb.create_record(record_data)
    if success:
        print(f"Created new post {post.post_id} (Score: {relevance_score:.1f})")
    return success


def main(vertical: str):
    print(f"Starting {vertical} News Processing")
    config = load_config(vertical)
    
    # Initialize components
    sftp = SFTPDownloader(**config['sftp'])
    nocodb = NocoDBManager(**config['nocodb'])
    nocodb.load_all_records()  # Load existing records once
    ai_analyzer = OpenRouterAnalyzer(**config['openrouter'])
    
    # Download and process data
    file_content, filename = sftp.get_latest_file_content()
    posts_data = load_json_data(file_content, filename)
    
    processed_count = 0
    failed_count = 0
    
    for post_data in posts_data:
        post = parse_post(post_data)
        success = asyncio.run(process_post(post, nocodb, ai_analyzer))
        if success:
            processed_count += 1
        else:
            failed_count += 1
        time.sleep(1)
    
    print(f"Processing complete: {processed_count} successful, {failed_count} failed")
    return {
        "status": "completed",
        "processed_count": processed_count,
        "failed_count": failed_count,
        "total_posts": len(posts_data),
        "file_processed": filename
    }