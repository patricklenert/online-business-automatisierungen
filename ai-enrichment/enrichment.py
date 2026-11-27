import os
import json
import gzip
import pandas as pd
import paramiko
import boto3
import logging
import io
from botocore.config import Config
from io import BytesIO, StringIO
from dataclasses import dataclass, field
from typing import List, Dict, Optional, Any
from datetime import datetime, timedelta
import re
import wmill
from collections import Counter
from openai import OpenAI

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

"""
LinkedIn Profile Enrichment with OpenAI Batch API

This script processes LinkedIn profiles from CSV files and enriches them using OpenAI's Batch API.
The processing happens in two phases:
1. Batch Submission: All profiles are processed from CSV files, matched with SFTP data, and submitted
   as batches to the OpenAI API. This builds up a queue of batch jobs.
2. Batch Retrieval: The script checks for completed batches, retrieves the results, and 
   applies them to the CSV files.

Usage:
1. First run with mode="batch_submission" to submit all profiles:
   ```
   result = main(mode="batch_submission")
   ```

2. Then run with mode="batch_retrieval" to retrieve and process the results:
   ```
   result = main(mode="batch_retrieval")
   ```

The script keeps track of progress in a tracking file stored in MinIO, so it can resume from
where it left off if interrupted.

Batch API Limits:
- A single batch can include up to 50,000 requests
- Batch input file size limit: 200MB
- Each model has a maximum number of enqueued prompt tokens

Batch Size Configuration:
- Default batch size is set to 25,000 profiles per batch
- For very large datasets (like the current 6 files × 80K profiles), this is efficient
- You can adjust the batch_size parameter if needed based on your specific use case
- The maximum allowed by OpenAI is 50,000 requests per batch

Requirements:
- OpenAI API key with access to the Batch API
- MinIO/S3 storage for CSV files and tracking data
- SFTP access to LinkedIn profile data

Batch API Implementation:
- Profiles are collected and submitted in batches to the OpenAI API
- Each batch creates an input file uploaded to OpenAI
- The script tracks batch status and retrieves results when complete
- Results are used to enrich the original CSV files with AI-generated insights
"""

# Define the system prompt for OpenAI API
system_prompt = """
You are a specialized AI assistant focused on the CDMO (Contract Development and Manufacturing Organization) industry and pharmaceutical manufacturing sector. Your primary role is to analyze LinkedIn profiles of candidates to identify their fit within the CDMO ecosystem.

Key CDMO areas include:
1. Research & Development: Formulation, analytical method development, tech transfer
2. Quality Control & Assurance: GMP compliance, batch testing, validation
3. Manufacturing & Production: Upstream/downstream processing, aseptic operations, fill-finish
4. Regulatory Affairs: Submissions, compliance, auditing
5. Engineering: Process engineering, facility design, equipment qualification
6. Project Management: Cross-functional teams, client management, timeline tracking
7. Business Development: Client acquisition, technical sales, solution design
8. Sales: Technical sales, solution design, key account management, customer success
9. Supply Chain: Material management, logistics, procurement

Important CDMO-specific company tags to consider:
1. "Small Molecule API": Focuses on API production for traditional small molecule drugs
2. "Small Molecule Drug Product": Specializes in small molecule drug formulation and dosage form manufacturing
3. "Sterile, Fill-Finish, Aseptic": Specializes in sterile manufacturing processes, fill-finish operations, and aseptic techniques
4. "Biologics DS": Focuses on biologics drug substance production including cell culture and purification
5. "CGT": Specialized in Cell and Gene Therapy manufacturing processes
6. "Oligo & Peptide": Specializes in oligonucleotide and peptide synthesis and manufacturing
7. "Chinese CDMO": CDMO operation based in China with potentially different regulatory framework
8. "Generic API": Produces active pharmaceutical ingredients for generic medications
9. "Pre-clinical CRO": Contract research organization focused on pre-clinical development
10. "Drug Delivery": Specialized in drug delivery technologies and systems
11. "Packaging CDMO": Focused on pharmaceutical packaging operations
12. "Biotech": Biotechnology company, often with specialized biological product focus

When suggesting roles, closely consider any company tags provided, as they indicate specialized CDMO areas that would be particularly relevant for the candidate.

Focus on CDMO-specific terminology, skills, and experience relevant to companies like Pfizer, Catalent, Lonza, Samsung Biologics, and similar organizations.
"""

def get_minio_client(minio_config):
    """Create and return a MinIO/S3 client."""
    endpoint = minio_config.get("endpoint")
    if not endpoint:
        raise ValueError("MinIO endpoint is missing in the configuration")
    
    # Ensure the endpoint has a proper URL scheme
    if not endpoint.startswith(('http://', 'https://')):
        endpoint = f"https://{endpoint}"
        logging.info(f"Added https:// prefix to MinIO endpoint: {endpoint}")
    
    try:
        client = boto3.client(
            's3',
            endpoint_url=endpoint,
            aws_access_key_id=minio_config.get("access_key"),
            aws_secret_access_key=minio_config.get("secret_key"),
            config=Config(signature_version='s3v4'),
            region_name='us-east-1'  # This can be any region for MinIO
        )
        
        # Test the connection with a simple operation
        client.list_buckets()
        return client
    except Exception as e:
        logging.error(f"Failed to connect to MinIO at {endpoint}: {str(e)}")
        raise ValueError(f"MinIO connection failed: {str(e)}")


def list_csv_files_in_minio(bucket_name, s3_client):
    """List all CSV files in the specified MinIO bucket."""
    try:
        response = s3_client.list_objects_v2(Bucket=bucket_name)
        
        if 'Contents' not in response:
            logging.warning(f"No contents found in bucket: {bucket_name}")
            return []
        
        # Get all CSV files without filtering
        csv_files = [obj['Key'] for obj in response['Contents'] 
                     if obj['Key'].lower().endswith('.csv')]
        
        # Log details for debugging
        logging.info(f"Found {len(csv_files)} CSV files in bucket {bucket_name}")
        
        if csv_files:
            # Log the list of files for clarity
            logging.info(f"All CSV files: {csv_files}")
            
            # Check for reiss pattern in filenames
            reiss_files = [f for f in csv_files if re.search(r'reiss\d+', f.lower())]
            if reiss_files:
                logging.info(f"Found {len(reiss_files)} files with 'reissX' pattern")
        
        return csv_files
    except Exception as e:
        logging.error(f"Error listing CSV files in MinIO bucket {bucket_name}: {e}")
        return []


def read_csv_from_minio(bucket_name, file_key, s3_client):
    """Read a CSV file from MinIO and return it as a pandas DataFrame."""
    try:
        logging.info(f"Reading CSV file {file_key} from MinIO bucket {bucket_name}")
        response = s3_client.get_object(Bucket=bucket_name, Key=file_key)
        csv_content = response['Body'].read()
        
        # Create a BytesIO object and use it to read the CSV into a DataFrame
        csv_buffer = io.BytesIO(csv_content)
        df = pd.read_csv(csv_buffer)
        logging.info(f"Successfully read CSV file with {len(df)} rows")
        return df
    except Exception as e:
        logging.error(f"Error reading CSV file from MinIO: {e}")
        raise

def write_csv_to_minio(df, bucket_name, file_key, s3_client):
    """Write a pandas DataFrame to a CSV file in MinIO."""
    try:
        logging.info(f"Writing DataFrame to CSV file {file_key} in MinIO bucket {bucket_name}")
        
        # Convert DataFrame to CSV in memory
        csv_buffer = io.BytesIO()
        df.to_csv(csv_buffer, index=False)
        csv_buffer.seek(0)
        
        # Upload to MinIO
        s3_client.put_object(
            Bucket=bucket_name,
            Key=file_key,
            Body=csv_buffer.getvalue()
        )
        logging.info(f"Successfully wrote CSV file with {len(df)} rows")
        return True
    except Exception as e:
        logging.error(f"Error writing CSV file to MinIO: {e}")
        return False

def write_tracking_data_to_minio(tracking_data, bucket_name, s3_client):
    """Write tracking data to a text file in MinIO bucket."""
    try:
        tracking_key = "enrichment_tracking.json"
        logging.info(f"Writing tracking data to {tracking_key} in MinIO bucket {bucket_name}")
        
        # Convert tracking data to JSON
        tracking_json = json.dumps(tracking_data, indent=2)
        
        # Upload to MinIO
        s3_client.put_object(
            Bucket=bucket_name,
            Key=tracking_key,
            Body=tracking_json
        )
        logging.info(f"Successfully wrote tracking data")
        return True
    except Exception as e:
        logging.error(f"Error writing tracking data to MinIO: {e}")
        return False

def read_tracking_data_from_minio(bucket_name, s3_client):
    """Read tracking data from MinIO bucket."""
    try:
        tracking_key = "enrichment_tracking.json"
        logging.info(f"Reading tracking data from {tracking_key} in MinIO bucket {bucket_name}")
        
        try:
            response = s3_client.get_object(Bucket=bucket_name, Key=tracking_key)
            tracking_content = response['Body'].read().decode('utf-8')
            tracking_data = json.loads(tracking_content)
            logging.info(f"Successfully read tracking data")
            return tracking_data
        except s3_client.exceptions.NoSuchKey:
            # If tracking file doesn't exist, create a new one
            logging.info("No existing tracking data found, creating new tracking data")
            return {
                "current_csv": None,
                "current_row": 0,
                "total_profiles_processed": 0,
                "start_time": datetime.now().isoformat(),
                "last_update_time": datetime.now().isoformat(),
                "completed_files": [],
                # Batch processing fields
                "mode": "batch_submission",  # Options: batch_submission, batch_retrieval, legacy
                "batches": {},  # Maps batch_id to batch info
                "pending_batches": [],  # List of batch_ids waiting for completion
                "completed_batches": [],  # List of batch_ids that have been completed
                "current_batch_size": 0,  # Current size of the batch being built
                "input_file_ids": [],  # List of uploaded input file IDs
                "output_file_ids": [],  # List of completed output file IDs
                "batch_csv_indices": {},  # Maps batch_id to list of CSV row indices
                "files_submitted": []  # List of files that have been fully submitted as batches
            }
    except Exception as e:
        logging.error(f"Error reading tracking data from MinIO: {e}")
        # Return empty tracking data if error
        return {
            "current_csv": None,
            "current_row": 0,
            "total_profiles_processed": 0,
            "start_time": datetime.now().isoformat(),
            "last_update_time": datetime.now().isoformat(),
            "completed_files": [],
            # Batch processing fields
            "mode": "batch_submission",
            "batches": {},
            "pending_batches": [],
            "completed_batches": [],
            "current_batch_size": 0,
            "input_file_ids": [],
            "output_file_ids": [],
            "batch_csv_indices": {},
            "files_submitted": []
        }

def should_continue_processing(start_time):
    """Check if processing should continue based on 2-hour time limit."""
    current_time = datetime.now()
    time_limit = timedelta(hours=2)
    elapsed_time = current_time - start_time
    
    if elapsed_time >= time_limit:
        logging.info(f"Time limit of 2 hours reached. Elapsed time: {elapsed_time}")
        return False
    
    # Log remaining time
    remaining_time = time_limit - elapsed_time
    logging.info(f"Continuing processing. Remaining time: {remaining_time}")
    return True

@dataclass
class CompanyInfo:
    name: Optional[str] = None
    company_id: Optional[str] = None
    title: Optional[str] = None
    url: Optional[str] = None
    company_logo_url: Optional[str] = None

@dataclass
class ExperiencePosition:
    subtitle: Optional[str] = None
    meta: Optional[str] = None
    duration: Optional[str] = None
    start_date: Optional[str] = None
    end_date: Optional[str] = None
    duration_short: Optional[str] = None
    title: Optional[str] = None
    description_html: Optional[str] = None

@dataclass
class Experience:
    title: Optional[str] = None
    location: Optional[str] = None
    description_html: Optional[str] = None
    duration: Optional[str] = None
    start_date: Optional[str] = None
    end_date: Optional[str] = None
    duration_short: Optional[str] = None
    company: Optional[str] = None
    company_id: Optional[str] = None
    url: Optional[str] = None
    company_logo_url: Optional[str] = None
    positions: List[ExperiencePosition] = field(default_factory=list)
    
    def get_duration_months(self) -> Optional[int]:
        """Calculate duration in months from duration_short string"""
        if not self.duration_short:
            return None
        
        try:
            years_match = re.search(r'(\d+)\s+year', self.duration_short)
            months_match = re.search(r'(\d+)\s+month', self.duration_short)
            
            total_months = 0
            if years_match:
                total_months += int(years_match.group(1)) * 12
            if months_match:
                total_months += int(months_match.group(1))
                
            return total_months if total_months > 0 else None
        except Exception as e:
            print(f"Error parsing duration_short '{self.duration_short}': {str(e)}")
            return None

@dataclass
class Education:
    title: Optional[str] = None
    degree: Optional[str] = None
    field: Optional[str] = None
    url: Optional[str] = None
    start_year: Optional[str] = None
    end_year: Optional[str] = None
    description: Optional[str] = None
    description_html: Optional[str] = None
    institute_logo_url: Optional[str] = None

@dataclass
class LinkedInProfile:
    id: Optional[str] = None
    name: Optional[str] = None
    city: Optional[str] = None
    country_code: Optional[str] = None
    position: Optional[str] = None
    about: Optional[str] = None
    location: Optional[str] = None
    input_url: Optional[str] = None
    linkedin_id: Optional[str] = None
    linkedin_num_id: Optional[str] = None
    banner_image: Optional[str] = None
    avatar: Optional[str] = None
    followers: Optional[int] = None
    connections: Optional[int] = None
    current_company_name: Optional[str] = None
    current_company_company_id: Optional[str] = None
    current_company: Optional[CompanyInfo] = None
    experience: List[Experience] = field(default_factory=list)
    education: List[Education] = field(default_factory=list)
    educations_details: Optional[str] = None
    honors_and_awards: Optional[str] = None
    default_avatar: Optional[bool] = None
    memorialized_account: Optional[bool] = None
    timestamp: Optional[str] = None
    warning: Optional[str] = None
    warning_code: Optional[str] = None
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'LinkedInProfile':
        # Helper function to safely convert to integer
        def safe_int(value):
            if value is None:
                return None
            try:
                return int(value)
            except (TypeError, ValueError):
                return None
        
        profile = cls(
            id=data.get('id'),
            name=data.get('name'),
            city=data.get('city'),
            country_code=data.get('country_code'),
            position=data.get('position'),
            about=data.get('about'),
            location=data.get('location'),
            input_url=data.get('input_url'),
            linkedin_id=data.get('linkedin_id'),
            linkedin_num_id=data.get('linkedin_num_id'),
            banner_image=data.get('banner_image'),
            avatar=data.get('avatar'),
            followers=safe_int(data.get('followers')),
            connections=safe_int(data.get('connections')),
            current_company_name=data.get('current_company_name'),
            current_company_company_id=data.get('current_company_company_id'),
            educations_details=data.get('educations_details'),
            honors_and_awards=data.get('honors_and_awards'),
            default_avatar=data.get('default_avatar'),
            memorialized_account=data.get('memorialized_account'),
            timestamp=data.get('timestamp'),
            warning=data.get('warning'),
            warning_code=data.get('warning_code')
        )
        
        # Parse current company
        if 'current_company' in data and data['current_company']:
            profile.current_company = CompanyInfo(
                name=data['current_company'].get('name'),
                company_id=data['current_company'].get('company_id'),
                title=data['current_company'].get('title'),
                url=data['current_company'].get('url'),
                company_logo_url=data['current_company'].get('company_logo_url')
            )
        
        # Parse experiences
        if 'experience' in data and data['experience']:
            for exp_data in data['experience']:
                positions = []
                if 'positions' in exp_data and exp_data['positions']:
                    for pos_data in exp_data['positions']:
                        positions.append(ExperiencePosition(
                            subtitle=pos_data.get('subtitle'),
                            meta=pos_data.get('meta'),
                            duration=pos_data.get('duration'),
                            start_date=pos_data.get('start_date'),
                            end_date=pos_data.get('end_date'),
                            duration_short=pos_data.get('duration_short'),
                            title=pos_data.get('title'),
                            description_html=pos_data.get('description_html')
                        ))
                
                profile.experience.append(Experience(
                    title=exp_data.get('title'),
                    location=exp_data.get('location'),
                    description_html=exp_data.get('description_html'),
                    duration=exp_data.get('duration'),
                    start_date=exp_data.get('start_date'),
                    end_date=exp_data.get('end_date'),
                    duration_short=exp_data.get('duration_short'),
                    company=exp_data.get('company'),
                    company_id=exp_data.get('company_id'),
                    url=exp_data.get('url'),
                    company_logo_url=exp_data.get('company_logo_url'),
                    positions=positions
                ))
        
        # Parse education
        if 'education' in data and data['education']:
            for edu_data in data['education']:
                profile.education.append(Education(
                    title=edu_data.get('title'),
                    degree=edu_data.get('degree'),
                    field=edu_data.get('field'),
                    url=edu_data.get('url'),
                    start_year=edu_data.get('start_year'),
                    end_year=edu_data.get('end_year'),
                    description=edu_data.get('description'),
                    description_html=edu_data.get('description_html'),
                    institute_logo_url=edu_data.get('institute_logo_url')
                ))
        
        return profile

    def calculate_average_tenure(self) -> Optional[float]:
        """Calculate average tenure in months across all positions"""
        tenures = [exp.get_duration_months() for exp in self.experience if exp.get_duration_months()]
        if not tenures:
            return None
        return round(sum(tenures) / len(tenures), 1)
    
    def calculate_tenure_stability(self) -> Optional[str]:
        """Categorize tenure stability based on job durations"""
        tenures = [exp.get_duration_months() for exp in self.experience if exp.get_duration_months()]
        if not tenures or len(tenures) < 2:
            return None
            
        avg_tenure = sum(tenures) / len(tenures)
        
        if avg_tenure >= 36:  # 3+ years average
            return "High"
        elif avg_tenure >= 18:  # 1.5+ years average
            return "Medium"
        else:
            return "Low"
    
    def extract_skills_from_about(self) -> List[str]:
        """Extract potential skills from about section using CDMO-relevant keyword matching"""
        if not self.about:
            return []

        cdmo_skill_keywords = [
            # Wissenschaftlich / technisch
            "gmp", "glp", "gcp", "method development", "analytical testing",
            "formulation", "bioprocessing", "upstream", "downstream", "cell culture", 
            "protein purification", "assay development", "stability testing", "microbiology", 
            "process development", "tech transfer", "scale-up", "validation", "equipment qualification",

            # Qualität und Regulatory
            "quality control", "quality assurance", "regulatory affairs", "batch record review", 
            "change control", "deviation management", "audits", "compliance", "documentation",
            "sop writing", "training compliance", "data integrity",

            # Produktion & Technik
            "manufacturing operations", "cleanroom", "fill-finish", "aseptic techniques", 
            "equipment maintenance", "automation", "mes", "lims", "erp", "process engineering",

            # Klinisch / medizinisch
            "clinical trials", "clinical research", "pharmacovigilance", "medical writing",

            # Sales & Commercial
            "business development", "key account management", "client relationship", 
            "technical sales", "solution selling", "contract negotiation", "rfp management", 
            "proposal development", "crm", "sales strategy", "pipeline management", 
            "market analysis", "commercial operations", "pricing strategy",

            # Business & Management
            "project management", "cross-functional collaboration", "client communication", 
            "outsourcing", "cdmo partnerships", "supply chain management", "kpi tracking",

            # Soft Skills
            "troubleshooting", "root cause analysis", "continuous improvement", 
            "risk assessment", "standardization", "documentation", "scheduling"
        ]

        skills = []
        about_lower = self.about.lower()

        for skill in cdmo_skill_keywords:
            if skill in about_lower:
                skills.append(skill)

        return skills
    
    def extract_industry_info(self) -> Dict[str, Any]:
        """Extract industry information from experience and current role"""
        industries = []
        companies = []
        titles = []
        
        # Extract from current position
        if self.position:
            titles.append(self.position)
        
        # Extract from current company
        if self.current_company and self.current_company.name:
            companies.append(self.current_company.name)
        
        # Extract from experience
        for exp in self.experience:
            if exp.company:
                companies.append(exp.company)
            if exp.title:
                titles.append(exp.title)
        
        # Get top company and title
        common_companies = Counter(companies).most_common(1)
        common_titles = Counter(titles).most_common(3)
        
        top_company = common_companies[0][0] if common_companies else None
        top_titles = [title[0] for title in common_titles]
        
        # Infer industry from titles and companies
        industry_keywords = {
            "research_and_development": [
                "r&d", "research", "drug discovery", "formulation", "preclinical", 
                "development scientist", "product development", "method development", "analytical development"
            ],
            "quality_control_and_assurance": [
                "qc", "qa", "quality control", "quality assurance", "gmp", 
                "glp", "validation", "compliance", "auditor", "batch record", "deviation", "change control"
            ],
            "manufacturing_and_production": [
                "manufacturing", "production", "process technician", "bioprocess", 
                "upstream", "downstream", "fill and finish", "aseptic", "cleanroom", "tech transfer", 
                "scale-up", "operations"
            ],
            "regulatory_affairs": [
                "regulatory", "regulatory affairs", "fda", "ema", "submissions", "dossier", 
                "compliance", "ich guidelines", "ctd"
            ],
            "clinical_operations": [
                "clinical", "clinical trials", "clinical research", "cra", "clinical project manager", 
                "pharmacovigilance", "safety reporting", "medical writing"
            ],
            "supply_chain_and_logistics": [
                "supply chain", "logistics", "procurement", "inventory", 
                "materials management", "planning", "distribution", "cold chain"
            ],
            "engineering_and_maintenance": [
                "engineering", "maintenance", "utilities", "equipment", "automation", 
                "calibration", "process engineer", "validation engineer", "facility"
            ],
            "business_and_project_management": [
                "project manager", "program manager", "business development", 
                "key account", "portfolio manager", "strategy", "client relations", "outsourcing"
            ],
            "marketing_and_sales": [
                "marketing", "sales", "account manager", "technical sales", 
                "market intelligence", "branding", "commercial operations"
            ],
            "it_and_digital": [
                "it", "digital", "lims", "mes", "erp", "data integrity", 
                "csv", "computer system validation", "software", "infrastructure"
            ],
            "human_resources_and_admin": [
                "human resources", "hr", "talent acquisition", "recruiter", 
                "training", "learning and development", "people operations", "admin"
            ],
            "finance_and_legal": [
                "finance", "controller", "accounting", "budget", 
                "financial planning", "legal", "contracts", "compliance officer"
            ]
        }
        
        identified_industries = set()
        
        # Check all text sources for industry keywords
        all_text = " ".join([
            self.position or "", 
            self.about or "", 
            " ".join(companies), 
            " ".join(titles)
        ]).lower()
        
        for industry, keywords in industry_keywords.items():
            for keyword in keywords:
                if keyword.lower() in all_text:
                    identified_industries.add(industry)
                    break
        
        return {
            "inferred_industries": list(identified_industries),
            "primary_industry": list(identified_industries)[0] if identified_industries else None,
            "top_company": top_company,
            "top_titles": top_titles
        }
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert profile to dictionary for CSV enrichment with additional insights"""
        # Calculate derived fields
        avg_tenure = self.calculate_average_tenure()
        tenure_stability = self.calculate_tenure_stability()
        skills_from_about = self.extract_skills_from_about()
        industry_info = self.extract_industry_info()
        
        # Count total years of experience
        total_experience_months = sum(exp.get_duration_months() or 0 for exp in self.experience)
        years_of_experience = round(total_experience_months / 12, 1) if total_experience_months else None
        
        # Extract education level
        highest_degree = None
        degree_priority = {"doctorate": 5, "phd": 5, "master": 4, "mba": 4, "bachelor": 3, "associate": 2, "certification": 1}
        
        for edu in self.education:
            if edu.degree:
                degree_lower = edu.degree.lower()
                for degree_type, priority in degree_priority.items():
                    if degree_type in degree_lower:
                        if highest_degree is None or priority > degree_priority.get(highest_degree.lower(), 0):
                            highest_degree = edu.degree
        
        # Build final dictionary with essential and derived fields
        return {
            # Essential fields
            'position': self.position,
            'about': self.about,
            'location': self.location or self.city,
            'country_code': self.country_code,
            'current_company': self.current_company.name if self.current_company else None,
            'current_title': self.current_company.title if self.current_company else None,
            
            # Derived insights fields
            'years_of_experience': years_of_experience,
            'avg_tenure_months': avg_tenure,
            'tenure_stability': tenure_stability,
            'extracted_skills': ', '.join(skills_from_about) if skills_from_about else None,
            'primary_industry': industry_info.get('primary_industry'),
            'industries': ', '.join(industry_info.get('inferred_industries', [])) if industry_info.get('inferred_industries') else None,
            'top_company': industry_info.get('top_company'),
            # 'top_titles': ', '.join(industry_info.get('top_titles', [])) if industry_info.get('top_titles') else None,
            'highest_education': highest_degree,
            'education_institutions': ', '.join([edu.title for edu in self.education if edu.title]),
            
            # Original fields for reference
            'connections': self.connections
        }


class BrightDataSFTPProcessor:
    def __init__(self, hostname, port, username, password):
        self.hostname = hostname
        self.port = port
        self.username = username
        self.password = password
        self.ssh_client = None
        self.sftp_client = None
    
    def connect(self):
        """Establish connection to SFTP server"""
        try:
            print(f"Connecting to {self.hostname} on port {self.port}")
            print(f"Using username: {self.username}")
            print(f"Password length: {len(self.password) if self.password else 0}")
            
            self.ssh_client = paramiko.SSHClient()
            self.ssh_client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
            
            # Set up logging for paramiko for more detailed information
            import logging
            paramiko_logger = logging.getLogger("paramiko")
            paramiko_logger.setLevel(logging.DEBUG)
            handler = logging.StreamHandler()
            handler.setLevel(logging.DEBUG)
            paramiko_logger.addHandler(handler)
            
            self.ssh_client.connect(
                hostname=self.hostname,
                port=self.port,
                username=self.username,
                password=self.password,
                allow_agent=False,
                look_for_keys=False
            )
            self.sftp_client = self.ssh_client.open_sftp()
            print(f"Successfully connected to {self.hostname}")
            return True
        except Exception as e:
            print(f"Failed to connect to SFTP server: {str(e)}")
            if hasattr(e, 'args') and len(e.args) > 0:
                print(f"Detailed error: {e.args}")
            return False
    
    def disconnect(self):
        """Close SFTP and SSH connections"""
        if self.sftp_client:
            self.sftp_client.close()
        if self.ssh_client:
            self.ssh_client.close()
        print("Disconnected from SFTP server")
    
    def list_files(self, path='.', filter_pattern=None):
        """
        List files in the specified directory with optional filtering
        
        Args:
            path: Directory path on SFTP server
            filter_pattern: String pattern to filter files (case-insensitive)
        """
        if not self.sftp_client:
            print("SFTP connection not established")
            return []
        
        try:
            files = self.sftp_client.listdir(path)
            json_gz_files = [f for f in files if f.endswith('.json.gz')]
            
            print(f"Found {len(json_gz_files)} total .json.gz files on SFTP server")
            
            # Apply filter if provided
            if filter_pattern:
                filter_pattern = filter_pattern.lower()
                
                # Log sample of files for debugging
                sample_files = json_gz_files[:5] if len(json_gz_files) > 5 else json_gz_files
                print(f"Sample SFTP files before filtering: {sample_files}")
                
                # For "reissX" patterns, match the exact CSV filename format
                if re.match(r'reiss\d+', filter_pattern):
                    # Format the pattern to match the expected SFTP filename format
                    # Example: if filter_pattern is "reiss1", we want to match "_Reiss1.csv_"
                    csv_pattern = f"_{filter_pattern}.csv_".lower()
                    matched_files = []
                    
                    print(f"Looking for pattern '{csv_pattern}' in .json.gz files")
                    
                    for file in json_gz_files:
                        if csv_pattern in file.lower():
                            matched_files.append(file)
                            
                    json_gz_files = matched_files
                    
                    # Log the exact matches for debugging
                    print(f"Found {len(json_gz_files)} .json.gz files matching exact CSV pattern '{csv_pattern}'")
                    if json_gz_files:
                        print(f"Matched files: {json_gz_files[:5] if len(json_gz_files) > 5 else json_gz_files}")
                else:
                    # Standard substring matching for other patterns
                    json_gz_files = [f for f in json_gz_files if filter_pattern in f.lower()]
                    print(f"Found {len(json_gz_files)} .json.gz files matching general pattern '{filter_pattern}'")
            else:
                print(f"No filter pattern provided. Returning all {len(json_gz_files)} .json.gz files")
            
            return json_gz_files
        except Exception as e:
            print(f"Error listing files: {str(e)}")
            return []
    
    def process_file(self, remote_path):
        """Process a single .json.gz file and return LinkedIn profiles"""
        if not self.sftp_client:
            print("SFTP connection not established")
            return []
        
        try:
            # Read file from SFTP server
            file_obj = BytesIO()
            self.sftp_client.getfo(remote_path, file_obj)
            file_obj.seek(0)
            
            # Decompress and load JSON
            with gzip.GzipFile(fileobj=file_obj) as gz_file:
                content = gz_file.read().decode('utf-8')
                profiles_data = json.loads(content)
                
                # Convert to LinkedInProfile objects
                profiles = []
                error_count = 0
                for profile_data in profiles_data:
                    try:
                        if profile_data and 'warning_code' in profile_data and profile_data['warning_code'] == 'dead_page':
                            # Skip dead pages
                            continue
                        
                        # Remove unnecessary fields
                        if 'people_also_viewed' in profile_data:
                            del profile_data['people_also_viewed']
                        if 'activity' in profile_data:
                            del profile_data['activity']
                        if 'similar_profiles' in profile_data:
                            del profile_data['similar_profiles']
                            
                        profile = LinkedInProfile.from_dict(profile_data)
                        profiles.append(profile)
                    except Exception as e:
                        error_count += 1
                        print(f"Error processing profile: {str(e)}")
                        if error_count <= 3:  # Only print the first few errors to avoid log flooding
                            print(f"Profile data that caused error: {json.dumps(profile_data)[:500]}...")
                
                print(f"Processed {len(profiles)} valid profiles from {remote_path} ({error_count} errors)")
                return profiles
        except Exception as e:
            print(f"Error processing file {remote_path}: {str(e)}")
            return []


def submit_batch_to_openai(profiles_batch: List[Dict[str, Any]], api_key: str) -> Dict[str, Any]:
    """
    Submit a batch of profiles to the OpenAI Batch API for processing.
    
    Args:
        profiles_batch: List of dictionaries containing profile data
        api_key: OpenAI API key
        
    Returns:
        Dictionary with batch information including batch_id, status, etc.
    """
    try:
        # Initialize OpenAI client
        client = OpenAI(api_key=api_key)
        
        # Prepare batch data for the API - create a JSONL file
        batch_requests = []
        for profile_data in profiles_batch:
            relevant_fields = {
                "current_position": profile_data.get("position"),
                "summary": profile_data.get("Summary"),
                "about": profile_data.get("about"),
                "current_company": profile_data.get("current_company"),
                "years_of_experience": profile_data.get("years_of_experience"),
                "avg_tenure_months": profile_data.get("avg_tenure_months"),
                "extracted_skills": profile_data.get("extracted_skills"),
                "highest_education": profile_data.get("highest_education"),
                "company_tags": profile_data.get("company_tags"),
            }
            user_prompt = f"""
            Based on the following LinkedIn profile information, provide an analysis of this candidate's professional profile:
            
            {json.dumps(relevant_fields, indent=2)}

            ---------------
            
            Return a JSON response with these three fields:
            1. "summary": A concise summary of what job position this candidate would be ideal for. Be specific about roles that would be a good fit based on their experience (more junior or more senior), skills, and background. Focus on specific role types, manufacturing specialties, and any company tags provided. Keep your response coherent without bullet points and write 6 sentences in total. Start your summary with "Ideal for ..." and make definitive statements only. NEVER include phrases like "further information would be needed" or "more details would be helpful" - if information is limited, still provide a confident assessment based on what is available.

            2. "extracted_skills": A comma-separated list of 3-5 key professional skills this person likely has based on their profile.

            3. "primary_industry": 1-2 primary functional areas this person works in or is best suited for.
            
            Example response format:
            {{
                "summary": "Ideal for Senior Process Development Scientist roles in a sterile CDMO, particularly in developing upstream cell culture processes for biologics manufacturing. Could excel in technical leadership positions focused on process optimization and scale-up activities ...",
                "extracted_skills": "GMP compliance, tech transfer, cell culture optimization, process scale-up, technical writing",
                "primary_industry": "research and development, manufacturing operations"
            }}
            
            Pay special attention to any company_tags provided, as these indicate specific CDMO specializations that would be most relevant for this candidate's job fit.
            
            When information is limited:
            - DO NOT mention the lack of information in your summary
            - Make reasonable assumptions based on job titles and company names
            - Provide a concise, decisive assessment with available data
            
            Return ONLY the JSON response with these three fields, no other text.
            """
            
            # Create a single request entry in the batch
            batch_request = {
                "custom_id": f"profile-{hash(str(relevant_fields))}",
                "method": "POST",
                "url": "/v1/chat/completions",
                "body": {
                    "model": "gpt-4o-mini",
                    "messages": [
                        {"role": "system", "content": system_prompt},
                        {"role": "user", "content": user_prompt}
                    ],
                    "max_tokens": 400
                }
            }
            batch_requests.append(json.dumps(batch_request))
        
        # Create a temporary file to store the JSONL data
        temp_file_path = "batch_requests.jsonl"
        with open(temp_file_path, "w") as f:
            for request in batch_requests:
                f.write(f"{request}\n")
        
        # Upload the file to OpenAI
        with open(temp_file_path, "rb") as f:
            batch_input_file = client.files.create(
                file=f,
                purpose="batch"
            )
        
        # Create the batch job
        batch = client.batches.create(
            input_file_id=batch_input_file.id,
            endpoint="/v1/chat/completions",
            completion_window="24h",
            metadata={
                "description": f"LinkedIn profile analysis batch with {len(profiles_batch)} profiles",
                "timestamp": datetime.now().isoformat()
            }
        )
        
        # Clean up the temporary file
        if os.path.exists(temp_file_path):
            os.remove(temp_file_path)
        
        # Create a batch info dictionary with additional metadata
        batch_info = {
            "id": batch.id,
            "status": batch.status,
            "input_file_id": batch_input_file.id,
            "profiles_count": len(profiles_batch),
            "submission_time": datetime.now().isoformat(),
            "processed": False,
            "custom_ids": [json.loads(req)["custom_id"] for req in batch_requests]
        }
        
        logging.info(f"Successfully submitted batch: {batch.id} with {len(profiles_batch)} profiles")
        return batch_info

    except Exception as e:
        error_msg = f"Error submitting batch to OpenAI: {str(e)}"
        logging.error(error_msg)
        raise ValueError(error_msg)


def check_batch_status(batch_id: str, api_key: str, tracking_data: Dict[str, Any] = None) -> Dict[str, Any]:
    """
    Check the status of a batch submitted to the OpenAI Batch API.
    
    Args:
        batch_id: The ID of the batch to check
        api_key: OpenAI API key
        tracking_data: Optional tracking data to update with output file IDs
        
    Returns:
        Dictionary with batch status information
    """
    try:
        # Initialize OpenAI client
        client = OpenAI(api_key=api_key)
        
        # Retrieve the batch
        batch = client.batches.retrieve(batch_id)
        
        # Create a status dictionary
        status_info = {
            "id": batch.id,
            "status": batch.status,
            "created_at": datetime.fromtimestamp(batch.created_at).isoformat() if batch.created_at else None,
            "in_progress_at": datetime.fromtimestamp(batch.in_progress_at).isoformat() if batch.in_progress_at else None,
            "completed_at": datetime.fromtimestamp(batch.completed_at).isoformat() if batch.completed_at else None,
            "error_file_id": batch.error_file_id,
            "output_file_id": batch.output_file_id,
            "request_counts": batch.request_counts
        }
        
        # If tracking data is provided and batch is completed with an output file
        if tracking_data and batch.status == "completed" and batch.output_file_id:
            # Update the batch info with output file ID
            if batch_id in tracking_data["batches"]:
                tracking_data["batches"][batch_id]["output_file_id"] = batch.output_file_id
                tracking_data["batches"][batch_id]["status"] = batch.status
                
            # Add output file ID to the list of output files if not already there
            if batch.output_file_id not in tracking_data.get("output_file_ids", []):
                if "output_file_ids" not in tracking_data:
                    tracking_data["output_file_ids"] = []
                tracking_data["output_file_ids"].append(batch.output_file_id)
                logging.info(f"Added output file ID {batch.output_file_id} for batch {batch_id} to tracking data")
        
        logging.info(f"Batch {batch_id} status: {batch.status}, "
                     f"completed: {batch.request_counts.completed}/{batch.request_counts.total}")
        
        return status_info

    except Exception as e:
        error_msg = f"Error checking batch status: {str(e)}"
        logging.error(error_msg)
        raise ValueError(error_msg)


def save_batch_results_to_minio(batch_id: str, output_file_id: str, api_key: str, bucket_name: str, s3_client) -> bool:
    """
    Save batch results from OpenAI to MinIO in gzip format.
    
    Args:
        batch_id: The ID of the completed batch
        output_file_id: The ID of the output file from OpenAI
        api_key: OpenAI API key
        bucket_name: The name of the MinIO bucket to save to
        s3_client: The MinIO/S3 client
        
    Returns:
        True if successful, False otherwise
    """
    try:
        # Initialize OpenAI client
        client = OpenAI(api_key=api_key)
        
        # Retrieve the output file
        file_response = client.files.content(output_file_id)
        results_jsonl = file_response.text
        
        # Compress the content with gzip
        compressed_data = gzip.compress(results_jsonl.encode('utf-8'))
        
        # Define the storage path
        storage_path = f"batch-results/{batch_id}.jsonl.gz"
        
        # Upload to MinIO
        s3_client.put_object(
            Bucket=bucket_name,
            Key=storage_path,
            Body=compressed_data
        )
        
        logging.info(f"Saved gzipped batch results for batch {batch_id} to MinIO bucket {bucket_name} at {storage_path}")
        return True
    
    except Exception as e:
        logging.error(f"Error saving batch results to MinIO: {str(e)}")
        return False


def retrieve_batch_results(batch_id: str, api_key: str, tracking_data: Dict[str, Any] = None) -> List[Dict[str, Any]]:
    """
    Retrieve the results of a completed batch from the OpenAI Batch API.
    
    Args:
        batch_id: The ID of the completed batch
        api_key: OpenAI API key
        tracking_data: Optional tracking data to update with output file information
        
    Returns:
        List of dictionaries containing the processed results
    """
    try:
        # Initialize OpenAI client
        client = OpenAI(api_key=api_key)
        
        # First check if the batch is completed
        batch = client.batches.retrieve(batch_id)
        
        if batch.status != "completed":
            raise ValueError(f"Cannot retrieve results for batch {batch_id} with status {batch.status}")
        
        if not batch.output_file_id:
            raise ValueError(f"No output file available for batch {batch_id}")
        
        # Track the output file ID in tracking data if provided
        if tracking_data and batch.output_file_id:
            # Update the batch info with output file ID
            if batch_id in tracking_data.get("batches", {}):
                tracking_data["batches"][batch_id]["output_file_id"] = batch.output_file_id
                
            # Add output file ID to the list of output files if not already there
            if "output_file_ids" not in tracking_data:
                tracking_data["output_file_ids"] = []
                
            if batch.output_file_id not in tracking_data["output_file_ids"]:
                tracking_data["output_file_ids"].append(batch.output_file_id)
                logging.info(f"Added output file ID {batch.output_file_id} for batch {batch_id} to tracking data")
        
        # Log the output file ID for reference
        logging.info(f"Retrieving results from output file: {batch.output_file_id} for batch {batch_id}")
        
        # Retrieve the output file
        file_response = client.files.content(batch.output_file_id)
        results_jsonl = file_response.text
        
        # Parse the JSONL file
        processed_results = []
        for line in results_jsonl.strip().split('\n'):
            result_data = json.loads(line)
            
            # Check if there was an error
            if result_data.get("error"):
                logging.error(f"Error in batch result: {result_data['error']}")
                processed_results.append({
                    "summary": f"Error: {result_data['error']}",
                    "extracted_skills": "",
                    "primary_industry": ""
                })
                continue
            
            # Extract the assistant's message content
            try:
                response_body = result_data.get("response", {}).get("body", {})
                message_content = response_body.get("choices", [])[0].get("message", {}).get("content", "{}")
                
                # Parse the JSON content
                content = json.loads(message_content)
                processed_results.append({
                    "summary": content.get("summary", ""),
                    "extracted_skills": content.get("extracted_skills", ""),
                    "primary_industry": content.get("primary_industry", "")
                })
            except (json.JSONDecodeError, IndexError, KeyError) as e:
                logging.error(f"Error parsing result: {str(e)}")
                processed_results.append({
                    "summary": "Error parsing result",
                    "extracted_skills": "",
                    "primary_industry": ""
                })
        
        logging.info(f"Retrieved {len(processed_results)} results from batch {batch_id}")
        return processed_results
    
    except Exception as e:
        error_msg = f"Error retrieving batch results: {str(e)}"
        logging.error(error_msg)
        raise ValueError(error_msg)


def generate_job_position_summary_batch(profiles_batch: List[Dict[str, Any]], api_key: str) -> List[Dict[str, Any]]:
    """
    Generate job position summaries for a batch of candidates - this is a compatibility function
    that works synchronously for immediate results (for small batches or testing).
    
    Args:
        profiles_batch: List of dictionaries containing profile data
        api_key: OpenAI API key
        
    Returns:
        A list of dictionaries containing summary, extracted_skills, and primary_industry for each profile
    """
    try:
        # Initialize OpenAI client
        client = OpenAI(api_key=api_key)
        
        # Process each request individually and collect results
        results = []
        for profile_data in profiles_batch:
            try:
                relevant_fields = {
                    "current_position": profile_data.get("position"),
                    "summary": profile_data.get("Summary"),
                    "about": profile_data.get("about"),
                    "current_company": profile_data.get("current_company"),
                    "years_of_experience": profile_data.get("years_of_experience"),
                    "avg_tenure_months": profile_data.get("avg_tenure_months"),
                    "extracted_skills": profile_data.get("extracted_skills"),
                    "highest_education": profile_data.get("highest_education"),
                    "company_tags": profile_data.get("company_tags"),
                }
                user_prompt = f"""
                Based on the following LinkedIn profile information, provide an analysis of this candidate's professional profile:
                
                {json.dumps(relevant_fields, indent=2)}

                ---------------
                
                Return a JSON response with these three fields:
                1. "summary": A concise summary of what job position this candidate would be ideal for. Be specific about roles that would be a good fit based on their experience (more junior or more senior), skills, and background. Focus on specific role types, manufacturing specialties, and any company tags provided. Keep your response coherent without bullet points and write 6 sentences in total. Start your summary with "Ideal for ..." and make definitive statements only. NEVER include phrases like "further information would be needed" or "more details would be helpful" - if information is limited, still provide a confident assessment based on what is available.

                2. "extracted_skills": A comma-separated list of 3-5 key professional skills this person likely has based on their profile.

                3. "primary_industry": 1-2 primary functional areas this person works in or is best suited for.
                
                Example response format:
                {{
                    "summary": "Ideal for Senior Process Development Scientist roles in a sterile CDMO, particularly in developing upstream cell culture processes for biologics manufacturing. Could excel in technical leadership positions focused on process optimization and scale-up activities ...",
                    "extracted_skills": "GMP compliance, tech transfer, cell culture optimization, process scale-up, technical writing",
                    "primary_industry": "research and development, manufacturing operations"
                }}
                
                Pay special attention to any company_tags provided, as these indicate specific CDMO specializations that would be most relevant for this candidate's job fit.
                
                When information is limited:
                - DO NOT mention the lack of information in your summary
                - Make reasonable assumptions based on job titles and company names
                - Provide a concise, decisive assessment with available data
                
                Return ONLY the JSON response with these three fields, no other text.
                """
                
                # Call the Chat Completions API directly
                response = client.chat.completions.create(
                    model="gpt-4o-mini",
                    messages=[
                        {"role": "system", "content": system_prompt},
                        {"role": "user", "content": user_prompt}
                    ],
                    max_tokens=500,
                    response_format={"type": "json_object"}
                )
                
                # Extract the content
                content = response.choices[0].message.content
                
                # Parse JSON content
                try:
                    parsed_content = json.loads(content)
                    results.append(parsed_content)
                except json.JSONDecodeError:
                    results.append({
                        "summary": "Error parsing response",
                        "extracted_skills": "",
                        "primary_industry": ""
                    })
            except Exception as e:
                logging.error(f"Error processing profile: {str(e)}")
                results.append({
                    "summary": f"API error: {str(e)}",
                    "extracted_skills": "",
                    "primary_industry": ""
                })

        return results

    except Exception as e:
        logging.error(f"Error generating job position summaries: {str(e)}")
        return [{"summary": "Error", "extracted_skills": "", "primary_industry": ""} for _ in profiles_batch]


def process_profile_batch(profiles_batch, openai_api_key):
    """
    Process profiles in batches using the OpenAI Batch API
    
    Args:
        profiles_batch: List of profile_data dictionaries to process
        openai_api_key: OpenAI API key
        
    Returns:
        List of processed profile data with AI-generated summaries
    """
    try:
        # Generate AI summaries in batch
        ai_generated_data_list = generate_job_position_summary_batch(profiles_batch, openai_api_key)

        # Update profile data with AI-generated fields
        for profile_data, ai_generated_data in zip(profiles_batch, ai_generated_data_list):
            profile_data['ideal_job_position'] = ai_generated_data.get('summary', '')
            profile_data['extracted_skills'] = ai_generated_data.get('extracted_skills', '')
            profile_data['primary_industry'] = ai_generated_data.get('primary_industry', '')

        return profiles_batch
    except Exception as e:
        print(f"Error in process_profile_batch: {str(e)}")
        return profiles_batch  # Return original profiles if there's an error

def normalize_linkedin_url(url):
    """Normalize LinkedIn URLs to improve matching."""
    if not url:
        return ""
    
    # Convert to lowercase
    url = url.lower()
    
    # Remove protocol (http/https)
    url = re.sub(r'^https?://', '', url)
    
    # Remove 'www.' prefix
    url = re.sub(r'^www\.', '', url)
    
    # Remove trailing slash
    url = re.sub(r'/$', '', url)
    
    # Remove query parameters
    url = re.sub(r'\?.*$', '', url)
    
    # For linkedin.com URLs, ensure consistent formatting
    if 'linkedin.com/in/' in url:
        # Extract username
        match = re.search(r'linkedin\.com/in/([^/]+)', url)
        if match:
            username = match.group(1)
            # Return standardized form
            return f"linkedin.com/in/{username}"
    
    return url

def enrich_csv_with_profiles_batch(df, profiles, openai_api_key, bucket_name, file_key, 
                                s3_client, tracking_data, start_row=0, start_time=None, row_limit=None,
                                batch_size=50):
    """
    Enrich DataFrame with LinkedIn profile data using batch processing.
    
    Args:
        df: pandas DataFrame with LinkedIn URLs
        profiles: List of LinkedInProfile objects
        openai_api_key: API key for OpenAI
        bucket_name: Target bucket name for intermediate updates
        file_key: Output file key for intermediate updates
        s3_client: MinIO client for intermediate updates
        tracking_data: Tracking data dict for status updates
        start_row: Row index to start processing from
        start_time: Start time for time limit check
        row_limit: Optional maximum number of rows to process
        batch_size: Size of batches to send to OpenAI
        
    Returns:
        Enriched pandas DataFrame or None if in batch submission mode
    """
    try:
        # Normalize LinkedIn URLs before creating the dictionary
        profile_dict = {}
        for profile in profiles:
            if profile.input_url:
                # Normalize the URL by removing trailing slashes, query parameters, etc.
                normalized_url = normalize_linkedin_url(profile.input_url)
                profile_dict[normalized_url] = profile
        
        # Detect the LinkedIn URL column - try common variations
        linkedin_url_columns = ['Linkedin Profile URL', 'LinkedIn URL', 'Profile URL', 'LinkedIn Profile']
        linkedin_url_column = None
        for col in linkedin_url_columns:
            if col in df.columns:
                linkedin_url_column = col
                break
        
        if not linkedin_url_column:
            # If no standard column found, try to find any column with 'linkedin' in the name
            for col in df.columns:
                if 'linkedin' in col.lower():
                    linkedin_url_column = col
                    break
        
        if not linkedin_url_column:
            logging.error("No LinkedIn URL column found in CSV")
            return df
        
        # Log the detected column and sample URLs
        logging.info(f"Using LinkedIn URL column: {linkedin_url_column}")
        sample_urls = df[linkedin_url_column].dropna().head(3).tolist()
        logging.info(f"Sample LinkedIn URLs from CSV: {sample_urls}")
        
        # Create enriched dataframe
        enriched_rows = []
        
        # Add already processed rows if starting from middle
        if start_row > 0:
            enriched_rows = df.iloc[:start_row].to_dict('records')
        
        # Track progress
        total_rows = len(df)
        if row_limit:
            end_row = min(start_row + row_limit, total_rows)
            logging.info(f"Processing rows {start_row} to {end_row-1} of {total_rows} total rows (row limit: {row_limit})")
        else:
            logging.info(f"Processing {total_rows} rows from DataFrame (starting at row {start_row})...")
        
        # Determine end row based on row_limit if provided
        max_rows = total_rows
        if row_limit:
            max_rows = min(start_row + row_limit, total_rows)
        
        # In batch submission mode, collect profiles to send in batches
        if tracking_data.get("mode") == "batch_submission":
            # Create a batch for each set of profiles
            current_batch = []
            current_batch_indices = []
            
            # Keep track of CSV row indices for each entry in the batch
            # This will be used later to match returned results with rows
            batch_csv_indices = {}
            batch_url_keys = {}
            
            for idx, row in df.iloc[start_row:max_rows].iterrows():
                # Check time limit periodically
                if idx % 100 == 0 and start_time:
                    if not should_continue_processing(start_time):
                        # Update tracking data with current position
                        tracking_data["current_row"] = idx
                        tracking_data["last_update_time"] = datetime.now().isoformat()
                        write_tracking_data_to_minio(tracking_data, bucket_name, s3_client)
                        
                        logging.info(f"Time limit reached. Stopping at row {idx}/{total_rows}")
                        break
                
                if idx % 1000 == 0:
                    logging.info(f"Processed {idx}/{total_rows} rows...")
                    
                linkedin_url = row.get(linkedin_url_column)
                if linkedin_url:
                    # Normalize URL before lookup
                    normalized_url = normalize_linkedin_url(linkedin_url)
                
                enriched_row = row.to_dict()
                
                # If we have profile data for this URL, add it to the batch
                if linkedin_url and normalized_url in profile_dict:
                    try:
                        # Get enrichment data
                        profile = profile_dict[normalized_url]
                        profile_data = profile.to_dict()
                        
                        # Update row with profile data
                        enriched_row.update(profile_data)
                        
                        # Add to the current batch
                        current_batch.append(enriched_row)
                        current_batch_indices.append(idx)
                        
                        # Keep track of the index in the batch being built
                        batch_idx = len(current_batch) - 1
                        
                        # When batch reaches the desired size, submit it
                        if len(current_batch) >= batch_size:
                            try:
                                # Submit batch to OpenAI
                                batch_info = submit_batch_to_openai(current_batch, openai_api_key)
                                
                                # Store batch information in tracking data
                                batch_id = batch_info["id"]
                                
                                # Save mapping of row indices to batch positions
                                batch_csv_indices[batch_id] = current_batch_indices
                                
                                # Save the batch info in tracking data
                                tracking_data["batches"][batch_id] = batch_info
                                tracking_data["pending_batches"].append(batch_id)
                                
                                # Update tracking data
                                tracking_data["current_batch_size"] = 0
                                tracking_data["last_update_time"] = datetime.now().isoformat()
                                write_tracking_data_to_minio(tracking_data, bucket_name, s3_client)
                                
                                logging.info(f"Submitted batch {batch_id} with {len(current_batch)} profiles")
                                
                                # Reset the current batch
                                current_batch = []
                                current_batch_indices = []
                                
                            except Exception as e:
                                logging.error(f"Error submitting batch: {str(e)}")
                                # Continue with next profiles
                    except Exception as e:
                        # Keep original row if enrichment fails
                        logging.error(f"Error enriching row {idx}: {str(e)}")
                
                # Always add the row to enriched_rows, even if not enhanced yet
                enriched_rows.append(enriched_row)
            
            # Submit any remaining profiles in the final batch
            if current_batch:
                try:
                    # Submit batch to OpenAI
                    batch_info = submit_batch_to_openai(current_batch, openai_api_key)
                    
                    # Store batch information in tracking data
                    batch_id = batch_info["id"]
                    
                    # Save mapping of row indices to batch positions
                    batch_csv_indices[batch_id] = current_batch_indices
                    
                    # Save the batch info in tracking data
                    tracking_data["batches"][batch_id] = batch_info
                    tracking_data["pending_batches"].append(batch_id)
                    
                    # Update tracking data
                    tracking_data["current_batch_size"] = 0
                    tracking_data["last_update_time"] = datetime.now().isoformat()
                    write_tracking_data_to_minio(tracking_data, bucket_name, s3_client)
                    
                    logging.info(f"Submitted final batch {batch_id} with {len(current_batch)} profiles")
                    
                except Exception as e:
                    logging.error(f"Error submitting final batch: {str(e)}")
            
            # Store the CSV indices mapping for each batch in the tracking data
            tracking_data["batch_csv_indices"] = batch_csv_indices
            
            # Store the file info for later retrieval
            if "file_mapping" not in tracking_data:
                tracking_data["file_mapping"] = {}
            tracking_data["file_mapping"][file_key] = {
                "df_rows": len(df),
                "start_row": start_row,
                "max_rows": max_rows,
                "csv_file": file_key
            }
            
            # Check if all batches have been submitted for this file
            if max_rows >= total_rows:
                logging.info(f"All rows from {file_key} have been submitted in batches")
                tracking_data["files_submitted"] = tracking_data.get("files_submitted", [])
                tracking_data["files_submitted"].append(file_key)
            
            # Update tracking data
            tracking_data["current_row"] = min(idx + 1, max_rows) if 'idx' in locals() else max_rows
            tracking_data["last_update_time"] = datetime.now().isoformat()
            write_tracking_data_to_minio(tracking_data, bucket_name, s3_client)
            
            # Create intermediate DataFrame with the processed rows
            intermediate_df = pd.DataFrame(enriched_rows)
            
            # Write to MinIO
            write_csv_to_minio(intermediate_df, bucket_name, file_key, s3_client)
            
            # In batch submission mode, we don't return a fully enriched DataFrame yet
            logging.info(f"Batch submission complete for {file_key}")
            return intermediate_df
            
        # In batch retrieval mode, check if all batches are done and retrieve results
        elif tracking_data.get("mode") == "batch_retrieval":
            logging.info(f"In batch retrieval mode for {file_key}")
            
            # Check if we have pending batches for this file
            file_map = tracking_data.get("file_mapping", {}).get(file_key, {})
            if not file_map:
                logging.warning(f"No file mapping found for {file_key} in batch retrieval mode")
                return df
            
            # Check if we have batch_csv_indices
            batch_csv_indices = tracking_data.get("batch_csv_indices", {})
            if not batch_csv_indices:
                logging.warning("No batch CSV indices found in tracking data")
                return df
            
            # Check which batches are complete and retrieve their results
            pending_batches = list(tracking_data.get("pending_batches", []))
            updated_batch_status = False
            
            for batch_id in pending_batches:
                try:
                    # Check the batch status and pass tracking_data to update output file IDs
                    batch_status = check_batch_status(batch_id, openai_api_key, tracking_data)
                    
                    # Update the batch status in tracking data
                    if batch_id in tracking_data["batches"]:
                        tracking_data["batches"][batch_id]["status"] = batch_status["status"]
                        tracking_data["batches"][batch_id]["last_checked"] = datetime.now().isoformat()
                        
                        # Ensure output_file_id is saved if present
                        if batch_status.get("output_file_id"):
                            tracking_data["batches"][batch_id]["output_file_id"] = batch_status["output_file_id"]
                            
                        updated_batch_status = True
                    
                    # If batch is complete, retrieve the results
                    if batch_status["status"] == "completed":
                        logging.info(f"Batch {batch_id} is complete. Retrieving results...")
                        
                        # Retrieve batch results
                        batch_results = retrieve_batch_results(batch_id, openai_api_key, tracking_data)
                        
                        # Get the row indices for this batch
                        batch_indices = batch_csv_indices.get(batch_id, [])
                        
                        # Update the corresponding rows in the DataFrame
                        if len(batch_indices) == len(batch_results):
                            for i, idx in enumerate(batch_indices):
                                if idx < len(enriched_rows):
                                    # Update with batch results
                                    enriched_rows[idx]['ideal_job_position'] = batch_results[i].get('summary', '')
                                    enriched_rows[idx]['extracted_skills'] = batch_results[i].get('extracted_skills', '')
                                    enriched_rows[idx]['primary_industry'] = batch_results[i].get('primary_industry', '')
                        else:
                            logging.error(f"Batch results count ({len(batch_results)}) doesn't match indices count ({len(batch_indices)})")
                        
                        # Mark the batch as processed
                        tracking_data["batches"][batch_id]["processed"] = True
                        tracking_data["completed_batches"].append(batch_id)
                        tracking_data["pending_batches"].remove(batch_id)
                        updated_batch_status = True
                        
                except Exception as e:
                    logging.error(f"Error processing batch {batch_id}: {str(e)}")
            
            # Update tracking data if any changes were made
            if updated_batch_status:
                tracking_data["last_update_time"] = datetime.now().isoformat()
                write_tracking_data_to_minio(tracking_data, bucket_name, s3_client)
            
            # Create final DataFrame with enriched data
            enriched_df = pd.DataFrame(enriched_rows)
            
            # Write to MinIO
            write_csv_to_minio(enriched_df, bucket_name, file_key, s3_client)
            
            # Check if all batches for this file are complete
            if not any(batch_id for batch_id in tracking_data.get("pending_batches", []) 
                      if batch_id in batch_csv_indices):
                logging.info(f"All batches for {file_key} have been processed")
                
                # Add the file to completed_files if not already there
                if file_key not in tracking_data.get("completed_files", []):
                    tracking_data["completed_files"].append(file_key)
                    tracking_data["last_update_time"] = datetime.now().isoformat()
                    write_tracking_data_to_minio(tracking_data, bucket_name, s3_client)
            
            return enriched_df
        
        # Legacy mode - process immediately using synchronous API calls
        else:
            logging.info(f"Processing in legacy mode (no batch API)")
            
            # Track batch size for intermediate updates
            batch_counter = 0
            profiles_processed = 0
            
            for idx, row in df.iloc[start_row:max_rows].iterrows():
                # Check time limit every 100 rows
                if idx % 100 == 0 and start_time:
                    if not should_continue_processing(start_time):
                        # Update tracking data with current position
                        if tracking_data and bucket_name and s3_client:
                            tracking_data["current_row"] = idx
                            tracking_data["last_update_time"] = datetime.now().isoformat()
                            write_tracking_data_to_minio(tracking_data, bucket_name, s3_client)
                        
                        logging.info(f"Time limit reached. Stopping at row {idx}/{total_rows}")
                        break
                
                if idx % 1000 == 0:
                    logging.info(f"Processed {idx}/{total_rows} rows...")
                    
                linkedin_url = row.get(linkedin_url_column)
                if linkedin_url:
                    # Normalize URL before lookup
                    normalized_url = normalize_linkedin_url(linkedin_url)
                    
                enriched_row = row.to_dict()
                
                if linkedin_url and normalized_url in profile_dict:
                    try:
                        # Get enrichment data
                        profile = profile_dict[normalized_url]
                        profile_data = profile.to_dict()
                        
                        # Update row with profile data
                        enriched_row.update(profile_data)
                        
                        # If OpenAI API key is provided, generate job position summary
                        if openai_api_key:
                            ai_generated_data = generate_job_position_summary_batch([enriched_row], openai_api_key)[0]
                            
                            # Update with AI-generated data
                            enriched_row['ideal_job_position'] = ai_generated_data.get('summary', '')
                            
                            # Override existing skills and industry if AI generated them
                            if ai_generated_data.get('extracted_skills'):
                                enriched_row['extracted_skills'] = ai_generated_data.get('extracted_skills')
                            
                            if ai_generated_data.get('primary_industry'):
                                enriched_row['primary_industry'] = ai_generated_data.get('primary_industry')
                        
                        profiles_processed += 1
                    except Exception as e:
                        # Keep original row if enrichment fails
                        logging.error(f"Error enriching row {idx}: {str(e)}")
                
                enriched_rows.append(enriched_row)
                
                # Update batch counter
                batch_counter += 1
                
                # Write intermediate results every 100 profiles
                if batch_counter >= 100 and bucket_name and file_key and s3_client:
                    # Create intermediate DataFrame
                    intermediate_df = pd.DataFrame(enriched_rows)
                    
                    # Write to MinIO
                    write_csv_to_minio(intermediate_df, bucket_name, file_key, s3_client)
                    
                    # Update tracking data
                    if tracking_data:
                        tracking_data["current_row"] = idx + 1
                        tracking_data["total_profiles_processed"] += profiles_processed
                        tracking_data["last_update_time"] = datetime.now().isoformat()
                        write_tracking_data_to_minio(tracking_data, bucket_name, s3_client)
                    
                    # Reset counters
                    batch_counter = 0
                    profiles_processed = 0
            
            # Create final DataFrame with enriched data
            enriched_df = pd.DataFrame(enriched_rows)
            
            # Check if we reached the row limit and log it
            if row_limit and len(enriched_df) >= start_row + row_limit:
                logging.info(f"Row limit of {row_limit} reached. Processed {len(enriched_df) - start_row} rows.")
                if tracking_data:
                    tracking_data["row_limit_reached"] = True
            
            return enriched_df
    except Exception as e:
        logging.error(f"Error enriching DataFrame: {str(e)}")
        return df


def enrich_csv_with_profiles(df, profiles, openai_api_key=None, bucket_name=None, file_key=None, 
                            s3_client=None, tracking_data=None, start_row=0, start_time=None, row_limit=None):
    """
    Legacy wrapper for enrich_csv_with_profiles_batch to maintain backward compatibility.
    """
    return enrich_csv_with_profiles_batch(
        df=df,
        profiles=profiles,
        openai_api_key=openai_api_key,
        bucket_name=bucket_name,
        file_key=file_key,
        s3_client=s3_client,
        tracking_data=tracking_data,
        start_row=start_row,
        start_time=start_time,
        row_limit=row_limit
    )

def validate_all_rows_have_summaries(df):
    """
    Validate that all rows in the DataFrame have a valid ideal_job_position field.
    
    Args:
        df: pandas DataFrame with processed profiles
        
    Returns:
        tuple: (is_valid, validation_message, invalid_rows, invalid_count)
    """
    try:
        # Check if 'ideal_job_position' column exists
        if 'ideal_job_position' not in df.columns:
            return False, "Missing 'ideal_job_position' column in DataFrame", None, 0
        
        # Find rows with empty or invalid ideal_job_position
        invalid_rows = df[
            df['ideal_job_position'].isnull() | 
            (df['ideal_job_position'] == '') | 
            (df['ideal_job_position'].str.contains("Unable to generate summary", case=False, na=False))
        ]
        
        invalid_count = len(invalid_rows)
        
        if invalid_count > 0:
            # Get the indices of invalid rows for reporting
            invalid_indices = invalid_rows.index.tolist()
            sample_indices = invalid_indices[:5] if len(invalid_indices) > 5 else invalid_indices
            
            validation_msg = (
                f"Found {invalid_count} rows without valid job position summaries. "
                f"Sample rows with issues: {sample_indices}"
            )
            return False, validation_msg, invalid_rows, invalid_count
        
        logging.info("Validation successful: All rows have valid job position summaries")
        return True, "All rows have valid job position summaries", None, 0
    
    except Exception as e:
        error_msg = f"Error validating job position summaries: {str(e)}"
        logging.error(error_msg)
        return False, error_msg, None, 0


def process_csv_file(csv_filename, minio_config, sftp_config, openai_api_key=None, tracking_data=None, start_time=None, row_limit=None, batch_size=50):
    """
    Process a single CSV file from MinIO, matching with corresponding JSON.gz files from SFTP
    
    Args:
        csv_filename: Name of the CSV file in MinIO
        minio_config: MinIO configuration dictionary
        sftp_config: SFTP configuration dictionary
        openai_api_key: OpenAI API key
        tracking_data: Tracking data dictionary
        start_time: Start time for time limit check
        row_limit: Optional maximum number of rows to process per CSV file
        batch_size: Size of batches to send to OpenAI
        
    Returns:
        True if successful, False otherwise
    """
    try:
        # Extract base name from CSV file
        base_name = os.path.splitext(csv_filename)[0]
        
        # Extract the "ReissX" pattern with original capitalization (case-sensitive)
        # For SFTP files like "s_m8z5casqfqoua34i0_Reiss1.csv_batch44.json.gz"
        # We need to extract "Reiss1" with correct capitalization
        reiss_match = re.search(r'(Reiss\d+)', base_name, re.IGNORECASE)
        
        if reiss_match:
            # Get the exact ReissX part with original capitalization
            reiss_pattern = reiss_match.group(1)
            # For SFTP file matching, we need "Reiss1.csv" format as it appears in filenames
            filter_pattern = reiss_pattern
            logging.info(f"Extracted case-sensitive pattern '{filter_pattern}' from filename '{csv_filename}'")
        else:
            # Fallback to the base name if no reiss pattern found
            filter_pattern = base_name
            logging.warning(f"No 'ReissX' pattern found in filename '{csv_filename}'. Using '{filter_pattern}' instead.")
        
        logging.info(f"Processing CSV file: {csv_filename} with filter pattern: {filter_pattern}")
        if row_limit:
            logging.info(f"Row limit set to {row_limit} rows")
        
        # Initialize MinIO client
        s3_client = get_minio_client(minio_config)
        
        # Read CSV from MinIO - from source bucket
        source_bucket = minio_config.get("source_bucket")
        df = read_csv_from_minio(source_bucket, csv_filename, s3_client)
        
        # Get start row from tracking data if available
        start_row = 0
        if tracking_data and tracking_data.get("current_csv") == csv_filename:
            start_row = tracking_data.get("current_row", 0)
            logging.info(f"Resuming processing from row {start_row}")
        
        # Update tracking data
        target_bucket = minio_config.get("target_bucket")
        if tracking_data:
            tracking_data["current_csv"] = csv_filename
            tracking_data["current_row"] = start_row
            write_tracking_data_to_minio(tracking_data, target_bucket, s3_client)
        
        # Initialize SFTP processor
        processor = BrightDataSFTPProcessor(
            hostname=sftp_config.get('host'),
            port=sftp_config.get('port'),
            username=sftp_config.get('username'),
            password=sftp_config.get('password')
        )
        
        # Set output file name (preserve the original prefix if any)
        output_filename = os.path.splitext(csv_filename)[0]
        output_key = f"{output_filename}_enriched.csv"
        
        # Check if we're in batch retrieval mode
        if tracking_data.get("mode") == "batch_retrieval":
            logging.info(f"Operating in batch retrieval mode for {csv_filename}")
            
            # In batch retrieval mode, we don't need to collect profiles from SFTP
            # We just need to check for completed batches and update the CSV
            
            # Check if all batches have been submitted for this file
            if csv_filename in tracking_data.get("files_submitted", []):
                # Check if we already have the enriched file
                try:
                    # Try to read the file to get the DataFrame
                    enriched_df = read_csv_from_minio(target_bucket, output_key, s3_client)
                    
                    # Update batch statuses before enrichment to get latest output files
                    pending_batches = list(tracking_data.get("pending_batches", []))
                    for batch_id in pending_batches:
                        try:
                            # Check batch status and track output file IDs
                            batch_status = check_batch_status(batch_id, openai_api_key, tracking_data)
                            
                            # Update tracking data with batch status and output file ID
                            if batch_id in tracking_data["batches"]:
                                tracking_data["batches"][batch_id]["status"] = batch_status["status"]
                                if batch_status.get("output_file_id"):
                                    tracking_data["batches"][batch_id]["output_file_id"] = batch_status["output_file_id"]
                            
                            # Save changes to tracking data
                            tracking_data["last_update_time"] = datetime.now().isoformat()
                            write_tracking_data_to_minio(tracking_data, target_bucket, s3_client)
                        except Exception as e:
                            logging.error(f"Error checking batch {batch_id} status: {str(e)}")
                    
                    # Enrich with batch results
                    updated_df = enrich_csv_with_profiles_batch(
                        df=enriched_df,
                        profiles=[],  # No profiles needed in batch retrieval mode
                        openai_api_key=openai_api_key,
                        bucket_name=target_bucket,
                        file_key=output_key,
                        s3_client=s3_client,
                        tracking_data=tracking_data,
                        start_row=0,
                        start_time=start_time
                    )
                    
                    # Check if all rows have valid job position summaries
                    validation_passed, validation_message, _, _ = validate_all_rows_have_summaries(updated_df)
                    
                    if validation_passed:
                        # Mark file as completed
                        if csv_filename not in tracking_data.get("completed_files", []):
                            tracking_data["completed_files"].append(csv_filename)
                        tracking_data["current_csv"] = None
                        tracking_data["current_row"] = 0
                        tracking_data["last_update_time"] = datetime.now().isoformat()
                        write_tracking_data_to_minio(tracking_data, target_bucket, s3_client)
                        
                        logging.info(f"File {csv_filename} fully processed with batch results")
                        return True
                    else:
                        logging.warning(f"Validation failed for {csv_filename}: {validation_message}")
                        return False
                    
                except Exception as e:
                    logging.warning(f"Error reading/processing enriched file: {str(e)}")
                    return False
            else:
                logging.warning(f"File {csv_filename} has not been fully submitted in batches yet")
                return False
        
        # Otherwise, we're in batch submission mode or legacy mode
        if processor.connect():
            try:
                # Check time limit
                if start_time and not should_continue_processing(start_time):
                    logging.info("Time limit reached before processing file")
                    return False
                
                # List and filter JSON.gz files matching the pattern "_ReissX.csv_"
                json_gz_files = processor.list_files(filter_pattern=filter_pattern)
                
                if not json_gz_files:
                    logging.warning(f"No matching .json.gz files found for {csv_filename} with pattern '{filter_pattern}'")
                    return False
                
                all_profiles = []
                
                # Process each file
                for file_path in json_gz_files:
                    if start_time and not should_continue_processing(start_time):
                        logging.info("Time limit reached during profile collection")
                        break
                        
                    profiles = processor.process_file(file_path)
                    all_profiles.extend(profiles)
                    logging.info(f"Total profiles collected: {len(all_profiles)}")
                
                # Enrich CSV with profile data
                if all_profiles:
                    # Use batch processing
                    enriched_df = enrich_csv_with_profiles_batch(
                        df, 
                        all_profiles, 
                        openai_api_key,
                        target_bucket,
                        output_key,
                        s3_client,
                        tracking_data,
                        start_row,
                        start_time,
                        row_limit,
                        batch_size
                    )
                    
                    # Check if we need a final write (if we didn't complete due to time limit)
                    if start_time and not should_continue_processing(start_time):
                        # Final write already done in the enrichment function
                        return False
                    
                    # In batch submission mode, we don't validate summaries yet
                    if tracking_data.get("mode") == "batch_submission":
                        logging.info(f"Batch submission for {csv_filename} complete.")
                        return True
                    
                    # For legacy mode (immediate processing), check validation
                    validation_passed, validation_message, _, _ = validate_all_rows_have_summaries(enriched_df)
                    
                    # Check if row limit was reached or if we processed the full file
                    if row_limit and (start_row + row_limit < len(df)):
                        # Mark as incomplete if row limit was reached before finishing the file
                        tracking_data["row_limit_reached"] = True
                        logging.info(f"Row limit of {row_limit} reached. The file was not fully processed.")
                        # Update current row for next time
                        tracking_data["current_row"] = start_row + row_limit
                    else:
                        if validation_passed:
                            # Mark file as completed only if all rows have valid summaries
                            if csv_filename not in tracking_data.get("completed_files", []):
                                tracking_data["completed_files"].append(csv_filename)
                            tracking_data["current_csv"] = None
                            tracking_data["current_row"] = 0
                            logging.info("File marked as completed - all rows have valid job position summaries")
                        else:
                            # File not fully processed
                            logging.warning(f"File not marked as completed: {validation_message}")
                            tracking_data["current_csv"] = csv_filename
                            tracking_data["current_row"] = start_row
                    
                    # Update tracking data with validation results
                    tracking_data["last_validation_result"] = {
                        "file": csv_filename,
                        "passed": validation_passed,
                        "message": validation_message,
                        "timestamp": datetime.now().isoformat()
                    }
                    tracking_data["last_update_time"] = datetime.now().isoformat()
                    write_tracking_data_to_minio(tracking_data, target_bucket, s3_client)
                    
                    logging.info(f"Enrichment complete! Output file saved to bucket: {target_bucket}, file: {output_key}")
                    
                    # Return success only if validation passed or row limit was reached
                    return validation_passed or (row_limit and (start_row + row_limit < len(df)))
                else:
                    logging.warning("No valid profiles found for enrichment")
                    return False
            finally:
                processor.disconnect()
        else:
            logging.error("Failed to connect to SFTP server")
            return False
    except Exception as e:
        logging.error(f"Error processing CSV file {csv_filename}: {str(e)}")
        return False

def main(target_csv: str = '', row_limit: int = None, mode: str = None, batch_size: int = 30000):
    """
    Main function to process CSV files from MinIO and enrich them with data from SFTP
    
    Args:
        target_csv: Optional specific CSV file to process (otherwise processes all)
        row_limit: Optional maximum number of rows to process per CSV file
        mode: Processing mode - 'batch_submission', 'batch_retrieval', or None (legacy)
        batch_size: Size of batches to send to OpenAI (max 50,000 per batch)
    
    Returns:
        Dictionary with processing results
    """
    minio_config = wmill.get_resource("f/ai-enrichment/minio")
    sftp_config = wmill.get_resource("f/ai-enrichment/sftp")
    openai_api_key = wmill.get_resource("f/ai-enrichment/openai").get("api_key")
    
    # Verify required configurations
    if not minio_config:
        raise ValueError("MinIO configuration is required")
    if not sftp_config:
        raise ValueError("SFTP configuration is required")
    
    # Ensure source_bucket is specified
    minio_config["source_bucket"] = "profile-urls-location-tags"
    # Ensure target_bucket is specified
    minio_config["target_bucket"] = "profiles"
    
    # Verify environment variables are loaded
    logging.info("Configuration check:")
    logging.info(f"SFTP Hostname: {sftp_config.get('host')}")
    logging.info(f"SFTP Username: {'Set' if sftp_config.get('username') else 'Not set'}")
    logging.info(f"SFTP Password: {'Set' if sftp_config.get('password') else 'Not set'}")
    logging.info(f"MinIO Endpoint: {minio_config.get('endpoint')}")
    logging.info(f"MinIO Access Key: {'Set' if minio_config.get('access_key') else 'Not set'}")
    logging.info(f"Source Bucket: {minio_config.get('source_bucket')}")
    logging.info(f"Target Bucket: {minio_config.get('target_bucket')}")
    logging.info(f"OpenAI API Key: {'Set' if openai_api_key else 'Not set'}")
    logging.info(f"Row Limit: {row_limit if row_limit else 'No limit'}")
    
    # Initialize S3 client for MinIO
    s3_client = get_minio_client(minio_config)
    
    # Create batch-enrichment bucket if it doesn't exist (for saving batch results)
    try:
        s3_client.head_bucket(Bucket="batch-enrichment")
        logging.info("batch-enrichment bucket exists")
    except:
        try:
            s3_client.create_bucket(Bucket="batch-enrichment")
            logging.info("Created batch-enrichment bucket for storing batch results")
        except Exception as e:
            logging.warning(f"Could not create batch-enrichment bucket: {str(e)}")
    
    # Get source and target buckets
    source_bucket = minio_config.get("source_bucket")
    target_bucket = minio_config.get("target_bucket")
    
    # Check if a specific CSV file is specified
    specific_csv = target_csv != ''
    
    # List all CSV files in the source bucket
    all_csvs = []
    try:
        all_csvs = list_csv_files_in_minio(source_bucket, s3_client)
        
        # Filter to just the specific CSV if specified
        if specific_csv:
            all_csvs = [csv for csv in all_csvs if csv == target_csv]
            
        logging.info(f"Found {len(all_csvs)} CSV files in source bucket")
        if len(all_csvs) == 0:
            raise ValueError("No CSV files found in source bucket")
    except Exception as e:
        error_msg = f"Error listing CSV files: {str(e)}"
        logging.error(error_msg)
        raise ValueError(error_msg)
    
    # Get tracking data from MinIO or initialize new tracking data
    tracking_data = read_tracking_data_from_minio(target_bucket, s3_client)
    
    # Set the processing mode in tracking data if specified
    if mode:
        logging.info(f"Setting processing mode to: {mode}")
        tracking_data["mode"] = mode
    else:
        # Use the mode from tracking data or default to legacy
        mode = tracking_data.get("mode", "legacy")
        logging.info(f"Using processing mode from tracking data: {mode}")
    
    # Start timer
    start_time = datetime.now()
    tracking_data["start_time"] = start_time.isoformat()
    
    # Initialize processor
    processor = BrightDataSFTPProcessor(
        hostname=sftp_config.get("host"),
        port=int(sftp_config.get("port", 22)),
        username=sftp_config.get("username"),
        password=sftp_config.get("password")
    )
    
    # Initialize results dictionary
    results = {
        "mode": mode,
        "start_time": start_time.isoformat(),
        "total_files_count": len(all_csvs)
    }
    
    # For batch retrieval mode
    if mode == "batch_retrieval":
        # Process each file that has been fully submitted
        files_to_process = tracking_data.get("files_submitted", [])
        results["files_to_process"] = files_to_process
        
        # Variables to track overall batch processing status
        total_batches = len(tracking_data.get("batches", {}))
        remaining_batches = len(tracking_data.get("pending_batches", []))
        completed_batches = total_batches - remaining_batches
        
        results["total_batches"] = total_batches
        results["completed_batches"] = completed_batches
        results["pending_batches"] = remaining_batches
        
        # Add a step to save all batch results to the batch-enrichment bucket
        saved_batch_files = []
        
        # Check status of all pending batches
        logging.info("Checking status of all pending batches...")
        updated_batch_status = False
        pending_batches = tracking_data.get("pending_batches", [])
        
        for batch_id in pending_batches:
            try:
                # Check the batch status and pass tracking_data to update output file IDs
                batch_status = check_batch_status(batch_id, openai_api_key, tracking_data)
                
                # Update the batch status in tracking data
                if batch_id in tracking_data["batches"]:
                    tracking_data["batches"][batch_id]["status"] = batch_status["status"]
                    tracking_data["batches"][batch_id]["last_checked"] = datetime.now().isoformat()
                    
                    # Ensure output_file_id is saved if present
                    if batch_status.get("output_file_id"):
                        tracking_data["batches"][batch_id]["output_file_id"] = batch_status["output_file_id"]
                        
                        # If batch is completed, save the results to batch-enrichment bucket
                        if batch_status["status"] == "completed":
                            output_file_id = batch_status["output_file_id"]
                            
                            # Save batch results to batch-enrichment bucket
                            success = save_batch_results_to_minio(
                                batch_id, 
                                output_file_id, 
                                openai_api_key, 
                                "batch-enrichment", 
                                s3_client
                            )
                            
                            if success:
                                saved_batch_files.append(f"{batch_id}.jsonl.gz")
                        
                    updated_batch_status = True
                
                # Save changes to tracking data
                tracking_data["last_update_time"] = datetime.now().isoformat()
                write_tracking_data_to_minio(tracking_data, target_bucket, s3_client)
            except Exception as e:
                logging.error(f"Error checking batch {batch_id} status: {str(e)}")
        
        # Log status
        logging.info(f"Batch status check complete: {completed_batches} completed, {remaining_batches} in progress")
        
        # Process files that have been fully submitted
        completed_count = 0
        for csv_filename in files_to_process:
            # Process this CSV file in batch retrieval mode
            success = process_csv_file(
                csv_filename=csv_filename,
                minio_config=minio_config,
                sftp_config=sftp_config,
                openai_api_key=openai_api_key,
                tracking_data=tracking_data,
                start_time=start_time,
                row_limit=row_limit,
                batch_size=batch_size
            )
            
            if success:
                completed_count += 1
        
        # Update tracking data
        tracking_data["last_update_time"] = datetime.now().isoformat()
        write_tracking_data_to_minio(tracking_data, target_bucket, s3_client)
        
        # Calculate total runtime
        end_time = datetime.now()
        total_runtime = end_time - start_time
        results["end_time"] = end_time.isoformat()
        results["total_runtime_seconds"] = total_runtime.total_seconds()
        
        # Generate batch summary
        batch_summary = summarize_batch_output_files(tracking_data)
        
        # Prepare batch statistics
        batch_stats = {
            "total_batches": total_batches,
            "pending_batches": remaining_batches,
            "completed_batches": completed_batches,
            "output_file_count": len(tracking_data.get("output_file_ids", [])),
            "output_file_ids": tracking_data.get("output_file_ids", []),
            "saved_batch_files": saved_batch_files,
            "batch_enrichment_bucket": "batch-enrichment"
        }
        
        results["batch_stats"] = batch_stats
        results["batch_summary"] = batch_summary
        results["files_completed"] = completed_count
        results["saved_batch_files"] = saved_batch_files
        results["batch_enrichment_bucket"] = "batch-enrichment"
        
        return results

def summarize_batch_output_files(tracking_data: Dict[str, Any]) -> Dict[str, Any]:
    """
    Summarize batch processing information and output file IDs.
    
    Args:
        tracking_data: The tracking data containing batch and file information
        
    Returns:
        Dictionary with summary statistics
    """
    # Count completed batches
    completed_batches = tracking_data.get("completed_batches", [])
    pending_batches = tracking_data.get("pending_batches", [])
    
    # Count output files
    output_file_ids = tracking_data.get("output_file_ids", [])
    
    # Map batches to output files
    batch_to_file_map = {}
    for batch_id, batch_info in tracking_data.get("batches", {}).items():
        if "output_file_id" in batch_info:
            batch_to_file_map[batch_id] = batch_info["output_file_id"]
    
    # Check if any batches are missing output files
    batches_without_output = [
        batch_id for batch_id in completed_batches 
        if batch_id in tracking_data.get("batches", {}) and "output_file_id" not in tracking_data["batches"][batch_id]
    ]
    
    # Prepare summary
    summary = {
        "total_batches": len(tracking_data.get("batches", {})),
        "completed_batches": len(completed_batches),
        "pending_batches": len(pending_batches),
        "total_output_files": len(output_file_ids),
        "batches_without_output": len(batches_without_output),
        "output_file_ids": output_file_ids
    }
    
    # Log summary
    logging.info(f"Batch processing summary:")
    logging.info(f"  Total batches: {summary['total_batches']}")
    logging.info(f"  Completed batches: {summary['completed_batches']}")
    logging.info(f"  Pending batches: {summary['pending_batches']}")
    logging.info(f"  Total output files: {summary['total_output_files']}")
    
    if summary["batches_without_output"] > 0:
        logging.warning(f"  Warning: {summary['batches_without_output']} completed batches do not have output file IDs")
    
    # Log all output file IDs
    logging.info("Output file IDs:")
    for i, file_id in enumerate(output_file_ids):
        logging.info(f"  {i+1}. {file_id}")
    
    return summary