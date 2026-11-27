import json
from datetime import datetime, timedelta, timezone
from typing import Dict
import wmill
import requests

# All company URLs
COMPANIES = [
    "https://www.linkedin.com/company/euroapi/",
    "https://www.linkedin.com/company/veranovalife/",
    "https://www.linkedin.com/company/cambrex/",
    "https://www.linkedin.com/company/aurigenepharmaceuticalservices/",
    "https://www.linkedin.com/company/siegfried-ag/",
    "https://www.linkedin.com/company/carbogen-amcis/",
    "https://www.linkedin.com/company/corden-pharma-gmbh/",
    "https://www.linkedin.com/company/dottikon-exclusive-synthesis-ag/",
    "https://www.linkedin.com/company/hovione/",
    "https://www.linkedin.com/company/indena/",
    "https://www.linkedin.com/company/minakem/",
    "https://www.linkedin.com/company/olon-spa/",
    "https://www.linkedin.com/company/polycrystalline/",
    "https://www.linkedin.com/company/porton-pharma-solutions-ltd/",
    "https://www.linkedin.com/company/procos-spa/",
    "https://www.linkedin.com/company/quotient-sciences/",
    "https://www.linkedin.com/company/raybow/",
    "https://www.linkedin.com/company/sai-life-sciences-ltd/",
    "https://www.linkedin.com/company/seqens/",
    "https://www.linkedin.com/company/sterling-pharma-solutions/",
    "https://www.linkedin.com/company/uquifa/",
    "https://www.linkedin.com/company/zachsystem/",
    "https://www.linkedin.com/company/asymchem/",
    "https://www.linkedin.com/company/axplora/",
    "https://www.linkedin.com/company/curia-cdmo/",
    "https://www.linkedin.com/company/dipharma-inc/",
    "https://www.linkedin.com/company/dipharma-francis-srl/",
    "https://www.linkedin.com/company/adesisinc/",
    "https://www.linkedin.com/company/fareva/",
    "https://www.linkedin.com/company/flamma-spa/",
    "https://www.linkedin.com/company/has-healthcare-advanced-synthesis/",
    "https://www.linkedin.com/company/piramal-pharma-solutions/",

    "https://www.linkedin.com/company/adarepharmasolutions/",
    "https://www.linkedin.com/company/aenova-group/",
    "https://www.linkedin.com/company/adragos-pharma/",
    "https://www.linkedin.com/company/one-ardena/",
    "https://www.linkedin.com/company/bendbioscience/",
    "https://www.linkedin.com/company/bioduro/",
    "https://www.linkedin.com/company/borapharmaceuticals/",
    "https://www.linkedin.com/company/cambrex/",
    "https://www.linkedin.com/company/catalent/",
    "https://www.linkedin.com/company/corden-pharma-gmbh/",
    "https://www.linkedin.com/company/delpharm/",
    "https://www.linkedin.com/company/eurofinscdmo/",
    "https://www.linkedin.com/company/expericservices/",
    "https://www.linkedin.com/company/fareva/",
    "https://www.linkedin.com/company/formulated-solutions/",
    "https://www.linkedin.com/company/hovione/",
    "https://www.linkedin.com/company/kd-pharma/",
    "https://www.linkedin.com/showcase/lannett-cdmo/",
    "https://www.linkedin.com/company/lgm-pharma/",
    "https://www.linkedin.com/company/medpharm/",
    "https://www.linkedin.com/company/mikart-llc/",
    "https://www.linkedin.com/company/nextpharma/",
    "https://www.linkedin.com/company/pciservices/",
    "https://www.linkedin.com/company/piramal-pharma-solutions/",
    "https://www.linkedin.com/company/quotient-sciences/",
    "https://www.linkedin.com/company/recipharm/",
    "https://www.linkedin.com/company/skyepharma/",
    "https://www.linkedin.com/company/upm-pharmaceuticals/",
    "https://www.linkedin.com/company/upperton/",

    "https://www.linkedin.com/company/abl-inc/",
    "https://www.linkedin.com/company/alcami/",
    "https://www.linkedin.com/company/pciservices/",
    "https://www.linkedin.com/company/argonaut-manufacturing-services-inc./",
    "https://www.linkedin.com/company/august-bioservices-llc/",
    "https://www.linkedin.com/company/avara-pharmaceutical-services/",
    "https://www.linkedin.com/company/berkshire-sterile-manufacturing/",
    "https://www.linkedin.com/company/bioconnection-b-v-/",
    "https://www.linkedin.com/company/cenexi/",
    "https://www.linkedin.com/company/crititech/",
    "https://www.linkedin.com/company/fareva/",
    "https://www.linkedin.com/company/exela-pharma-sciences-llc/",
    "https://www.linkedin.com/company/grand-river-aseptic-manufacturing/",
    "https://www.linkedin.com/company/idtbiologika/",
    "https://www.linkedin.com/company/incog-biopharma/",
    "https://www.linkedin.com/company/jhs-cmo/",
    "https://www.linkedin.com/company/lifecore-biomedical/",
    "https://www.linkedin.com/company/avecia/",
    "https://www.linkedin.com/company/recipharm/",
    "https://www.linkedin.com/company/renaissance-lakewood/",
    "https://www.linkedin.com/company/simtra-biopharma-solutions/",
    "https://www.linkedin.com/company/singota-solutions/",
    "https://www.linkedin.com/company/symbiosis-pharmaceutical-services-limited/",
    "https://www.linkedin.com/company/ten23health/"

    "https://www.linkedin.com/company/3pbiovian/",
    "https://www.linkedin.com/company/53biologics/",
    "https://www.linkedin.com/company/admabiologics/",
    "https://www.linkedin.com/company/agcbiologics/",
    "https://www.linkedin.com/company/avid-bioservices/",
    "https://www.linkedin.com/company/bionova-scientific/",
    "https://www.linkedin.com/company/celonic-ag/",
    "https://www.linkedin.com/company/cytovance/",
    "https://www.linkedin.com/company/fujifilm-diosynth-biotechnologies/",
    "https://www.linkedin.com/company/joinn-biologics/",
    "https://www.linkedin.com/company/lotte-biologics/",
    "https://www.linkedin.com/company/kbi-biopharma/",
    "https://www.linkedin.com/company/northwaybiotech/",
    "https://www.linkedin.com/company/polpharmabiologics/",
    "https://www.linkedin.com/company/rentschler-biopharma/",
    "https://www.linkedin.com/company/weareresilience/",
    "https://www.linkedin.com/company/richterbiologics/",
    "https://www.linkedin.com/company/samsung-biologics/",
    "https://www.linkedin.com/company/scorpius-biomanufacturing/",
    "https://www.linkedin.com/company/tanvex-cdmo/",
    "https://www.linkedin.com/company/wheeler-bio/",
    "https://www.linkedin.com/company/wuxibiologics/",
    "https://www.linkedin.com/company/stc-biologics-inc/",
    "https://www.linkedin.com/company/rodon-biologics/",
    "https://www.linkedin.com/company/chime-biologics/"
]

# German Tech Companies
TECH_COMPANIES_GERMANY = [
  "https://www.linkedin.com/company/robotics-jobs",
  "https://www.linkedin.com/company/robotics-ventures/",
  "https://www.linkedin.com/company/robotics-consulting-gmbh/",
  "https://www.linkedin.com/company/robotics-and-biology-laboratory/",
  "https://www.linkedin.com/company/angsa-robotics/",
  "https://www.linkedin.com/company/roboticscollective/",
  "https://www.linkedin.com/company/autonox-robotics/",
  "https://www.linkedin.com/company/robotics-stars/",
  "https://www.linkedin.com/company/robotics-intitute/",
  "https://www.linkedin.com/company/dahliarobotics/",
  "https://www.linkedin.com/company/blackcamrobotics/",
  "https://www.linkedin.com/company/nachi-europe-robotics/",
  "https://www.linkedin.com/company/oliverobotics/",
  "https://www.linkedin.com/company/unchained-robotics/",
  "https://www.linkedin.com/company/xyz-robotics/",
  "https://www.linkedin.com/company/node-robotics/",
  "https://www.linkedin.com/company/yamaha-robotics-emea/",
  "https://www.linkedin.com/company/yuandarobotics/",
  "https://www.linkedin.com/company/artiminds-robotics-gmbh/",
  "https://www.linkedin.com/company/kelo-robotics-gmbh/",
  "https://www.linkedin.com/showcase/momac-robotics/",
  "https://www.linkedin.com/company/navel-robotics-gmbh/",
  "https://www.linkedin.com/company/pixelrobotics/",
  "https://www.linkedin.com/company/robotics-saxony/",
  "https://www.linkedin.com/company/keenonrobotics-emea/",
  "https://www.linkedin.com/company/united-robotics-group/",
  "https://www.linkedin.com/company/kawasaki-robotics-gmbh/",
  "https://www.linkedin.com/company/neura-robotics/",
  "https://www.linkedin.com/company/frankarobotics/",
  "https://www.linkedin.com/company/arx-robotics/",
  "https://www.linkedin.com/company/fruitcore-gmbh/",
  "https://www.linkedin.com/company/energy-robotics/",
  "https://www.linkedin.com/company/roboticsfirst/",
  "https://www.linkedin.com/company/reisrobotics/",
  "https://www.linkedin.com/company/tgw-robotics/",
  "https://www.linkedin.com/company/4am-robotics/",
  "https://www.linkedin.com/company/becrobotics/",
  "https://www.linkedin.com/company/sumcabrobotics/",
  "https://www.linkedin.com/company/augmented-robotics/",
  "https://www.linkedin.com/company/weiss-robotics-gmbh-&-co-kg/",
  "https://www.linkedin.com/company/airial-robotics/",
  "https://www.linkedin.com/company/b-robotized/",
  "https://www.linkedin.com/company/kitchen-robotics/",
  "https://www.linkedin.com/company/reactive-robotics/",
  "https://www.linkedin.com/company/ubica-robotics/",
  "https://www.linkedin.com/company/mechmindrobotics/",
  "https://www.linkedin.com/company/n-robotics/",
  "https://www.linkedin.com/company/byte-robotics/",
  "https://www.linkedin.com/company/mobile-robotics-summit-mrs/",
  "https://www.linkedin.com/company/entrance-robotics-gmbh/",
  "https://www.linkedin.com/company/wms-robotics-gmbh/",
  "https://www.linkedin.com/company/jdt-robotics/",
  "https://www.linkedin.com/company/aeonrobotics/",
  "https://www.linkedin.com/company/ant-robotics-gmbh/",
  "https://www.linkedin.com/company/fpt-robotics/",
  "https://www.linkedin.com/company/versatile-robotics/",
  "https://www.linkedin.com/company/leverage-robotics/",
  "https://www.linkedin.com/company/evasiverobotics/",
  "https://www.linkedin.com/company/jacobi-robotics/",
  "https://www.linkedin.com/company/fenkarobotics/",
  "https://www.linkedin.com/company/aiina-robotics/",
  "https://www.linkedin.com/company/mana-robotics/",
  "https://www.linkedin.com/company/innok-robotics/",
  "https://www.linkedin.com/company/cherrypick-robotics/",
  "https://www.linkedin.com/company/insystems-automation-gmbh/",
  "https://www.linkedin.com/company/compar-visionsystems-robotics/",
  "https://www.linkedin.com/company/acquahmeyer-robotics/",
  "https://www.linkedin.com/company/gauss-robotics/"
]

# Configuration
DATASET_ID = "gd_lyy3tktm25m4avu764"

def get_sftp_config():
    """Get SFTP configuration from windmill resource."""
    sftp_resource = wmill.get_resource("f/ai-enrichment/sftp")
    
    # Handle passphrase - convert empty string to None (which becomes null in JSON)
    passphrase = sftp_resource.get("passphrase")
    if passphrase == "":
        passphrase = None
    
    return {
        "type": "sftp",
        "filename": {"template": "{[snapshot_id]}", "extension": "json"},
        "path": sftp_resource["host"],
        "port": int(sftp_resource["port"]),  # Convert to integer
        "credentials": {
            "username": sftp_resource["username"], 
            "password": sftp_resource["password"], 
            "passphrase": passphrase
        },
        "directory": "linkedin-company-news",
        "compress": sftp_resource["compress"],  # Keep as boolean, don't convert to string
    }


def get_date_range():
    """Get the last 24 hours date range in UTC."""
    utc_now = datetime.now(timezone.utc)
    # Format dates to match test format with .000Z (3-digit milliseconds)
    start_dt = utc_now - timedelta(hours=24)
    end_dt = utc_now
    
    # Format with 3-digit milliseconds
    start_date = start_dt.replace(tzinfo=None).strftime('%Y-%m-%dT%H:%M:%S') + f".{start_dt.microsecond // 1000:03d}Z"
    end_date = end_dt.replace(tzinfo=None).strftime('%Y-%m-%dT%H:%M:%S') + f".{end_dt.microsecond // 1000:03d}Z"
    
    print(f"Start date: {start_date}, End date: {end_date}")
    return start_date, end_date


def trigger_brightdata_run(vertical: str) -> Dict:
    """Trigger Bright Data run for all companies."""
    # Get API token
    api_token = wmill.get_resource("f/ai-enrichment/brightdata").get("api_key")
    
    # Prepare inputs
    start_date, end_date = get_date_range()
    # start_date_test = "2025-05-29T00:00:00.000Z"
    # end_date_test = "2025-06-01T23:59:59.000Z"

    if vertical == "cdmo":
        companies = COMPANIES
    elif vertical == "tech":
        companies = TECH_COMPANIES_GERMANY
    else:
        raise ValueError(f"Invalid vertical: {vertical}")
    
    inputs = [
        {"url": url, "start_date": start_date, "end_date": end_date}
        for url in companies
    ]
    
    # Make API request
    endpoint = "https://api.brightdata.com/datasets/v3/trigger"
    headers = {"Authorization": f"Bearer {api_token}", "Content-Type": "application/json"}
    params = {
        "dataset_id": DATASET_ID,
        "include_errors": "true",
        "type": "discover_new",
        "discover_by": "company_url",
    }
    payload = {"deliver": get_sftp_config(), "input": inputs}
    
    response = requests.post(endpoint, headers=headers, params=params, 
                           json=payload, timeout=90)
    response.raise_for_status()
    return response.json()


def main(vertical: str):
    print(f"Starting Bright Data trigger for {vertical}...")
    
    try:
        result = trigger_brightdata_run(vertical)
        print("✓ Success!")
        print(json.dumps(result, indent=2, ensure_ascii=False))
    except Exception as e:
        print(f"✗ Error: {e}")