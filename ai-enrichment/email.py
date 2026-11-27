import requests
import wmill
from collections import defaultdict

# Windmill entrypoint
def main():
    # Env vars
    NOCODB_API_KEY = wmill.get_resource("f/ai-enrichment/nocodb").get("xc_token")
    NOCODB_URL = wmill.get_resource("f/ai-enrichment/nocodb").get("apiUrl")
    RESEND_API_KEY = wmill.get_resource("f/ai-enrichment/resend").get("token")
    
    table = wmill.get_resource("f/ai-enrichment/nocodb").get("table")
    params = {
        "where": f"(date_posted,isWithin,pastNumberOfDays,2)",
        "limit": 100,
    }

    # NocoDB Abfrage
    url = f"{NOCODB_URL}api/v2/tables/{table}/records"
    headers = {"xc-token": NOCODB_API_KEY}

    resp = requests.get(url, headers=headers, params=params)
    resp.raise_for_status()
    results = resp.json()
    entries = results.get("list", [])
    new_count = len(entries)

    # Group entries by date
    entries_by_date = defaultdict(list)
    for entry in entries:
        date = entry.get("date_posted", "")
        entries_by_date[date].append(entry)
    
    # Create lists for each date
    html_content = ""
    for date, date_entries in sorted(entries_by_date.items(), reverse=True):
        # Sort entries by score in descending order
        sorted_entries = sorted(date_entries, key=lambda x: int(x.get("score", 0)) if str(x.get("score", "")).isdigit() else 0, reverse=True)
        
        html_content += f"<h3>Date: {date}</h3>\n<ul>"
        for entry in sorted_entries:
            score = entry.get("score", "N/A")
            company = entry.get("company", "")
            location = entry.get("location", "")
            html_content += f"<li>Score: {score} - {company} in {location}</li>"
        html_content += "</ul>\n"

    # Resend Email senden
    email_resp = requests.post(
        "https://api.resend.com/emails",
        headers={
            "Authorization": f"Bearer {RESEND_API_KEY}",
            "Content-Type": "application/json",
        },
        json={
            "from": "contact@example.com",
            "bcc": ['patricklenert@gmail.com'],
            "to": ['contact1@example.com', "contact2@example.com"],
            "subject": f"Database: {new_count} new entries in Jobs",
            "html": f"""<p>In the last 2 days, <strong>{new_count}</strong> new entries were created in <code>Jobs</code>.</p>
            <p>Score overview:</p>
            {html_content}
            <br>
            <p>This email gets sent Monday, Wednesday and Friday</p>""",
        }
    )

    email_resp.raise_for_status()
    return {"sent": True, "new_entries": new_count}