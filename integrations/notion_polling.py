from notion_client import Client
import wmill
from wmill import get_state, set_state

def main():
    # Retrieve the Notion API token from the Windmill resource
    try:
        notion_resource = wmill.get_resource("f/integrations/notion")
        notion_token = notion_resource.get("token")
        database_id = notion_resource.get("databaseId")
    except Exception as e:
        print(f"Failed to retrieve Notion resource: {e}")
        return []

    # Initialize Notion Client
    notion = Client(auth=notion_token)

    # Query the database for current state
    current_results = notion.databases.query(
        database_id=database_id
    ).get("results", [])

    # Get the previous results from state
    previous_results = get_state() or []

    # Compare current and previous results
    if current_results != previous_results:
        print("Changes detected in Notion database")
        # Store the new results in state
        set_state(current_results)
        
        # Find new or modified entries
        previous_ids = {entry["id"] for entry in previous_results}
        
        # Find new entries
        new_entries = [
            entry for entry in current_results 
            if entry["id"] not in previous_ids
        ]
        
        # Find modified entries (same id but different content)
        modified_entries = [
            entry for entry in current_results
            if entry["id"] in previous_ids and 
            entry not in previous_results
        ]
        
        return {
            "new_entries": new_entries,
            "modified_entries": modified_entries,
            "total_changes": len(new_entries) + len(modified_entries)
        }
    else:
        print("No changes detected in Notion database")
        return {
            "new_entries": [],
            "modified_entries": [],
            "total_changes": 0
        }