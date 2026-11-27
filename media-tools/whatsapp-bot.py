import wmill
import requests
from datetime import datetime


def send_whatsapp_message(text: str, to_user_id: str = None) -> dict:
    """
    Sendet eine WhatsApp-Nachricht über den /chats Endpoint
    """
    api_key = wmill.get_resource("u/patricklenert/unipile").get("token")
    account_id = wmill.get_resource("u/patricklenert/unipile").get(
        "account_id_whatsapp"
    )
    base_url = wmill.get_resource("u/patricklenert/unipile").get("base_url")

    # Define boundary for multipart form-data
    boundary = "---011000010111000001101001"

    headers = {
        "accept": "application/json",
        "content-type": f"multipart/form-data; boundary={boundary}",
        "X-API-KEY": api_key,
    }

    # Construct multipart form-data payload
    payload = f"--{boundary}\r\n"
    if to_user_id:
        payload += f'Content-Disposition: form-data; name="attendees_ids"\r\n\r\n{to_user_id}\r\n--{boundary}\r\n'
    payload += (
        f'Content-Disposition: form-data; name="account_id"\r\n\r\n{account_id}\r\n'
    )
    payload += f"--{boundary}\r\n"
    payload += f'Content-Disposition: form-data; name="text"\r\n\r\n{text}\r\n'
    payload += f"--{boundary}--"

    response = requests.post(f"{base_url}/chats", headers=headers, data=payload)
    return response.json()


def main(text: str = "", to_user_id: str = None):
    if text == "":
        current_time = datetime.now().strftime("%H:%M:%S")
        text = f"Hallo! Aktuelle Uhrzeit: {current_time}"
    result = send_whatsapp_message(text, to_user_id)
    return result
