import requests
from typing import Dict, Any


class CasaviAPI:
    def __init__(
        self, client_key, client_secret, base_url="https://api.mycasavi.com/v2"
    ):
        self.client_key = client_key
        self.client_secret = client_secret
        self.base_url = base_url
        self.access_token = None

    def authenticate(self):
        auth_url = f"{self.base_url}/authenticate"
        headers = {"Content-Type": "application/json"}
        data = {"key": self.client_key, "secret": self.client_secret}
        response = requests.post(auth_url, headers=headers, json=data)
        self.access_token = response.json()["token"]
        return True

    def _make_request(
        self,
        endpoint: str = None,
        method: str = "GET",
        params: Dict[str, Any] = None,
        data: Dict[str, Any] = None,
        url_params: Dict[str, str] = None,
        full_url: str = None,
    ) -> Dict[str, Any]:
        if not self.access_token:
            raise Exception("Not authenticated. Call authenticate() first.")

        url = full_url if full_url else f"{self.base_url}/{endpoint}"
        if url_params and not full_url:
            url = url.format(**url_params)

        headers = {
            "token": self.access_token,
            "Accept": "application/json",
            "Content-Type": "application/json",
        }

        response = requests.request(
            method, url, headers=headers, params=params, json=data
        )
        response.raise_for_status()
        return response.json()

    def get_properties(self, params: Dict[str, Any] = None, full_url: str = None):
        return self._make_request("properties", params=params, full_url=full_url)

    def get_units(self, params: Dict[str, Any] = None, full_url: str = None):
        return self._make_request("units", params=params, full_url=full_url)

    def get_contacts(self, params: Dict[str, Any] = None, full_url: str = None):
        return self._make_request("contacts", params=params, full_url=full_url)

    def get_ticket(self, ticket_id: str, full_url: str = None):
        return self._make_request(f"tickets/{ticket_id}", full_url=full_url)

    def create_ticket(self, ticket_data: Dict[str, Any], full_url: str = None):
        return self._make_request(
            "tickets", method="POST", data=ticket_data, full_url=full_url
        )

    def update_ticket(
        self, ticket_id: str, ticket_data: Dict[str, Any], full_url: str = None
    ):
        return self._make_request(
            f"tickets/{ticket_id}",
            method="PUT",
            data=ticket_data,
            full_url=full_url,
        )

    def delete_ticket(self, ticket_id: str, full_url: str = None):
        return self._make_request(
            f"tickets/{ticket_id}",
            method="DELETE",
            full_url=full_url,
        )

    def get_comments(self, ticket_id: str, full_url: str = None):
        return self._make_request(f"tickets/{ticket_id}/comments", full_url=full_url)

    def comment_ticket(
        self, ticket_id: str, comment_data: Dict[str, Any], full_url: str = None
    ):
        endpoint = f"tickets/{ticket_id}/comments"
        return self._make_request(
            endpoint, method="POST", data=comment_data, full_url=full_url
        )

    def update_comment(
        self,
        ticket_id: str,
        comment_id: str,
        comment_data: Dict[str, Any],
        full_url: str = None,
    ):
        endpoint = f"tickets/{ticket_id}/comments/{comment_id}"
        return self._make_request(
            endpoint, method="PUT", data=comment_data, full_url=full_url
        )

    def get_documents(self, document_id: str):
        return self._make_request(f"documents/{document_id}")

    def upload_document(self, document_data: Dict[str, Any], full_url: str = None):
        endpoint = f"/documents"
        return self._make_request(
            endpoint, method="POST", data=document_data, full_url=full_url
        )

    def delete_document(
        self, document_id: str, document_data: Dict[str, Any], full_url: str = None
    ):
        endpoint = f"documents/{document_id}"
        document_data["delete"] = True
        return self._make_request(
            endpoint, method="POST", data=document_data, full_url=full_url
        )
