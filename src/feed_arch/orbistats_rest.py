"""Small standard-library adapter for Orbistats REST pull documentation.

No request is made on import. The caller supplies account base URL and key.
"""
import json
import os
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from .models import FeedBatch, FeedMessage

class OrbistatsRestClient:
    def __init__(self, base_url: str, customer_key: str, timeout: float = 20):
        self.base_url = base_url.rstrip("/")
        self.customer_key = customer_key
        self.timeout = timeout

    @classmethod
    def from_env(cls):
        base = os.environ["ORBISTATS_BASE_URL"]
        key = os.environ["ORBISTATS_CUSTOMER_KEY"]
        return cls(base, key)

    def fetch(self, since: int | str = 0, limit: int = 50, source_name: str | None = None):
        if not 1 <= limit <= 1000:
            raise ValueError("limit must be between 1 and 1000")
        params = {"limit": limit, "since": since}
        if source_name:
            params["sourceName"] = source_name
        url = f"{self.base_url}/api/customer/provider-data?{urlencode(params)}"
        request = Request(url, headers={"X-Customer-Key": self.customer_key,
                                        "Accept": "application/json"})
        with urlopen(request, timeout=self.timeout) as response:
            envelope = json.loads(response.read().decode("utf-8"))
        if not isinstance(envelope, dict) or "messages" not in envelope or "cursor" not in envelope:
            raise ValueError("unexpected provider-data response envelope")
        messages = []
        for raw in envelope["messages"]:
            if not isinstance(raw, dict) or not raw.get("id"):
                raise ValueError("feed message missing documented message id")
            data = raw.get("data")
            if not isinstance(data, dict) or not data.get("orbistatsId"):
                raise ValueError("feed message data missing orbistatsId")
            messages.append(FeedMessage(
                message_id=str(raw["id"]),
                event_key=str(data["orbistatsId"]),
                event_type=str(data.get("dataType") or "unknown"),
                payload=raw
            ))
        return FeedBatch(messages=messages, cursor=envelope["cursor"])
