"""Requests to the WebHDFS endpoint of a configured Hadoop cluster."""

import json
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen


LOCAL_ENDPOINT = "http://127.0.0.1:19870"


def request(endpoint, path, operation, *, user, method="GET", **params):
    query = urlencode({"op": operation, "user.name": user, **params})
    url = f"{endpoint.rstrip('/')}/webhdfs/v1{quote(path)}?{query}"
    with urlopen(Request(url, method=method), timeout=35) as response:
        if operation == "OPEN":
            return response.read()
        return json.load(response)
