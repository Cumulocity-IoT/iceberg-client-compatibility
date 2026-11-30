# /// script
# requires-python = ">=3.11"
# ///
"""Query the Streaming Lake Ingestion lakehouse with Dremio Cloud's REST API and print a few rows.

The lakehouse is an Iceberg REST Catalog source in a Dremio Cloud project (README.md), so a table is addressed as
<source>.<namespace>.<table>. A service user logs in with its OAuth client credentials. Settings: DREMIO_URL
(https://api.dremio.cloud, or https://api.eu.dremio.cloud for the EU control plane), DREMIO_PROJECT_ID,
DREMIO_CLIENT_ID, DREMIO_CLIENT_SECRET, and DREMIO_SOURCE (default: the tenant ID in C8Y_TENANT).
"""

import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from decimal import Decimal

BASE = os.environ.get("DREMIO_URL", "https://api.dremio.cloud").rstrip("/")
PROJECT = f"/v0/projects/{os.environ['DREMIO_PROJECT_ID']}"
SOURCE = os.environ.get("DREMIO_SOURCE") or os.environ["C8Y_TENANT"]
_token = None


def _send(request):
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            # Dremio writes decimal(38,9) as exact JSON number literals; a float would round them.
            return json.load(response, parse_float=Decimal)
    except urllib.error.HTTPError as error:
        # Dremio states why it rejected a request in the body's errorMessage; the status line alone does not.
        detail = error.read().decode(errors="replace")
        try:
            detail = json.loads(detail).get("errorMessage") or detail
        except (ValueError, AttributeError):
            pass
        path = urllib.parse.urlsplit(request.full_url).path
        raise RuntimeError(f"HTTP {error.code} on {path}: {' '.join(str(detail).split())[:300]}") from None


def token():
    """An OAuth access token of the service user, valid for an hour, from the login host of DREMIO_URL's region."""
    global _token
    if _token is None:
        form = urllib.parse.urlencode({"grant_type": "client_credentials", "client_id": os.environ["DREMIO_CLIENT_ID"],
                                       "client_secret": os.environ["DREMIO_CLIENT_SECRET"], "scope": "dremio.all"})
        login = BASE.replace("://api.", "://login.", 1) + "/oauth/token"
        _token = _send(urllib.request.Request(login, data=form.encode(), headers={"Accept": "application/json"}))["access_token"]
    return _token


def _request(path, body=None):
    headers = {"Content-Type": "application/json", "Accept": "application/json", "Authorization": f"Bearer {token()}"}
    data = None if body is None else json.dumps(body).encode()
    return _send(urllib.request.Request(BASE + PROJECT + path, data=data, headers=headers))


def query(sql, context=None, timeout=600):
    """Runs one SQL query as a Dremio job and returns its rows as a list of dicts."""
    return query_typed(sql, context, timeout)[0]


def query_typed(sql, context=None, timeout=600):
    """Like query, and also returns the result's column types by name, for example {"n": {"name": "BIGINT"}}."""
    job = _request("/sql", {"sql": sql, **({"context": context} if context else {})})["id"]
    deadline = time.monotonic() + timeout
    while (state := _request(f"/job/{job}"))["jobState"] not in ("COMPLETED", "FAILED", "CANCELED"):
        if time.monotonic() > deadline:
            raise TimeoutError(f"job {job} still {state['jobState']} after {timeout}s")
        time.sleep(1)
    if state["jobState"] != "COMPLETED":
        raise RuntimeError(f"job {job} {state['jobState']}: {state.get('errorMessage', '')}")
    rows, types = [], {}
    while len(rows) < state.get("rowCount", 0):  # results come in pages of at most 500 rows
        page = _request(f"/job/{job}/results?offset={len(rows)}&limit=500")
        rows += page["rows"]
        types = {c["name"]: c["type"] for c in page.get("schema", [])}
    return rows, types


if __name__ == "__main__":
    # "time" is a reserved word in Dremio SQL; struct fields need a table alias.
    for row in query(f'SELECT m.source, m."time", m.T."value" AS t FROM {SOURCE}.cdc_measurement.c8y_Temperature m LIMIT 5'):
        print(row)
