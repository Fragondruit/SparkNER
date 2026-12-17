"""
Creates the Kibana data views used by the entity-count bar chart.

Usage:
  python kibana_setup.py [--kibana http://localhost:5601] [--user U --password P]

Creates (if missing):
  entity-counts          -> latest running count per entity (no time field)
  entity-counts-history  -> every update from Spark, time field @timestamp

Only uses the Python standard library.
"""

import argparse
import base64
import json
import sys
import urllib.error
import urllib.request

DATA_VIEWS = [
    {"id": "entity-counts", "title": "entity-counts", "name": "Entity counts (latest)"},
    {"id": "entity-counts-history", "title": "entity-counts-history",
     "name": "Entity counts (history)", "timeFieldName": "@timestamp"},
]


def request(method, url, body=None, auth=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    req.add_header("kbn-xsrf", "true")
    req.add_header("Content-Type", "application/json")
    if auth:
        req.add_header("Authorization", "Basic " + base64.b64encode(auth.encode()).decode())
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status, json.loads(resp.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode(errors="replace")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--kibana", default="http://localhost:5601")
    p.add_argument("--user")
    p.add_argument("--password")
    a = p.parse_args()
    auth = f"{a.user}:{a.password}" if a.user else None
    base = a.kibana.rstrip("/")

    for dv in DATA_VIEWS:
        status, _ = request("GET", f"{base}/api/data_views/data_view/{dv['id']}", auth=auth)
        if status == 200:
            print(f"data view '{dv['title']}' already exists")
            continue
        status, resp = request("POST", f"{base}/api/data_views/data_view",
                               {"data_view": dv, "override": True}, auth=auth)
        if status == 200:
            print(f"created data view '{dv['title']}'")
        else:
            print(f"failed to create '{dv['title']}' (HTTP {status}): {resp}", file=sys.stderr)
            sys.exit(1)

    print(f"\nDone. Open {base}/app/lens and build the bar chart (see README.md).")


if __name__ == "__main__":
    main()
