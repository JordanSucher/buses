#!/usr/bin/env python3
"""Replace the map's bus-route tileset with route-lines.geojson (Mapbox Uploads API).

Reads /root/.config/mapbox-upload.env (root only):
    MAPBOX_UPLOAD_TOKEN   secret token with only uploads:read + uploads:write
    MAPBOX_USERNAME       jsucher
    MAPBOX_ROUTES_TILESET jsucher.1kf1do2m      (the tileset the Studio style draws)
    MAPBOX_ROUTES_NAME    bus_routes-cqdz52     (tileset name; the style's source-layer)

    python3 ops/routes/upload_route_lines.py [--tileset jsucher.something-test] [file]

Steps: temporary S3 credentials -> upload the file -> ask Mapbox to tile it into
the tileset -> wait until it's done. Needs python3-boto3 for the S3 upload.
"""
import argparse
import json
import sys
import time
import urllib.request

import boto3

CONF = "/root/.config/mapbox-upload.env"
API = "https://api.mapbox.com/uploads/v1"


def load_conf():
    conf = {}
    with open(CONF) as f:
        for line in f:
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                conf[k.strip()] = v.strip()
    if "CHANGE_ME" in conf.get("MAPBOX_UPLOAD_TOKEN", "CHANGE_ME"):
        sys.exit(f"Mapbox upload token not configured: fill in {CONF}")
    return conf


def call(method, url, body=None):
    req = urllib.request.Request(url, method=method,
                                 data=json.dumps(body).encode() if body is not None else None,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.load(r)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("file", nargs="?", default="/opt/buses_backend/analytics-static/route-lines.geojson")
    ap.add_argument("--tileset", help="override the target tileset (e.g. a test tileset)")
    args = ap.parse_args()
    c = load_conf()
    user, token = c["MAPBOX_USERNAME"], c["MAPBOX_UPLOAD_TOKEN"]
    tileset = args.tileset or c["MAPBOX_ROUTES_TILESET"]
    name = c.get("MAPBOX_ROUTES_NAME", "bus_routes-cqdz52")

    creds = call("POST", f"{API}/{user}/credentials?access_token={token}")
    boto3.client("s3", region_name="us-east-1",
                 aws_access_key_id=creds["accessKeyId"],
                 aws_secret_access_key=creds["secretAccessKey"],
                 aws_session_token=creds["sessionToken"]).upload_file(args.file, creds["bucket"], creds["key"])
    print(f"uploaded {args.file} to Mapbox staging", flush=True)

    up = call("POST", f"{API}/{user}?access_token={token}",
              {"url": creds["url"], "tileset": tileset, "name": name})
    print(f"tiling into {tileset} (upload {up['id']})", flush=True)
    for _ in range(120):                       # up to ~20 minutes
        time.sleep(10)
        st = call("GET", f"{API}/{user}/{up['id']}?access_token={token}")
        if st.get("error"):
            sys.exit(f"Mapbox upload failed: {st['error']}")
        if st.get("complete"):
            print(f"done: {tileset} replaced", flush=True)
            return
    sys.exit("Mapbox upload still not complete after 20 minutes")


if __name__ == "__main__":
    main()
