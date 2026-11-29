#!/usr/bin/env python3
"""Build the map's bus route lines from MTA's current GTFS (gtfs-routes/).

Output matches the Mapbox tileset the Studio style draws (layer
bus_routes-cqdz52): one LineString per route shape with properties
route_id, shape_id and color ("#RRGGBB"). Uploaded by upload_route_lines.py.

    python3 ops/routes/build_route_lines.py [gtfs_dir] [out.geojson]
"""
import csv
import glob
import json
import os
import sys

GTFS = sys.argv[1] if len(sys.argv) > 1 else "/opt/buses_backend/gtfs-routes"
OUT = sys.argv[2] if len(sys.argv) > 2 else "/opt/buses_backend/analytics-static/route-lines.geojson"


def main():
    colors, shape_route, points = {}, {}, {}
    for feed in sorted(glob.glob(os.path.join(GTFS, "*"))):
        with open(os.path.join(feed, "routes.txt"), newline="") as f:
            for r in csv.DictReader(f):
                colors[r["route_id"]] = "#" + (r.get("route_color") or "888888").upper()
        with open(os.path.join(feed, "trips.txt"), newline="") as f:
            for r in csv.DictReader(f):
                if r.get("shape_id"):
                    shape_route.setdefault(r["shape_id"], r["route_id"])
        with open(os.path.join(feed, "shapes.txt"), newline="") as f:
            for r in csv.DictReader(f):
                points.setdefault(r["shape_id"], []).append(
                    (int(r["shape_pt_sequence"]), round(float(r["shape_pt_lon"]), 6), round(float(r["shape_pt_lat"]), 6)))

    features = []
    for sid, pts in sorted(points.items()):
        route = shape_route.get(sid)
        if not route or len(pts) < 2:      # shapes no trip uses aren't drawn
            continue
        coords = [[lon, lat] for _, lon, lat in sorted(pts)]
        features.append({
            "type": "Feature",
            "geometry": {"type": "LineString", "coordinates": coords},
            "properties": {"route_id": route, "shape_id": sid, "color": colors.get(route, "#888888")},
        })

    tmp = OUT + ".tmp"
    with open(tmp, "w") as f:
        json.dump({"type": "FeatureCollection", "features": features}, f, separators=(",", ":"))
    os.replace(tmp, OUT)
    routes = {ft["properties"]["route_id"] for ft in features}
    print(f"{len(features)} shapes, {len(routes)} routes -> {OUT} ({os.path.getsize(OUT) / 2**20:.1f} MB)")


if __name__ == "__main__":
    main()
