import csv
import json

shapes = {}

prefix = "gtfs-routes/"
dirs = ["gtfs_b", "gtfs_busco", "gtfs_bx", "gtfs_m", "gtfs_q", "gtfs_si"]

for dir in dirs:
    with open(prefix + dir + "/shapes.txt", "r") as f, open(prefix + dir + "/trips.txt") as f2:
        reader = csv.DictReader(f, delimiter=",")
        tripReader = csv.DictReader(f2, delimiter=",")

        for row in reader:
            shape_id = row["shape_id"]
            lat = float(row["shape_pt_lat"])
            lon = float(row["shape_pt_lon"])

            if shape_id not in shapes:
                shapes[shape_id] = {"id": shape_id, "coordinates": []}

            shapes[shape_id]["coordinates"].append([lat, lon])

        for row in tripReader:
            shape_id = row["shape_id"]
            route_id = row["route_id"]

            shapes[shape_id]["route_id"] = route_id

# save as JSON for use in frontend
with open("shapes.json", "w") as f:
    json.dump(list(shapes.values()), f, indent=4)
