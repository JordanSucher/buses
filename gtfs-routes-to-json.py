import csv
import json

routeColors = {}
shapeColors = {}

prefix = "gtfs-routes/"
dirs = ["gtfs_b", "gtfs_busco", "gtfs_bx", "gtfs_m", "gtfs_q", "gtfs_si"]

for dir in dirs:
    with open(prefix + dir + "/routes.txt", "r") as f, open(prefix + dir + "/trips.txt", "r") as f2:
        routeReader = csv.DictReader(f, delimiter=",")
        tripReader = csv.DictReader(f2, delimiter=",")

        for row in routeReader:
            route_id = row["route_id"]
            # route_color = row["route_color"]
            route_color = row.get("route_color", "000000")

            if route_id not in routeColors:
                routeColors[route_id] = route_color

        for row in tripReader:
            shape_id = row["shape_id"]
            route_id = row["route_id"]

            if shape_id not in shapeColors:
                # shapeColors[shape_id] = routeColors[route_id]
                shapeColors[shape_id] = routeColors.get(route_id, "000000")

   

# save as JSON for use in frontend
with open("shapeColors.json", "w") as f:
    json.dump(shapeColors, f, indent=4)

with open("routeColors.json", "w") as f:
    json.dump(routeColors, f, indent=4)
