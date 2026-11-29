"""Snap bus GPS fixes to their route's shape (GTFS shapes.txt via trips.txt).

Raw fixes and straight-line motion put buses in parks and buildings. Each fix
is projected onto the polyline of its trip's shape; the WebSocket server then
sends the snapped position, the distance along the shape, and a short piece of
the shape around the bus so the browser can move it along the street.

Coordinates are projected to a local flat plane (metres), accurate to well
under a metre across NYC. Standard library only.
"""
import bisect
import csv
import glob
import math
import os
from array import array

LAT0 = 40.7
M_PER_DEG = 111_320.0
KX = M_PER_DEG * math.cos(math.radians(LAT0))  # metres per degree of longitude


def to_xy(lat, lon):
    return lon * KX, lat * M_PER_DEG


def to_latlon(x, y):
    return y / M_PER_DEG, x / KX


class Shape:
    __slots__ = ("x", "y", "s")

    def __init__(self, pts):
        self.x = array("d"); self.y = array("d"); self.s = array("d")
        dist = 0.0
        for i, (lat, lon) in enumerate(pts):
            x, y = to_xy(lat, lon)
            if i:
                dist += math.hypot(x - self.x[-1], y - self.y[-1])
            self.x.append(x); self.y.append(y); self.s.append(dist)

    @property
    def length(self):
        return self.s[-1]

    def project(self, lat, lon, hint_s=None, window=400.0):
        """Nearest point on the shape: (distance_off_m, s_along_m, seg_index).
        With hint_s (the bus's previous position along this shape), prefer the
        nearest point within `window` metres of it, so routes that double back
        on themselves don't snap to the wrong direction."""
        px, py = to_xy(lat, lon)
        best = None
        n = len(self.x)
        lo, hi = 0, n - 1
        if hint_s is not None:
            lo = max(0, bisect.bisect_left(self.s, hint_s - window) - 1)
            hi = min(n - 1, bisect.bisect_right(self.s, hint_s + window * 2))
        for i in range(lo, hi):
            ax, ay, bx, by = self.x[i], self.y[i], self.x[i + 1], self.y[i + 1]
            dx, dy = bx - ax, by - ay
            seg2 = dx * dx + dy * dy
            t = 0.0 if seg2 == 0 else max(0.0, min(1.0, ((px - ax) * dx + (py - ay) * dy) / seg2))
            qx, qy = ax + t * dx, ay + t * dy
            d = math.hypot(px - qx, py - qy)
            if best is None or d < best[0]:
                best = (d, self.s[i] + t * math.sqrt(seg2), i)
        if best is None or (hint_s is not None and best[0] > 60):
            return self.project(lat, lon) if hint_s is not None else best
        return best

    def point_at(self, s):
        s = max(0.0, min(self.length, s))
        i = max(0, min(len(self.s) - 2, bisect.bisect_right(self.s, s) - 1))
        seg = self.s[i + 1] - self.s[i]
        t = 0.0 if seg == 0 else (s - self.s[i]) / seg
        return (self.x[i] + t * (self.x[i + 1] - self.x[i]), self.y[i] + t * (self.y[i + 1] - self.y[i]))

    def segment(self, s_from, s_to, tolerance=1.5):
        """Polyline between two distances along the shape, as [[lat, lon], ...]
        rounded to ~1 m, plus the actual start distance (clamped to the shape)."""
        s_from = max(0.0, s_from); s_to = min(self.length, s_to)
        pts = [self.point_at(s_from)]
        i = bisect.bisect_right(self.s, s_from)
        while i < len(self.s) and self.s[i] < s_to:
            pts.append((self.x[i], self.y[i])); i += 1
        pts.append(self.point_at(s_to))
        pts = simplify(pts, tolerance)
        out = []
        for x, y in pts:
            lat, lon = to_latlon(x, y)
            p = [round(lat, 5), round(lon, 5)]
            if not out or out[-1] != p:
                out.append(p)
        return out, s_from


def simplify(pts, tol):
    """Douglas-Peucker in metres: drop points within `tol` of the line, so a
    straight street is just its two ends."""
    if len(pts) < 3:
        return pts
    keep = [False] * len(pts); keep[0] = keep[-1] = True
    stack = [(0, len(pts) - 1)]
    while stack:
        i, j = stack.pop()
        (ax, ay), (bx, by) = pts[i], pts[j]
        dx, dy = bx - ax, by - ay
        L = math.hypot(dx, dy) or 1e-9
        far, far_d = None, tol
        for k in range(i + 1, j):
            px, py = pts[k]
            d = abs(dy * (px - ax) - dx * (py - ay)) / L
            if d > far_d:
                far, far_d = k, d
        if far is not None:
            keep[far] = True
            stack += [(i, far), (far, j)]
    return [p for p, k in zip(pts, keep) if k]


class RouteShapes:
    """shape_id -> Shape and trip_id -> shape_id, from GTFS feed folders."""

    def __init__(self, gtfs_dir):
        self.trip_shape = {}
        raw = {}
        for feed in sorted(glob.glob(os.path.join(gtfs_dir, "*"))):
            with open(os.path.join(feed, "shapes.txt"), newline="") as f:
                for r in csv.DictReader(f):
                    raw.setdefault(r["shape_id"], []).append(
                        (int(r["shape_pt_sequence"]), float(r["shape_pt_lat"]), float(r["shape_pt_lon"])))
            with open(os.path.join(feed, "trips.txt"), newline="") as f:
                for r in csv.DictReader(f):
                    if r.get("shape_id"):
                        self.trip_shape[r["trip_id"]] = r["shape_id"]
        self.shapes = {sid: Shape([(lat, lon) for _, lat, lon in sorted(pts)]) for sid, pts in raw.items()}

    def shape_for_trip(self, trip_id):
        sid = self.trip_shape.get(trip_id)
        return (sid, self.shapes[sid]) if sid in self.shapes else (None, None)
