from fastapi import FastAPI, HTTPException, Query
import os
import psycopg2
from psycopg2.extras import RealDictCursor
from fastapi.middleware.cors import CORSMiddleware
from datetime import datetime, timedelta

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["https://116.203.117.83"],  # Your frontend domain
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)



# Use an environment variable for the connection string or default to a local value.
DATABASE_URL = os.environ["DATABASE_URL"]

def get_db_connection():
    """
    Establish a connection to the PostgreSQL database.
    """
    try:
        conn = psycopg2.connect(DATABASE_URL, cursor_factory=RealDictCursor)
        return conn
    except Exception as e:
        print("Error connecting to the database:", e)
        raise


@app.get("/api/route-metrics")
def get_route_metrics(
    start: str = Query(None, description="Start time in ISO format"),
    end: str = Query(None, description="End time in ISO format")
):
    """
    Query the agg_metrics table and return the aggregated metrics.
    If start/end not provided, defaults to last 24 hours.
    """
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            # Default to last 24 hours if no parameters provided
            if not start or not end:
                end_time = datetime.now()
                start_time = end_time - timedelta(hours=24)
            else:
                start_time = datetime.fromisoformat(start.replace('Z', '+00:00'))
                end_time = datetime.fromisoformat(end.replace('Z', '+00:00'))

            query = """
                SELECT * FROM agg_metrics 
                WHERE "hour" BETWEEN %s AND %s
                ORDER BY "hour";
            """
            cursor.execute(query, (start_time, end_time))
            rows = cursor.fetchall()
            return rows
    except ValueError as e:
        raise HTTPException(status_code=400, detail=f"Invalid date format: {str(e)}")
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error retrieving data: {str(e)}")
    finally:
        conn.close()

# ---- Bus performance stats (from stop_events / stats_route_hour) ----------
# Hourly per-route rows are combined with proper weights: on-time and delay by
# arrivals, wait assessment and bunching by measured headways, speed as total
# distance over total time. Hours are New York local time.
STATS_METRICS = """
    sum(arrivals) AS arrivals,
    sum(on_time_pct * arrivals) FILTER (WHERE on_time_pct IS NOT NULL)
        / NULLIF(sum(arrivals) FILTER (WHERE on_time_pct IS NOT NULL), 0) AS on_time_pct,
    sum(delay_median_s * arrivals) FILTER (WHERE delay_median_s IS NOT NULL)
        / NULLIF(sum(arrivals) FILTER (WHERE delay_median_s IS NOT NULL), 0) AS typical_delay_s,
    sum(headways) AS headways,
    sum(wait_ok_pct * headways) FILTER (WHERE wait_ok_pct IS NOT NULL)
        / NULLIF(sum(headways) FILTER (WHERE wait_ok_pct IS NOT NULL), 0) AS wait_ok_pct,
    sum(bunched_pct * headways) FILTER (WHERE bunched_pct IS NOT NULL)
        / NULLIF(sum(headways) FILTER (WHERE bunched_pct IS NOT NULL), 0) AS bunched_pct,
    3.6 * sum(dist_m) / NULLIF(sum(time_s), 0) AS speed_kmh
"""
STATS_WINDOW = "hour_local >= (now() AT TIME ZONE 'America/New_York') - make_interval(hours => %s)"


def _stats_query(sql, params):
    conn = get_db_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute(sql, params)
            rows = cursor.fetchall()
        return [{k: (round(v, 1) if isinstance(v, float) else v) for k, v in r.items()} for r in rows]
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error retrieving stats: {e}")
    finally:
        conn.close()


@app.get("/api/stats/summary")
def stats_summary(hours: int = Query(168, ge=1, le=24 * 400)):
    rows = _stats_query(f"""SELECT {STATS_METRICS}, count(DISTINCT route_id) AS routes,
                                   min(hour_local) AS first_hour, max(hour_local) AS last_hour
                            FROM stats_route_hour WHERE {STATS_WINDOW}""", (hours,))
    return rows[0]


@app.get("/api/stats/routes")
def stats_routes(hours: int = Query(168, ge=1, le=24 * 400)):
    return _stats_query(f"""SELECT route_id, {STATS_METRICS} FROM stats_route_hour
                            WHERE {STATS_WINDOW} GROUP BY route_id
                            HAVING sum(arrivals) > 0 ORDER BY route_id""", (hours,))


@app.get("/api/stats/hours")
def stats_hours(hours: int = Query(168, ge=1, le=24 * 400)):
    return _stats_query(f"""SELECT extract(hour FROM hour_local)::int AS hour, {STATS_METRICS}
                            FROM stats_route_hour WHERE {STATS_WINDOW}
                            GROUP BY 1 ORDER BY 1""", (hours,))


if __name__ == "__main__":
    import uvicorn
    cert_file = "/etc/ssl/certs/nginx.crt"
    key_file = "/etc/ssl/certs/nginx.key"

    uvicorn.run(
        app,
        host="0.0.0.0",
        port=8000,
        ssl_certfile=cert_file,
        ssl_keyfile=key_file
    )


